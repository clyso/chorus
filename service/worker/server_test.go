/*
 * Copyright © 2026 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/tasks"
)

func TestIsTaskCanceled(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithTimeout(t.Context(), 0)
	defer cancelExpired()

	tests := []struct {
		ctx  context.Context
		err  error
		name string
		want bool
	}{
		{name: "canceled task context", ctx: canceled, err: context.Canceled, want: true},
		{name: "handler wraps the cancel", ctx: canceled, err: fmt.Errorf("unable to list objects: %w", context.Canceled), want: true},
		{name: "deadline exceeded", ctx: expired, err: context.DeadlineExceeded},
		{name: "handler returns canceled while the task context is live", ctx: t.Context(), err: context.Canceled},
		{name: "other error after cancel", ctx: canceled, err: errors.New("storage unavailable")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			r.Equal(tt.want, isTaskCanceled(tt.ctx, tt.err))
		})
	}
}

func TestRetryDelayFunc(t *testing.T) {
	delay := retryDelayFunc(fallbackRetryDelay(nil), time.Minute)
	schedule := asynq.NewTask(tasks.TypeApiReplicationSchedule, nil)
	other := asynq.NewTask(tasks.TypeApiReplicationRestart, nil)
	rateLimit := &dom.ErrRateLimitExceeded{RetryIn: time.Second}

	r := require.New(t)
	r.Equal(time.Minute, delay(20, asynq.ErrLeaseExpired, schedule), "delay of the schedule task does not grow")
	r.Equal(time.Second, delay(20, rateLimit, schedule))
	r.Equal(time.Second, delay(20, rateLimit, other))
	r.Greater(delay(20, asynq.ErrLeaseExpired, other), time.Hour)
}
