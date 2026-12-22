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

package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/replication"
	"github.com/clyso/chorus/pkg/tasks"
)

type ScheduleCtrl struct {
	conf               *Config
	replicationManager *replication.Manager
}

func NewScheduleCtrl(conf *Config, replicationManager *replication.Manager) *ScheduleCtrl {
	return &ScheduleCtrl{conf: conf, replicationManager: replicationManager}
}

// HandleReplicationSchedule always returns a rate limit error: the only schedule task retries itself
// and must stay in the queue.
func (c *ScheduleCtrl) HandleReplicationSchedule(ctx context.Context, _ *asynq.Task) error {
	if err := c.replicationManager.CheckSchedules(ctx); err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("unable to check replication schedules")
	}
	return &dom.ErrRateLimitExceeded{RetryIn: c.conf.SchedulePollInterval}
}

// HandleReplicationRestart drops a failed task: HandleReplicationSchedule enqueues it again if the restart is still due.
func (c *ScheduleCtrl) HandleReplicationRestart(ctx context.Context, t *asynq.Task) error {
	var p tasks.ReplicationRestartPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("ReplicationRestartPayload Unmarshal failed: %w: %w", err, asynq.RevokeTask)
	}
	err := c.replicationManager.RestartIfDue(ctx, p.ID)
	switch {
	case err == nil:
		return nil
	case dom.IsErrRateLimitExceeded(err):
		// locked by another operation
		return err
	case errors.Is(err, dom.ErrNotFound):
		zerolog.Ctx(ctx).Info().Err(err).Msg("drop replication restart task: replication was deleted")
		return nil
	default:
		return fmt.Errorf("unable to restart replication: %w: %w", err, asynq.RevokeTask)
	}
}
