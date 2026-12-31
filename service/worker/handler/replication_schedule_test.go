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
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/replication"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

type schedulePolicyStub struct {
	policy.Service
	err error
}

func (p schedulePolicyStub) ListReplicationIDs(context.Context, []string) ([]entity.UniversalReplicationID, error) {
	return nil, p.err
}

func (p schedulePolicyStub) GetReplicationPolicyInfoExtended(context.Context, entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) {
	return entity.ReplicationStatusExtended{ReplicationStatus: &entity.ReplicationStatus{}}, p.err
}

type scheduleCredsStub struct {
	objstore.CredsService
}

func (scheduleCredsStub) ListAllUsers() []string { return nil }

func Test_ScheduleCtrl(t *testing.T) {
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("user", "main", "follower"))
	payload, err := json.Marshal(tasks.ReplicationRestartPayload{ID: id})
	require.NoError(t, err)
	tests := []struct {
		err        error
		name       string
		payload    []byte
		locked     bool
		wantRetry  bool
		wantRevoke bool
	}{
		{name: "done", payload: payload},
		{name: "replication deleted", payload: payload, err: dom.ErrNotFound},
		{name: "locked", payload: payload, locked: true, wantRetry: true},
		{name: "failed", payload: payload, err: errors.New("failed"), wantRevoke: true},
		{name: "invalid payload", payload: []byte("{"), wantRevoke: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			userLocker := store.NewUserLocker(c, time.Second)
			if tt.locked {
				_, err := userLocker.Lock(t.Context(), id.User(), store.WithDuration(time.Minute))
				r.NoError(err)
			}
			manager := replication.NewManager(scheduleCredsStub{}, nil, nil, schedulePolicyStub{err: tt.err}, nil, nil, nil,
				store.NewReplicationStatusLocker(c, time.Second), userLocker, 0, "", nil)
			ctrl := NewScheduleCtrl(&Config{SchedulePollInterval: time.Minute}, manager)

			var rlErr *dom.ErrRateLimitExceeded
			r.ErrorAs(ctrl.HandleReplicationSchedule(t.Context(), nil), &rlErr, "schedule task always retries itself")
			r.Equal(time.Minute, rlErr.RetryIn)

			err := ctrl.HandleReplicationRestart(t.Context(), asynq.NewTask(tasks.TypeApiReplicationRestart, tt.payload))
			r.Equal(tt.wantRetry, dom.IsErrRateLimitExceeded(err))
			r.Equal(tt.wantRevoke, errors.Is(err, asynq.RevokeTask), "failed task is dropped, not archived")
			r.Equal(tt.wantRetry || tt.wantRevoke, err != nil)
		})
	}
}
