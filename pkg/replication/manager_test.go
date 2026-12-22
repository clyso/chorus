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

package replication

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

type schedulePolicyStub struct {
	policy.Service
	get        func(id entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error)
	restartErr error
	listErr    error
	ids        []entity.UniversalReplicationID
	initDone   []string
	restarted  []string
}

func (p *schedulePolicyStub) ListReplicationIDs(context.Context, []string) ([]entity.UniversalReplicationID, error) {
	return p.ids, p.listErr
}

func (p *schedulePolicyStub) GetReplicationPolicyInfoExtended(_ context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) {
	return p.get(id)
}

func (p *schedulePolicyStub) SetInitDone(_ context.Context, id entity.UniversalReplicationID) error {
	p.initDone = append(p.initDone, id.AsString())
	return nil
}

func (p *schedulePolicyStub) CheckRestart(_ context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatus, error) {
	p.restarted = append(p.restarted, id.AsString())
	return entity.ReplicationStatus{}, p.restartErr
}

type scheduleQueueStub struct {
	tasks.QueueServiceMock
	enqueued []any
}

func (q *scheduleQueueStub) EnqueueTask(_ context.Context, task any) error {
	q.enqueued = append(q.enqueued, task)
	return nil
}

type scheduleCredsStub struct {
	objstore.CredsService
}

func (scheduleCredsStub) ListAllUsers() []string { return []string{"user"} }

func (scheduleCredsStub) Storages() map[string]dom.StorageType {
	return map[string]dom.StorageType{"main": dom.S3}
}

type managerTest struct {
	manager    *Manager
	policy     *schedulePolicyStub
	queue      *scheduleQueueStub
	replLocker *store.ReplicationStatusLocker
	userLocker *store.UserLocker
}

func newManagerTest(t *testing.T) managerTest {
	t.Helper()
	c := testutil.SetupRedis(t)
	res := managerTest{
		policy:     &schedulePolicyStub{},
		queue:      &scheduleQueueStub{},
		replLocker: store.NewReplicationStatusLocker(c, time.Second),
		userLocker: store.NewUserLocker(c, time.Second),
	}
	res.manager = NewManager(scheduleCredsStub{}, res.queue, res.policy, nil, nil, res.replLocker, res.userLocker, 0)
	return res
}

func scheduleID(bucket string) entity.UniversalReplicationID {
	return entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("user", "main", bucket, "follower", bucket))
}

func dueStatus() entity.ReplicationStatusExtended {
	return entity.ReplicationStatusExtended{ReplicationStatus: &entity.ReplicationStatus{
		CreatedAt:  time.Now().AddDate(-2, 0, 0),
		InitDoneAt: new(time.Now()),
		Schedule:   new("0 0 1 1 *"),
	}}
}

func Test_CheckSchedules_ContinuesAfterFailure(t *testing.T) {
	r := require.New(t)
	s := newManagerTest(t)
	failed, panicked, deleted, busy := scheduleID("failed"), scheduleID("panicked"), scheduleID("deleted"), scheduleID("busy")
	due, initDone := scheduleID("due"), scheduleID("init-done")
	s.policy.ids = []entity.UniversalReplicationID{failed, panicked, deleted, busy, due, initDone}
	s.policy.get = func(id entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) {
		switch id.AsString() {
		case failed.AsString():
			return entity.ReplicationStatusExtended{}, errors.New("unable to get queue stats")
		case panicked.AsString():
			panic("test")
		case deleted.AsString():
			return entity.ReplicationStatusExtended{}, dom.ErrNotFound
		case initDone.AsString():
			return entity.ReplicationStatusExtended{ReplicationStatus: &entity.ReplicationStatus{CreatedAt: time.Now()}}, nil
		default:
			return dueStatus(), nil
		}
	}
	lock, err := s.replLocker.Lock(t.Context(), busy, store.WithDuration(time.Minute))
	r.NoError(err)

	r.NoError(s.manager.CheckSchedules(t.Context()))
	r.Equal([]any{tasks.ReplicationRestartPayload{ID: due}}, s.queue.enqueued)
	r.Equal([]string{initDone.AsString()}, s.policy.initDone, "init_done_at is set once and without a schedule")

	lock.Release(t.Context())
	s.queue.enqueued = nil
	r.NoError(s.manager.CheckSchedules(t.Context()))
	r.Equal([]any{tasks.ReplicationRestartPayload{ID: busy}, tasks.ReplicationRestartPayload{ID: due}}, s.queue.enqueued, "busy replication is checked in the next pass")
}

func Test_RestartIfDue(t *testing.T) {
	id := scheduleID("bucket")
	due := func(entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) { return dueStatus(), nil }
	tests := []struct {
		get           func(id entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error)
		lock          func(s managerTest) (*store.Lock, error)
		restartErr    error
		name          string
		wantErr       string
		wantRestarted bool
		wantLocked    bool
	}{
		{
			name: "restarted by user while in the queue",
			get: func(entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) {
				res := dueStatus()
				res.RestartedAt = new(time.Now().Add(time.Hour))
				return res, nil
			},
		},
		{
			name: "deleted",
			get: func(entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) {
				return entity.ReplicationStatusExtended{}, dom.ErrNotFound
			},
			wantErr: dom.ErrNotFound.Error(),
		},
		{name: "restart failed", get: due, restartErr: errors.New("failed"), wantRestarted: true, wantErr: "failed"},
		{
			name:    "panic",
			get:     func(entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) { panic("test") },
			wantErr: "panic: test",
		},
		{
			name: "user locked",
			get:  due,
			lock: func(s managerTest) (*store.Lock, error) {
				return s.userLocker.Lock(t.Context(), id.User(), store.WithDuration(time.Minute))
			},
			wantLocked: true,
		},
		{
			name: "replication locked",
			get:  due,
			lock: func(s managerTest) (*store.Lock, error) {
				return s.replLocker.Lock(t.Context(), id, store.WithDuration(time.Minute))
			},
			wantLocked: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			s := newManagerTest(t)
			s.policy.get = tt.get
			s.policy.restartErr = tt.restartErr
			if tt.lock != nil {
				_, err := tt.lock(s)
				r.NoError(err)
			}
			err := s.manager.RestartIfDue(t.Context(), id)
			r.Equal(tt.wantRestarted, len(s.policy.restarted) == 1)
			r.Equal(tt.wantLocked, dom.IsErrRateLimitExceeded(err))
			if tt.wantErr != "" {
				r.ErrorContains(err, tt.wantErr)
			} else if !tt.wantLocked {
				r.NoError(err)
			}
		})
	}
}

type interruptedQueueStub struct {
	tasks.QueueServiceMock
	enqueueErr    error
	onRemoveTasks func()
	restartTasks  int
}

func (q *interruptedQueueStub) EnqueueTask(_ context.Context, task any) error {
	if _, ok := task.(tasks.ReplicationRestartPayload); ok {
		q.restartTasks++
		return nil
	}
	return q.enqueueErr
}

func (q *interruptedQueueStub) RemoveTasks(ctx context.Context, queue string) (int, error) {
	q.onRemoveTasks()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	return q.QueueServiceMock.RemoveTasks(ctx, queue)
}

func Test_RestartIfDue_Interrupted(t *testing.T) {
	for name, copying := range map[string]int{"init replication done": 0, "copy tasks left": 1} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			id := scheduleID("bucket")
			bucketID, _ := id.AsBucketID()
			queue := &interruptedQueueStub{onRemoveTasks: func() {}, enqueueErr: errors.New("redis is down")}
			queue.Queues = map[string]int{tasks.InitMigrationCopyQueue(id): copying}
			queue.Paused = map[string]bool{}
			policySvc, err := policy.NewService(ctx, c, queue, "main", false, []string{"user"})
			r.NoError(err)
			manager := NewManager(scheduleCredsStub{}, queue, policySvc,
				store.NewMigrationObjectListStateStore(c), store.NewMigrationBucketListStateStore(c),
				store.NewReplicationStatusLocker(c, time.Second), store.NewUserLocker(c, time.Second), 0)
			getStatus := func() entity.ReplicationStatusExtended {
				res, err := policySvc.GetReplicationPolicyInfoExtended(ctx, id)
				r.NoError(err)
				return res
			}
			getHistory := func() []string {
				res, err := policySvc.GetRestartHistory(ctx, id)
				r.NoError(err)
				return res[0]
			}

			entity.TimeNow = func() time.Time { return time.Now().AddDate(-2, 0, 0) }
			t.Cleanup(func() { entity.TimeNow = time.Now })
			_, err = policySvc.AddBucketReplicationPolicy(ctx, bucketID, entity.ReplicationOptions{Schedule: new("0 0 1 1 *")})
			r.NoError(err)
			entity.TimeNow = time.Now
			r.NoError(manager.CheckSchedules(ctx))
			r.Equal(1, queue.restartTasks)
			before := getStatus()
			r.Equal(copying == 0, before.InitDoneAt != nil)

			r.ErrorIs(manager.RestartIfDue(ctx, id), queue.enqueueErr)
			r.NoError(manager.CheckSchedules(ctx))
			after := getStatus()
			r.Equal(before.InitDoneAt, after.InitDoneAt, "failed restart must not look like a finished initial replication")
			r.Nil(after.RestartedAt)
			r.Empty(getHistory())
			r.Equal(2, queue.restartTasks, "failed restart is still due")

			queue.enqueueErr = nil
			canceled, cancel := context.WithCancel(ctx)
			queue.onRemoveTasks = cancel
			r.NoError(manager.RestartIfDue(canceled, id), "canceled context does not stop a restart halfway")
			after = getStatus()
			r.NotNil(after.RestartedAt)
			r.Nil(after.InitDoneAt)
			r.Len(getHistory(), 1)
		})
	}
}

type failingSteps struct {
	tasks.QueueService
	policy.Service
	step string
}

var errStepFailed = errors.New("step failed")

func (f *failingSteps) fail(step string) error {
	if f.step == step {
		return errStepFailed
	}
	return nil
}

func (f *failingSteps) RemoveTasks(ctx context.Context, queue string) (int, error) {
	if err := f.fail("remove tasks"); err != nil {
		return 0, err
	}
	return f.QueueService.RemoveTasks(ctx, queue)
}

func (f *failingSteps) EnqueueTask(ctx context.Context, task any) error {
	if err := f.fail("enqueue"); err != nil {
		return err
	}
	return f.QueueService.EnqueueTask(ctx, task)
}

func (f *failingSteps) MarkRestarted(ctx context.Context, id entity.UniversalReplicationID, prev entity.ReplicationStatus, historySize int) error {
	if err := f.fail("mark restarted"); err != nil {
		return err
	}
	return f.Service.MarkRestarted(ctx, id, prev, historySize)
}

func (f *failingSteps) DialHook(next redis.DialHook) redis.DialHook { return next }

func (f *failingSteps) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (f *failingSteps) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		for step, key := range map[string]string{"delete object list state": "m:objectlist", "delete bucket list state": "m:bucketlist"} {
			if err := f.fail(step); err != nil && strings.Contains(cmd.String(), key) {
				cmd.SetErr(err)
				return err
			}
		}
		return next(ctx, cmd)
	}
}

func Test_Restart_RepeatAfterFailure(t *testing.T) {
	bucketID := entity.NewBucketReplicationPolicy("user", "main", "bucket", "follower", "bucket")
	userID := entity.NewUserReplicationPolicy("user", "main", "follower")
	for _, step := range []string{"remove tasks", "delete object list state", "delete bucket list state", "enqueue", "mark restarted"} {
		for name, id := range map[string]entity.UniversalReplicationID{
			"user":   entity.UniversalFromUserReplication(userID),
			"bucket": entity.UniversalFromBucketReplication(bucketID),
		} {
			t.Run(step+"/"+name, func(t *testing.T) {
				r := require.New(t)
				ctx := t.Context()
				c := testutil.SetupRedis(t)
				inspector := asynq.NewInspectorFromRedisClient(c)
				defer inspector.Close()
				client := asynq.NewClientFromRedisClient(c)
				defer client.Close()
				queueSvc := tasks.NewQueueService(client, inspector)
				policySvc, err := policy.NewService(ctx, c, queueSvc, "main", false, []string{"user"})
				r.NoError(err)
				steps := &failingSteps{QueueService: queueSvc, Service: policySvc}
				c.AddHook(steps)
				manager := NewManager(scheduleCredsStub{}, steps, steps,
					store.NewMigrationObjectListStateStore(c), store.NewMigrationBucketListStateStore(c), nil, nil, 0)

				var generation int64
				if _, ok := id.AsBucketID(); ok {
					generation, err = policySvc.AddBucketReplicationPolicy(ctx, bucketID, entity.ReplicationOptions{})
				} else {
					generation, err = policySvc.AddUserReplicationPolicy(ctx, userID, entity.ReplicationOptions{})
				}
				r.NoError(err)
				firstTask, err := manager.InitTask(id)
				r.NoError(err)
				firstTask.SetReplicationID(id, generation)
				r.NoError(queueSvc.EnqueueTask(ctx, firstTask))
				r.NoError(policySvc.IncrementReplicationFailed(ctx, id, tasks.QueueMigrateCopyObjectPrefix))
				r.NoError(policySvc.IncrementReplicationFailed(ctx, id, tasks.QueueMigrateListObjectsPrefix))
				getState := func() (entity.ReplicationStatus, []string) {
					_, status, err := policySvc.GetReplicationGenerationAndStatus(ctx, id)
					r.NoError(err)
					history, err := policySvc.GetRestartHistory(ctx, id)
					r.NoError(err)
					return status, history[0]
				}
				before, _ := getState()

				steps.step = step
				r.ErrorIs(manager.Restart(ctx, id), errStepFailed)
				status, history := getState()
				r.Equal(before, status, "failed restart must not change the status")
				r.Empty(history)

				steps.step = ""
				r.NoError(manager.Restart(ctx, id), "repeated restart must succeed")
				status, history = getState()
				r.NotNil(status.RestartedAt)
				r.Zero(status.InitObjFailed + status.InitListFailed)
				r.Len(history, 1)
				r.Contains(history[0], "init_obj_failed: 1, init_list_failed: 1")
				queue := tasks.InitMigrationListQueue(id)
				pending, err := inspector.ListPendingTasks(queue)
				r.NoError(err)
				r.Len(pending, 1, "exactly one first task")
				info, err := inspector.GetQueueInfo(queue)
				r.NoError(err)
				r.Equal(1, info.Size)
			})
		}
	}
}
