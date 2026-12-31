// Copyright 2026 Clyso GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package policy

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

const replicationKey = "${files:/encrypted-backup.key}"

var (
	testUserReplID   = entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("user", "main", "follower"))
	testBucketReplID = entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("user", "main", "bucket", "follower", "bucket"))
)

func addTestReplication(t *testing.T, svc *policySvc, id entity.UniversalReplicationID, opts entity.ReplicationOptions) int64 {
	t.Helper()
	var generation int64
	var err error
	if bucketID, ok := id.AsBucketID(); ok {
		generation, err = svc.AddBucketReplicationPolicy(t.Context(), bucketID, opts)
	} else if userID, ok := id.AsUserID(); ok {
		generation, err = svc.AddUserReplicationPolicy(t.Context(), userID, opts)
	}
	require.NoError(t, err)
	return generation
}

func replicationStatusOptions(s entity.ReplicationStatus) entity.ReplicationStatus {
	return entity.ReplicationStatus{
		Encryption:        s.Encryption,
		Versioning:        s.Versioning,
		Tagging:           s.Tagging,
		ACL:               s.ACL,
		Lifecycle:         s.Lifecycle,
		Policy:            s.Policy,
		PreserveACLGrants: s.PreserveACLGrants,
		SSE:               s.SSE,
		Schedule:          s.Schedule,
	}
}

func Test_ReplicationOptionsOnCreate(t *testing.T) {
	opts := entity.ReplicationOptions{EventSource: dom.EventSourceProxy, Tagging: new(true), ACL: new(false)}
	want := entity.ReplicationStatus{Tagging: new(true), ACL: new(false)}
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, "main", false)
			generation := addTestReplication(t, svc, id, opts)

			info, err := svc.GetReplicationPolicyInfoExtended(t.Context(), id)
			r.NoError(err)
			r.Equal(want, replicationStatusOptions(*info.ReplicationStatus))

			gotGeneration, gotStatus, err := svc.GetReplicationGenerationAndStatus(t.Context(), id)
			r.NoError(err)
			r.Equal(generation, gotGeneration)
			r.Equal(want, replicationStatusOptions(gotStatus))
		})
	}
}

type commandCounter struct {
	roundtrips atomic.Int64
}

func (c *commandCounter) DialHook(next redis.DialHook) redis.DialHook { return next }

func (c *commandCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		c.roundtrips.Add(1)
		return next(ctx, cmd)
	}
}

func (c *commandCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		c.roundtrips.Add(1)
		return next(ctx, cmds)
	}
}

func Test_GetReplicationGenerationAndStatus(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name+" existing replication in one roundtrip", func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, &tasks.QueueServiceMock{}, "main", false)
			generation := addTestReplication(t, svc, id, entity.ReplicationOptions{Versioning: new(false), PreserveACLGrants: new(true)})
			counter := &commandCounter{}
			c.AddHook(counter)

			gotGeneration, gotStatus, err := svc.GetReplicationGenerationAndStatus(t.Context(), id)
			r.NoError(err)
			r.Equal(generation, gotGeneration)
			r.Equal(entity.ReplicationStatus{Versioning: new(false), PreserveACLGrants: new(true)}, replicationStatusOptions(gotStatus))
			r.EqualValues(1, counter.roundtrips.Load(), "generation and status are read in one roundtrip")
		})
		t.Run(name+" missing replication", func(t *testing.T) {
			r := require.New(t)
			svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, "main", false)

			gotGeneration, gotStatus, err := svc.GetReplicationGenerationAndStatus(t.Context(), id)
			r.NoError(err)
			r.Zero(gotGeneration)
			r.Equal(entity.ReplicationStatus{}, gotStatus, "missing replication has no status")
		})
		t.Run(name+" deleted replication", func(t *testing.T) {
			r := require.New(t)
			svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, "main", false)
			addTestReplication(t, svc, id, entity.ReplicationOptions{Tagging: new(true)})
			deleteTestReplication(t, svc, id)

			gotGeneration, gotStatus, err := svc.GetReplicationGenerationAndStatus(t.Context(), id)
			r.NoError(err)
			r.EqualValues(2, gotGeneration)
			r.Equal(entity.ReplicationStatus{}, gotStatus, "deleted replication has no status")
		})
	}
}

func deleteTestReplication(t *testing.T, svc *policySvc, id entity.UniversalReplicationID) {
	t.Helper()
	if bucketID, ok := id.AsBucketID(); ok {
		require.NoError(t, deleteBucketReplication(t.Context(), svc, bucketID))
	} else if userID, ok := id.AsUserID(); ok {
		require.NoError(t, deleteUserReplication(t.Context(), svc, userID))
	}
}

func Test_UpdateReplicationOptions(t *testing.T) {
	created := entity.ReplicationOptions{EventSource: dom.EventSourceWebhook, AgentURL: "url", Tagging: new(true), ACL: new(false), Lifecycle: new(true), SSE: new(dom.SSEModeAlways), Schedule: new("0 0 * * *")}
	createdOpts := entity.ReplicationStatus{Tagging: new(true), ACL: new(false), Lifecycle: new(true), SSE: new(dom.SSEModeAlways), Schedule: new("0 0 * * *")}
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name+" replaces all options", func(t *testing.T) {
			r := require.New(t)
			svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, "main", false)
			addTestReplication(t, svc, id, created)

			r.NoError(svc.UpdateReplicationOptions(t.Context(), id, entity.ReplicationOptions{Tagging: new(false), Policy: new(true), SSE: new(dom.SSEModeNone), Schedule: new("0 1 * * *")}))
			info, err := svc.GetReplicationPolicyInfoExtended(t.Context(), id)
			r.NoError(err)
			r.Equal(entity.ReplicationStatus{Tagging: new(false), Policy: new(true), SSE: new(dom.SSEModeNone), Schedule: new("0 1 * * *")}, replicationStatusOptions(*info.ReplicationStatus), "options not in update are removed")
			r.Equal(string(dom.EventSourceWebhook), info.EventSource, "update keeps event source")
			r.Equal("url", info.AgentURL, "update keeps agent URL")

			r.NoError(svc.UpdateReplicationOptions(t.Context(), id, entity.ReplicationOptions{}))
			info, err = svc.GetReplicationPolicyInfoExtended(t.Context(), id)
			r.NoError(err)
			r.Equal(entity.ReplicationStatus{}, replicationStatusOptions(*info.ReplicationStatus), "update without options removes all")
		})
		t.Run(name+" missing replication not created", func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, &tasks.QueueServiceMock{}, "main", false)

			err := svc.UpdateReplicationOptions(t.Context(), id, created)
			r.ErrorIs(err, dom.ErrNotFound)
			keys, err := c.Keys(t.Context(), "*").Result()
			r.NoError(err)
			r.Empty(keys, "update of missing replication writes nothing")
		})
		t.Run(name+" deleted replication not resurrected", func(t *testing.T) {
			r := require.New(t)
			svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, "main", false)
			addTestReplication(t, svc, id, created)
			deleteTestReplication(t, svc, id)

			err := svc.UpdateReplicationOptions(t.Context(), id, created)
			r.ErrorIs(err, dom.ErrNotFound)
			_, err = svc.GetReplicationPolicyInfoExtended(t.Context(), id)
			r.ErrorIs(err, dom.ErrNotFound)
		})
		t.Run(name+" archived replication rejected", func(t *testing.T) {
			r := require.New(t)
			svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, "main", false)
			addTestReplication(t, svc, id, created)
			tx := svc.bucketReplicationStatusStore.TxExecutor()
			svc.archieveReplicationStatusInTx(t.Context(), tx, id)
			r.NoError(tx.Exec(t.Context()))

			err := svc.UpdateReplicationOptions(t.Context(), id, entity.ReplicationOptions{})
			r.ErrorIs(err, dom.ErrInvalidArg)
			info, err := svc.GetReplicationPolicyInfoExtended(t.Context(), id)
			r.NoError(err)
			r.Equal(createdOpts, replicationStatusOptions(*info.ReplicationStatus), "archived replication keeps its options")
		})
	}
}

func Test_DowntimeSwitchContinueReplicationCopiesOptions(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			queuesMock := &tasks.QueueServiceMock{}
			tasks.Reset(queuesMock)
			svc := newTestService(t, testutil.SetupRedis(t), queuesMock, "main", false)
			addTestReplication(t, svc, id, entity.ReplicationOptions{EventSource: dom.EventSourceProxy, Tagging: new(false), ACL: new(true), SSE: new(dom.SSEModeCopy)})

			backwards := id.Swap()
			stale := entity.ReplicationStatus{Versioning: new(true), Tagging: new(true)}
			tx := svc.bucketReplicationStatusStore.TxExecutor()
			if bucketID, ok := backwards.AsBucketID(); ok {
				_ = svc.bucketReplicationStatusStore.WithExecutor(tx).AddOp(ctx, bucketID, stale)
			} else if userID, ok := backwards.AsUserID(); ok {
				_ = svc.userReplicationStatusStore.WithExecutor(tx).AddOp(ctx, userID, stale)
			}
			svc.archieveReplicationStatusInTx(ctx, tx, backwards)
			r.NoError(tx.Exec(ctx))

			queuesMock.InitReplicationInProgress(id)
			r.NoError(svc.SetDowntimeReplicationSwitch(ctx, id, &entity.ReplicationSwitchDowntimeOpts{Cron: stringPtr("0 0 * * *"), ContinueReplication: true}))
			r.NoError(svc.UpdateDowntimeSwitchStatus(ctx, id, entity.StatusInProgress, "test"))
			r.NoError(svc.UpdateDowntimeSwitchStatus(ctx, id, entity.StatusCheckInProgress, "test"))
			r.NoError(svc.UpdateDowntimeSwitchStatus(ctx, id, entity.StatusDone, "test"))

			info, err := svc.GetReplicationPolicyInfoExtended(ctx, backwards)
			r.NoError(err)
			r.Equal(entity.ReplicationStatus{Tagging: new(false), ACL: new(true), SSE: new(dom.SSEModeCopy)}, replicationStatusOptions(*info.ReplicationStatus), "backwards replication has the options of the original, none from its archived status")
			r.False(info.IsArchived)
		})
	}
}

func TestReplicationKeyLifetime(t *testing.T) {
	features.Set(&features.Config{Versioning: true})
	t.Cleanup(func() { features.Set(nil) })

	for name, id := range map[string]entity.UniversalReplicationID{
		"user":   testUserReplID,
		"bucket": testBucketReplID,
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			queues := newTestQueues()
			svc := newTestService(t, testutil.SetupRedis(t), queues, "main", false)

			created := entity.ReplicationOptions{
				Encryption: &entity.ReplicationEncryption{
					Format:         entity.FormatChorusV1,
					KeyReference:   replicationKey,
					ObfuscateNames: true,
					WrappedNameKey: "wrapped-name-key",
				},
				Versioning: new(false),
			}
			generation := addTestReplication(t, svc, id, created)
			queues.InitReplicationDone(id)

			r.ErrorIs(svc.UpdateReplicationOptions(ctx, id, created), dom.ErrInvalidArg, "encryption is set only at creation")
			r.NoError(svc.UpdateReplicationOptions(ctx, id, entity.ReplicationOptions{
				Versioning: new(false),
				Schedule:   new(testSchedule),
			}))

			r.ErrorIs(svc.UpdateReplicationOptions(ctx, id, entity.ReplicationOptions{}), dom.ErrInvalidArg, "omitting versioning would enable all versions")
			r.ErrorIs(svc.UpdateReplicationOptions(ctx, id, entity.ReplicationOptions{Versioning: new(true)}), dom.ErrInvalidArg)
			r.ErrorIs(svc.UpdateReplicationOptions(ctx, id, entity.ReplicationOptions{
				Encryption: &entity.ReplicationEncryption{
					Format:       entity.FormatChorusV1,
					KeyReference: "another",
				},
				Versioning: new(false),
			}), dom.ErrInvalidArg)
			r.ErrorIs(svc.UpdateReplicationOptions(ctx, id, entity.ReplicationOptions{
				Encryption: &entity.ReplicationEncryption{
					Format:       entity.FormatAuto,
					Decrypt:      true,
					KeyReference: replicationKey,
				},
				Versioning: new(false),
			}), dom.ErrInvalidArg)

			r.NoError(svc.PauseReplication(ctx, id))
			_, err := svc.CheckRestart(ctx, id)
			r.ErrorIs(err, dom.ErrInvalidArg, "paused replication cannot restart")
			r.NoError(svc.ResumeReplication(ctx, id))
			r.NoError(restartTestReplication(ctx, svc, id, 0))
			r.Len(testInitHistory(t, svc, id), 1)

			gotGeneration, status, err := svc.GetReplicationGenerationAndStatus(ctx, id)
			r.NoError(err)
			r.Equal(generation, gotGeneration)
			r.Equal(entity.ReplicationStatus{
				Encryption: created.Encryption,
				Versioning: new(false),
				Schedule:   new(testSchedule),
			}, replicationStatusOptions(status))

			currentOnly := features.SetVersioning(ctx, false)
			r.NoError(svc.UpdateReplicationOptions(currentOnly, id, entity.ReplicationOptions{}))
			_, status, err = svc.GetReplicationGenerationAndStatus(ctx, id)
			r.NoError(err)
			r.Equal(entity.ReplicationStatus{Encryption: created.Encryption}, replicationStatusOptions(status))

			prefixRules := features.SetLifecycle(features.SetPolicy(currentOnly, true), true)
			r.ErrorIs(svc.UpdateReplicationOptions(prefixRules, id, entity.ReplicationOptions{}), dom.ErrInvalidArg)
			r.ErrorIs(svc.UpdateReplicationOptions(currentOnly, id, entity.ReplicationOptions{Lifecycle: new(true)}), dom.ErrInvalidArg)
			r.ErrorIs(svc.UpdateReplicationOptions(currentOnly, id, entity.ReplicationOptions{Policy: new(true)}), dom.ErrInvalidArg)
			r.NoError(svc.UpdateReplicationOptions(prefixRules, id, entity.ReplicationOptions{
				Lifecycle: new(false),
				Policy:    new(false),
			}))

			deleteTestReplication(t, svc, id)
			addTestReplication(t, svc, id, entity.ReplicationOptions{
				Mode:       entity.ModeBackup,
				Encryption: created.Encryption,
			})
			queues.InitReplicationDone(id)
			_, err = svc.CheckModeChange(ctx, id, entity.ModeRestore, true)
			r.ErrorIs(err, dom.ErrInvalidArg, "a changed versioning default must not interrupt a backup")
			_, err = svc.CheckModeChange(prefixRules, id, entity.ModeRestore, true)
			r.NoError(err)

			deleteTestReplication(t, svc, id)
			addTestReplication(t, svc, id, entity.ReplicationOptions{})
			r.ErrorIs(svc.UpdateReplicationOptions(ctx, id, created), dom.ErrInvalidArg)
			_, status, err = svc.GetReplicationGenerationAndStatus(ctx, id)
			r.NoError(err)
			r.Equal(entity.ReplicationStatus{}, replicationStatusOptions(status))
		})
	}
}
