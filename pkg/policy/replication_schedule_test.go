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

package policy

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

const testSchedule = "0 0 * * *"

func newTestQueues() *tasks.QueueServiceMock {
	return &tasks.QueueServiceMock{Queues: map[string]int{}, Paused: map[string]bool{}}
}

func setTestTime(t *testing.T, now time.Time) {
	t.Helper()
	entity.TimeNow = func() time.Time { return now }
	t.Cleanup(func() { entity.TimeNow = time.Now })
}

func restartTestReplication(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID, historySize int) error {
	prev, err := svc.CheckRestart(ctx, id)
	if err != nil {
		return err
	}
	return svc.MarkRestarted(ctx, id, prev, historySize)
}

func testInitHistory(t *testing.T, svc *policySvc, id entity.UniversalReplicationID) []string {
	t.Helper()
	res, err := svc.GetInitHistory(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, res, 1)
	return res[0]
}

func Test_MarkRestarted_KeepsNewFailures(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			svc := newTestService(t, testutil.SetupRedis(t), newTestQueues(), "main", false)
			addTestReplication(t, svc, id, entity.ReplicationOptions{})
			fail := func(queue tasks.Queue) { r.NoError(svc.IncrementReplicationFailed(ctx, id, queue)) }
			fail(tasks.QueueMigrateCopyObjectPrefix)
			fail(tasks.QueueMigrateListObjectsPrefix)
			fail(tasks.QueueMigrateListObjectsPrefix)
			prev, err := svc.CheckRestart(ctx, id)
			r.NoError(err)
			fail(tasks.QueueMigrateCopyObjectPrefix)
			fail(tasks.QueueMigrateListObjectsPrefix)
			r.NoError(svc.MarkRestarted(ctx, id, prev, 0))

			info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
			r.NoError(err)
			r.EqualValues(1, info.InitObjFailed, "failure of the new listing is kept")
			r.EqualValues(1, info.InitListFailed, "failure of the new listing is kept")
			history := testInitHistory(t, svc, id)
			r.Len(history, 1)
			r.Contains(history[0], "init_obj_failed: 1, init_list_failed: 2")
		})
	}
}

func Test_InitHistory(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			queues := newTestQueues()
			svc := newTestService(t, c, queues, "main", false)
			start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.Local)
			at := func(hour int) time.Time { return start.Add(time.Duration(hour) * time.Hour) }
			restart := func(hour, historySize int) []string {
				setTestTime(t, at(hour))
				r.NoError(restartTestReplication(ctx, svc, id, historySize))
				info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
				r.NoError(err)
				r.Nil(info.InitDoneAt, "restart removes init_done_at")
				return testInitHistory(t, svc, id)
			}
			entry := func(startedAt time.Time, initDoneAt string, objFailed, listFailed int) string {
				return fmt.Sprintf("mode: migration, started_at: %s, init_done_at: %s, init_obj_failed: %d, init_list_failed: %d", startedAt.Format(time.RFC3339), initDoneAt, objFailed, listFailed)
			}

			setTestTime(t, at(0))
			addTestReplication(t, svc, id, entity.ReplicationOptions{})
			info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
			r.NoError(err)
			r.Empty(testInitHistory(t, svc, id))
			r.Nil(info.InitDoneAt)

			setTestTime(t, at(1))
			r.NoError(svc.SetInitDone(ctx, id))
			r.NoError(svc.IncrementReplicationFailed(ctx, id, tasks.QueueMigrateCopyObjectPrefix))
			r.NoError(svc.IncrementReplicationFailed(ctx, id, tasks.QueueMigrateCopyObjectPrefix))
			r.NoError(svc.IncrementReplicationFailed(ctx, id, tasks.QueueMigrateListObjectsPrefix))
			want := []string{entry(at(0), at(1).Format(time.RFC3339), 2, 1)}
			r.Equal(want, restart(2, 0))

			queues.InitReplicationInProgress(id)
			want = append(want, entry(at(2), "", 0, 0))
			r.Equal(want, restart(3, 0), "init_done_at of unfinished initial replication is empty")

			queues.InitReplicationDone(id)
			want = append(want, entry(at(3), at(4).Format(time.RFC3339), 0, 0))
			r.Equal(want, restart(4, 0), "initial replication is done but init_done_at is not set yet")

			queues.InitReplicationInProgress(id)
			want = append(want, entry(at(4), "", 0, 0))
			r.Equal(want[2:], restart(5, 2), "the oldest entries are dropped")

			tx := svc.bucketReplicationStatusStore.TxExecutor()
			svc.archieveReplicationStatusInTx(ctx, tx, id)
			r.NoError(tx.Exec(ctx))
			r.Equal(want[2:], testInitHistory(t, svc, id), "archive keeps history")

			deleteTestReplication(t, svc, id)
			keys, err := c.Keys(ctx, "p:repl_init_*").Result()
			r.NoError(err)
			r.Empty(keys, "delete removes history")
		})
	}
}

func Test_ContinueReplicationDropsResultsOfArchivedReplication(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			queues := newTestQueues()
			svc := newTestService(t, testutil.SetupRedis(t), queues, "main", false)
			switchReplication := func(id entity.UniversalReplicationID) {
				r.NoError(svc.SetDowntimeReplicationSwitch(ctx, id, &entity.ReplicationSwitchDowntimeOpts{ContinueReplication: true}))
				for _, status := range []entity.ReplicationSwitchStatus{entity.StatusInProgress, entity.StatusCheckInProgress, entity.StatusDone} {
					r.NoError(svc.UpdateDowntimeSwitchStatus(ctx, id, status, "test"))
				}
				r.NoError(svc.DeleteReplicationSwitch(ctx, id))
			}
			addTestReplication(t, svc, id, entity.ReplicationOptions{})
			r.NoError(restartTestReplication(ctx, svc, id, 0))
			r.NoError(svc.SetInitDone(ctx, id))

			switchReplication(id)
			info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
			r.NoError(err)
			r.True(info.IsArchived)
			r.NotNil(info.InitDoneAt)
			r.Len(testInitHistory(t, svc, id), 1)

			switchReplication(id.Swap())
			info, err = svc.GetReplicationPolicyInfoExtended(ctx, id)
			r.NoError(err)
			r.False(info.IsArchived, "replication is created again")
			r.Nil(info.InitDoneAt)
			r.Equal(info.CreatedAt, info.RunStartedAt(), "restart of the archived replication does not count")
			r.Empty(testInitHistory(t, svc, id))
		})
	}
}

func Test_RepeatedDowntimeSwitchDoneKeepsReverseReplication(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, newTestQueues(), "main", false)
			addTestReplication(t, svc, id, entity.ReplicationOptions{})
			r.NoError(svc.SetDowntimeReplicationSwitch(ctx, id, &entity.ReplicationSwitchDowntimeOpts{ContinueReplication: true}))
			for _, status := range []entity.ReplicationSwitchStatus{entity.StatusInProgress, entity.StatusCheckInProgress, entity.StatusDone} {
				r.NoError(svc.UpdateDowntimeSwitchStatus(ctx, id, status, "test"))
			}
			reverse := id.Swap()
			r.NoError(restartTestReplication(ctx, svc, reverse, 0))
			before, err := svc.GetReplicationPolicyInfoExtended(ctx, reverse)
			r.NoError(err)
			r.NotNil(before.InitStartedAt)

			r.NoError(svc.UpdateDowntimeSwitchStatus(ctx, id, entity.StatusDone, "test"))
			after, err := svc.GetReplicationPolicyInfoExtended(ctx, reverse)
			r.NoError(err)
			r.NotNil(after.InitStartedAt)
			r.True(before.InitStartedAt.Equal(*after.InitStartedAt))
		})
	}
}

func Test_SetInitDone_MissingReplication(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, newTestQueues(), "main", false)
			r.ErrorIs(svc.SetInitDone(t.Context(), id), dom.ErrNotFound)
			keys, err := c.Keys(t.Context(), "*").Result()
			r.NoError(err)
			r.Empty(keys, "status must not be created")
		})
	}
}

func Test_ScheduleExcludesSwitch(t *testing.T) {
	withSchedule := entity.ReplicationOptions{Schedule: new(testSchedule)}
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		addSwitch := map[string]func(svc *policySvc) error{
			"downtime": func(svc *policySvc) error {
				return svc.SetDowntimeReplicationSwitch(t.Context(), id, &entity.ReplicationSwitchDowntimeOpts{Cron: new(testSchedule)})
			},
			"zero downtime": func(svc *policySvc) error {
				return svc.AddZeroDowntimeReplicationSwitch(t.Context(), id, &entity.ReplicationSwitchZeroDowntimeOpts{MultipartTTL: time.Hour})
			},
		}
		for switchName, add := range addSwitch {
			t.Run(name+" "+switchName, func(t *testing.T) {
				r := require.New(t)
				svc := newTestService(t, testutil.SetupRedis(t), newTestQueues(), "main", false)
				addTestReplication(t, svc, id, withSchedule)
				err := add(svc)
				r.ErrorIs(err, dom.ErrInvalidArg)
				r.ErrorContains(err, "schedule")
				_, err = svc.GetReplicationSwitchInfo(t.Context(), id)
				r.ErrorIs(err, dom.ErrNotFound, "rejected switch is not created")

				r.NoError(svc.UpdateReplicationOptions(t.Context(), id, entity.ReplicationOptions{}))
				r.NoError(add(svc), "switch is allowed after the schedule is removed")
				r.ErrorIs(svc.UpdateReplicationOptions(t.Context(), id, withSchedule), dom.ErrInvalidArg)
				info, err := svc.GetReplicationPolicyInfoExtended(t.Context(), id)
				r.NoError(err)
				r.Nil(info.Schedule)
			})
		}
	}
}

func Test_ListReplicationIDs(t *testing.T) {
	r := require.New(t)
	svc := newTestService(t, testutil.SetupRedis(t), newTestQueues(), "main", false)
	ids, err := svc.ListReplicationIDs(t.Context(), []string{"user", "other"})
	r.NoError(err)
	r.Empty(ids)

	bucket1 := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("other", "main", "b1", "follower", "b1"))
	bucket2 := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("other", "main", "b2", "follower", "b2"))
	want := []entity.UniversalReplicationID{testUserReplID, bucket1, bucket2}
	for _, id := range want {
		addTestReplication(t, svc, id, entity.ReplicationOptions{})
	}
	ids, err = svc.ListReplicationIDs(t.Context(), []string{"user", "other"})
	r.NoError(err)
	r.ElementsMatch(want, ids)
}

func Test_GetInitHistory(t *testing.T) {
	r := require.New(t)
	svc := newTestService(t, testutil.SetupRedis(t), newTestQueues(), "main", false)
	other := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("other", "main", "b1", "follower", "b1"))
	for i, id := range []entity.UniversalReplicationID{testUserReplID, other} {
		addTestReplication(t, svc, id, entity.ReplicationOptions{})
		for range i + 1 {
			r.NoError(restartTestReplication(t.Context(), svc, id, 0))
		}
	}
	res, err := svc.GetInitHistory(t.Context(), other, testBucketReplID, testUserReplID)
	r.NoError(err)
	r.Len(res, 3)
	r.Len(res[0], 2)
	r.Empty(res[1], "missing replication has no history")
	r.Len(res[2], 1)

	res, err = svc.GetInitHistory(t.Context())
	r.NoError(err)
	r.Empty(res)
}

func Test_CheckModeChange_Restore(t *testing.T) {
	for name, id := range map[string]entity.UniversalReplicationID{"user": testUserReplID, "bucket": testBucketReplID} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, newTestQueues(), "main", false)
			addTestReplication(t, svc, id, entity.ReplicationOptions{})
			_, err := svc.CheckModeChange(ctx, id, entity.ModeRestore, true)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.ErrorContains(err, "not a backup")

			other := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{User: id.User(), FromStorage: id.FromStorage(), ToStorage: "backup-1"})
			another := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{User: id.User(), FromStorage: id.FromStorage(), ToStorage: "backup-2"})
			if bucketID, ok := id.AsBucketID(); ok {
				bucketID.ToStorage = "backup-1"
				other = entity.UniversalFromBucketReplication(bucketID)
				bucketID.ToStorage = "backup-2"
				another = entity.UniversalFromBucketReplication(bucketID)
			}
			addTestReplication(t, svc, other, entity.ReplicationOptions{Mode: entity.ModeBackup})
			addTestReplication(t, svc, another, entity.ReplicationOptions{Mode: entity.ModeBackup})
			r.NoError(svc.StartRun(ctx, other, entity.ReplicationStatus{}, entity.ModeRestore, 0))
			_, err = svc.CheckModeChange(ctx, another, entity.ModeRestore, true)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.ErrorContains(err, "being restored by replication")
		})
	}
}
