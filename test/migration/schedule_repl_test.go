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

package migration

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

var schedulePolls = 5 * app.WorkerRetryConf.SchedulePollInterval

// yearlySchedule has no tick within months of the test run: a restart is due only after makeRestartDue.
func yearlySchedule() *string {
	return new(fmt.Sprintf("0 0 1 %d *", time.Now().AddDate(0, 6, 0).Month()))
}

func replStatusKey(id *pb.ReplicationID) string {
	if id.FromBucket == nil {
		return fmt.Sprintf("p:repl_status_user:%s:%s:%s", id.User, id.FromStorage, id.ToStorage)
	}
	return fmt.Sprintf("p:repl_status_bucket:%s:%s:%s:%s:%s", id.User, id.FromStorage, id.ToStorage, *id.FromBucket, *id.ToBucket)
}

func makeRestartDue(t *testing.T, id *pb.ReplicationID) time.Time {
	t.Helper()
	r := require.New(t)
	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	defer configDB.Close()
	key := replStatusKey(id)
	past := time.Now().AddDate(-2, 0, 0).Truncate(time.Second)
	r.EqualValues(1, configDB.Exists(t.Context(), key).Val(), "status key %s", key)
	r.NoError(configDB.HSet(t.Context(), key, "created_at", past, "init_started_at", past).Err())
	return past
}

func waitInitDoneAt(t *testing.T, e app.EmbeddedEnv, id *pb.ReplicationID) *pb.Replication {
	t.Helper()
	var repl *pb.Replication
	require.Eventually(t, func() bool {
		var err error
		repl, err = e.PolicyClient.GetReplication(t.Context(), id)
		return err == nil && repl.InitDoneAt != nil
	}, e.WaitLong, e.RetryShort, "init_done_at must be set")
	require.True(t, repl.IsInitDone)
	return repl
}

func bucketReplID(bucket string) *pb.ReplicationID {
	return &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: &bucket, ToBucket: &bucket}
}

func TestSchedule_DueRestartFiresOnce(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const bucket = "schedule"
	fillBucket(t, e.MainClient, bucket, 3, 64)
	id, schedule := bucketReplID(bucket), yearlySchedule()
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Schedule: schedule}})
	r.NoError(err)
	repl := waitInitDoneAt(t, e, id)
	r.Equal(3, countObjs(e.F1Client, bucket), "init_done_at is set after all objects are copied")
	r.Equal(*schedule, repl.Opts.GetSchedule())
	r.Equal(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
	r.Empty(repl.InitHistory)

	putObj(t, e.MainClient, bucket, "added", "added on source")
	past := makeRestartDue(t, id)
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.InitStartedAt.AsTime().After(past) && repl.InitDoneAt != nil
	}, e.WaitLong, e.RetryShort, "due replication must be restarted and done")
	requireBucketsEqual(t, e, bucket)
	r.False(repl.InitDoneAt.AsTime().Before(repl.InitStartedAt.AsTime()), "init_done_at belongs to the restarted replication")
	r.Len(repl.InitHistory, 1)
	r.Contains(repl.InitHistory[0], "mode: migration, started_at: "+past.Format(time.RFC3339))
	r.NotContains(repl.InitHistory[0], "init_done_at: ,")

	restartedAt := repl.InitStartedAt.AsTime()
	time.Sleep(schedulePolls)
	repl, err = e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.Equal(restartedAt, repl.InitStartedAt.AsTime(), "due restart fires once")
	r.Len(repl.InitHistory, 1)

	list, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Equal(repl.InitHistory, list.Replications[0].InitHistory)
	list, err = e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{HideInitHistory: true})
	r.NoError(err)
	r.Empty(list.Replications[0].InitHistory)

	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id})
	r.NoError(err)
	past = makeRestartDue(t, id)
	time.Sleep(schedulePolls)
	repl, err = e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.Nil(repl.Opts.Schedule)
	r.True(past.Equal(repl.InitStartedAt.AsTime()), "replication without schedule is not restarted")

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	repl = waitInitDoneAt(t, e, id)
	r.Empty(repl.InitHistory, "history of the deleted replication is removed")
	r.Equal(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
}

func TestSchedule_DelayedWhilePaused(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	fillBucket(t, e.MainClient, "schedule-paused", 1, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Schedule: yearlySchedule()}})
	r.NoError(err)
	waitInitDoneAt(t, e, id)
	_, err = e.PolicyClient.PauseReplication(ctx, id)
	r.NoError(err)
	past := makeRestartDue(t, id)

	time.Sleep(schedulePolls)
	repl, err := e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.True(past.Equal(repl.InitStartedAt.AsTime()), "paused replication is not restarted")

	_, err = e.PolicyClient.ResumeReplication(ctx, id)
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.InitStartedAt.AsTime().After(past)
	}, e.WaitLong, e.RetryShort, "resumed replication must be restarted")
}

func TestSchedule_DelayedWhileListing(t *testing.T) {
	r := require.New(t)
	const bucket = "schedule-listing"
	var gate sync.RWMutex
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("main", func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			gate.RLock()
			defer gate.RUnlock()
			next.ServeHTTP(w, req)
		})
	}))
	ctx := t.Context()

	fillBucket(t, e.MainClient, bucket, 1, 64)
	id := bucketReplID(bucket)
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Schedule: yearlySchedule()}})
	r.NoError(err)
	waitInitDoneAt(t, e, id)

	gate.Lock()
	openGate := sync.OnceFunc(gate.Unlock)
	t.Cleanup(openGate)
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	past := makeRestartDue(t, id)
	time.Sleep(schedulePolls)
	repl, err := e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.False(repl.IsInitDone)
	r.Nil(repl.InitDoneAt, "restart removes init_done_at until initial replication is done again")
	r.True(past.Equal(repl.InitStartedAt.AsTime()), "replication is not restarted while the source is listed")

	openGate()
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.InitStartedAt.AsTime().After(past) && repl.InitDoneAt != nil
	}, e.WaitLong, e.RetryShort, "replication must be restarted after listing")
	r.Len(repl.InitHistory, 2, "manual and scheduled restart")
}

func TestSchedule_ContinuesWhenReplicationFails(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	opts := &pb.ReplicationOpts{Schedule: yearlySchedule()}
	broken, healthy := bucketReplID("schedule-broken"), bucketReplID("schedule-healthy")
	for _, id := range []*pb.ReplicationID{broken, healthy} {
		r.NoError(e.MainClient.MakeBucket(ctx, *id.FromBucket, mclient.MakeBucketOptions{}))
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: opts})
		r.NoError(err)
		waitInitDoneAt(t, e, id)
	}
	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	defer configDB.Close()
	r.NoError(configDB.HSet(ctx, replStatusKey(broken), "schedule", "invalid").Err())
	requireRestarted := func(id *pb.ReplicationID, past time.Time) {
		t.Helper()
		r.Eventually(func() bool {
			repl, err := e.PolicyClient.GetReplication(ctx, id)
			return err == nil && repl.InitStartedAt.AsTime().After(past)
		}, e.WaitLong, e.RetryShort, "due replication must be restarted")
	}

	brokenPast := makeRestartDue(t, broken)
	requireRestarted(healthy, makeRestartDue(t, healthy))
	time.Sleep(schedulePolls)
	repl, err := e.PolicyClient.GetReplication(ctx, broken)
	r.NoError(err)
	r.True(brokenPast.Equal(repl.InitStartedAt.AsTime()), "replication with invalid schedule is not restarted")

	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: broken, Opts: opts})
	r.NoError(err)
	requireRestarted(broken, brokenPast)
	queue, err := newInspector(t).GetQueueInfo(string(tasks.QueueAPI))
	r.NoError(err)
	r.Zero(queue.Archived)
	r.Zero(queue.FailedTotal, "schedule task does not fail")
}

func TestSchedule_API(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const bucket = "schedule-api"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := bucketReplID(bucket)
	withSchedule := &pb.ReplicationOpts{Schedule: yearlySchedule()}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Schedule: new("invalid")}})
	r.Equal(codes.InvalidArgument, status.Code(err), "add with invalid schedule")
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: withSchedule})
	r.NoError(err)
	waitInitDone(t, e, id)
	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id, Opts: &pb.ReplicationOpts{Schedule: new("invalid")}})
	r.Equal(codes.InvalidArgument, status.Code(err), "update with invalid schedule")

	_, err = e.PolicyClient.SwitchWithDowntime(ctx, &pb.SwitchDowntimeRequest{ReplicationId: id})
	r.Equal(codes.InvalidArgument, status.Code(err), "downtime switch of replication with schedule")
	_, err = e.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{ReplicationId: id, MultipartTtl: durationpb.New(time.Minute)})
	r.Equal(codes.InvalidArgument, status.Code(err), "zero-downtime switch of replication with schedule")

	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id})
	r.NoError(err)
	_, err = e.PolicyClient.SwitchWithDowntime(ctx, &pb.SwitchDowntimeRequest{ReplicationId: id, DowntimeOpts: &pb.SwitchDowntimeOpts{Cron: yearlySchedule()}})
	r.NoError(err)
	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id, Opts: withSchedule})
	r.Equal(codes.InvalidArgument, status.Code(err), "schedule for replication with switch")
}

func TestInitHistory_ReadOnlyWhenShown(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	if e.Redis == nil {
		t.Skip("requires miniredis")
	}
	ctx := t.Context()

	const bucket = "history-reads"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := bucketReplID(bucket)
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)

	var historyReads, statusReads atomic.Int64
	e.Redis.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if len(args) > 0 && strings.EqualFold(cmd, "LRANGE") && strings.HasPrefix(args[0], "p:repl_init_") {
			historyReads.Add(1)
		}
		if len(args) > 0 && strings.EqualFold(cmd, "HGETALL") && args[0] == replStatusKey(id) {
			statusReads.Add(1)
		}
		return false
	})
	t.Cleanup(func() { e.Redis.Server().SetPreHook(nil) })
	r.Eventually(func() bool { return statusReads.Load() >= 3 }, e.WaitLong, e.RetryShort, "schedule task must check the replication")
	r.Zero(historyReads.Load(), "schedule task must not read the history")

	list, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{HideInitHistory: true})
	r.NoError(err)
	r.Len(list.Replications, 1)
	r.Empty(list.Replications[0].InitHistory)
	r.Zero(historyReads.Load(), "hidden history must not be read")

	list, err = e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(list.Replications[0].InitHistory, 1)
	r.EqualValues(1, historyReads.Load())

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := e.PolicyClient.StreamReplication(streamCtx, id)
	r.NoError(err)
	repl, err := stream.Recv()
	r.NoError(err)
	r.Len(repl.InitHistory, 1)
}

func TestInitHistorySize_FromConfig(t *testing.T) {
	r := require.New(t)
	conf, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	conf.Worker.InitHistorySize = 1
	e := app.SetupEmbedded(t, conf, proxyConf)

	const bucket = "history-size"
	r.NoError(e.MainClient.MakeBucket(t.Context(), bucket, mclient.MakeBucketOptions{}))
	id := bucketReplID(bucket)
	_, err = e.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	for range 2 {
		_, err = e.PolicyClient.RestartReplication(t.Context(), id)
		r.NoError(err)
	}
	repl, err := e.PolicyClient.GetReplication(t.Context(), id)
	r.NoError(err)
	r.Len(repl.InitHistory, 1)
}

func TestScheduleAPI_TakesReplicationLock(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)

	const bucket = "locked"
	r.NoError(e.MainClient.MakeBucket(t.Context(), bucket, mclient.MakeBucketOptions{}))
	lockDB := util.NewRedis(workerConf.Redis, workerConf.Redis.LockDB)
	t.Cleanup(func() { r.NoError(lockDB.Close()) })
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
	schedule := yearlySchedule()
	calls := []struct {
		call func(ctx context.Context) error
		name string
	}{
		{name: "add", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: bucketReplID(bucket)})
			return err
		}},
		{name: "update options", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: bucketReplID(bucket), Opts: &pb.ReplicationOpts{Schedule: schedule}})
			return err
		}},
	}
	for _, tt := range calls {
		lock, err := store.NewReplicationStatusLocker(lockDB, 0).Lock(t.Context(), uid, store.WithDuration(time.Minute), store.WithRetry(true))
		r.NoError(err)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		r.Equal(codes.DeadlineExceeded, status.Code(tt.call(ctx)), "%s must wait for the lock", tt.name)
		cancel()
		list, err := e.PolicyClient.ListReplications(t.Context(), &pb.ListReplicationsRequest{})
		r.NoError(err)
		for _, repl := range list.Replications {
			r.Nil(repl.Opts.Schedule, "%s must not change the replication without the lock", tt.name)
		}
		if tt.name == "add" {
			r.Empty(list.Replications)
		}
		lock.Release(t.Context())
		r.NoError(tt.call(t.Context()), tt.name)
	}
}
