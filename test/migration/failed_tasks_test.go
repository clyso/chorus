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

package migration

import (
	"bytes"
	"testing"
	"time"

	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func TestFailedTasks_DroppedAndCounted(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()

	fillBucket(t, e.MainClient, "synced", 3, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	uid := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{User: user, FromStorage: "main", ToStorage: "f1"})
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryShort)
	r.Equal(3, countObjs(e.F1Client, "synced"))

	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
	r.NoError(err)
	queueSvc := tasks.NewQueueService(e.TaskClient, insp)

	// bucket created on the source only: copies to it fail until it is created on the destination
	const noDstBucket, initObj, eventObj = "no-dst", "init-obj", "event-obj"
	r.NoError(e.MainClient.MakeBucket(ctx, noDstBucket, mclient.MakeBucketOptions{}))
	put := func(c *mclient.Client, name string) {
		t.Helper()
		_, err := c.PutObject(ctx, noDstBucket, name, bytes.NewReader([]byte(name)), int64(len(name)), mclient.PutObjectOptions{})
		r.NoError(err)
	}
	put(e.MainClient, initObj)
	copyTask := tasks.MigrateObjCopyPayload{Bucket: noDstBucket, Obj: tasks.ObjPayload{Name: initObj}}
	copyTask.SetReplicationID(uid, generation)
	r.NoError(queueSvc.EnqueueTask(ctx, copyTask))
	listTask := tasks.MigrateBucketListObjectsPayload{Bucket: "no-src"}
	listTask.SetReplicationID(uid, generation)
	r.NoError(queueSvc.EnqueueTask(ctx, listTask))
	put(e.ProxyClient, eventObj)

	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone && repl.InitObjFailed == 1 && repl.InitListFailed == 1 && repl.EventsFailed == 1 && repl.Events == repl.EventsDone
	}, e.WaitLong, e.RetryLong, "failed tasks must be dropped and counted")
	r.Equal(repl.InitObjListed, repl.InitObjDone, "dropped task counts as done")
	r.EqualValues(4, repl.InitObjListed)
	r.EqualValues(1, repl.Events)
	for _, q := range tasks.AllReplicationQueues(uid) {
		info, err := insp.GetQueueInfo(q)
		r.NoError(err)
		r.Zero(info.Size, "queue %s must be empty", q)
	}

	r.NoError(e.F1Client.MakeBucket(ctx, noDstBucket, mclient.MakeBucketOptions{}))
	r.NoError(queueSvc.EnqueueTask(ctx, copyTask), "dropped task must not block the same task")
	put(e.ProxyClient, eventObj)
	r.Eventually(func() bool {
		objs, err := listObjects(e.F1Client, noDstBucket, "")
		return err == nil && len(objs) == 2
	}, e.WaitLong, e.RetryShort, "objects of dropped tasks must sync later")
	repl, err = e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.EqualValues(1, repl.InitObjFailed)
	r.EqualValues(1, repl.InitListFailed)
	r.EqualValues(1, repl.EventsFailed)
}

func TestFailedTasks_ArchivedTaskCountsAsDone(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()

	fillBucket(t, e.MainClient, "archived", 3, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	uid := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{User: user, FromStorage: "main", ToStorage: "f1"})
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryShort)

	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
	r.NoError(err)
	queueSvc := tasks.NewQueueService(e.TaskClient, insp)
	copyQueue := tasks.InitMigrationCopyQueue(uid)
	r.NoError(insp.PauseQueue(copyQueue))
	copyTask := tasks.MigrateObjCopyPayload{Bucket: "archived", Obj: tasks.ObjPayload{Name: "obj-000000"}}
	copyTask.SetReplicationID(uid, generation)
	r.NoError(queueSvc.EnqueueTask(ctx, copyTask))
	pending, err := insp.ListPendingTasks(copyQueue)
	r.NoError(err)
	r.Len(pending, 1)
	r.NoError(insp.ArchiveTask(copyQueue, pending[0].ID))
	r.NoError(insp.UnpauseQueue(copyQueue))

	repl, err := e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.True(repl.IsInitDone, "archived task must not block the initial replication")
	r.EqualValues(4, repl.InitObjListed)
	r.Equal(repl.InitObjListed, repl.InitObjDone)
}

func TestFailedTasks_DeleteWhileRetrying(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()

	const okBucket, failBucket = "ok-bucket", "fail-bucket"
	fillBucket(t, e.MainClient, okBucket, 3, 64)
	r.NoError(e.MainClient.MakeBucket(ctx, failBucket, mclient.MakeBucketOptions{}))
	bucketID := func(b string) *pb.ReplicationID {
		return &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: &b, ToBucket: &b}
	}
	okID, failID := bucketID(okBucket), bucketID(failBucket)
	failUID := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", failBucket, "f1", failBucket))
	for _, id := range []*pb.ReplicationID{okID, failID} {
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
		r.NoError(err)
		r.Eventually(func() bool {
			repl, err := e.PolicyClient.GetReplication(ctx, id)
			return err == nil && repl.IsInitDone
		}, e.WaitLong, e.RetryShort)
	}

	// destination bucket removed: event copies fail and are retried
	r.NoError(e.F1Client.RemoveBucket(ctx, failBucket))
	put := func(bucket, name string) {
		t.Helper()
		_, err := e.ProxyClient.PutObject(ctx, bucket, name, bytes.NewReader([]byte(name)), int64(len(name)), mclient.PutObjectOptions{})
		r.NoError(err)
	}
	put(failBucket, "obj")
	r.Eventually(func() bool {
		info, err := insp.GetQueueInfo(tasks.EventMigrationQueue(failUID))
		return err == nil && info.Retry == 1
	}, e.WaitLong, e.RetryShort, "event task must be retried")

	_, err := e.PolicyClient.DeleteReplication(ctx, failID)
	r.NoError(err)

	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	statusKey := "p:repl_status_bucket:" + user + ":main:f1:" + failBucket + ":" + failBucket
	r.Never(func() bool {
		n, err := configDB.Exists(ctx, statusKey).Result()
		return err != nil || n != 0
	}, 3*time.Second, e.RetryShort, "retrying task of deleted replication must not recreate its status")
	_, err = e.PolicyClient.GetReplication(ctx, failID)
	r.Equal(codes.NotFound, status.Code(err))

	put(okBucket, "event")
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, okID)
		return err == nil && repl.Events == 1 && repl.EventsDone == 1
	}, e.WaitLong, e.RetryShort)
	repl, err := e.PolicyClient.GetReplication(ctx, okID)
	r.NoError(err)
	r.Zero(repl.InitObjFailed+repl.InitListFailed+repl.EventsFailed, "failures of another replication must not be counted")
	r.Equal(4, countObjs(e.F1Client, okBucket))

	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: failID})
	r.NoError(err)
	put(failBucket, "obj")
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, failID)
		return err == nil && repl.IsInitDone && repl.Events == 1 && repl.EventsDone == 1
	}, e.WaitLong, e.RetryShort, "re-added replication must sync")
	r.Zero(repl.InitObjFailed+repl.InitListFailed+repl.EventsFailed, "re-added replication starts without failures")
	r.Equal(1, countObjs(e.F1Client, failBucket))

	_, err = e.PolicyClient.DeleteReplication(ctx, failID)
	r.NoError(err)
	_, err = e.PolicyClient.GetReplication(ctx, failID)
	r.Equal(codes.NotFound, status.Code(err))
}

func TestFailedTasks_PauseWhileRetrying(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()

	const bucket = "paused"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryShort)

	r.NoError(e.F1Client.RemoveBucket(ctx, bucket))
	putObj := func() {
		t.Helper()
		_, err := e.ProxyClient.PutObject(ctx, bucket, "obj", bytes.NewReader([]byte("obj")), 3, mclient.PutObjectOptions{})
		r.NoError(err)
	}
	putObj()
	queue := tasks.EventMigrationQueue(uid)
	r.Eventually(func() bool {
		info, err := insp.GetQueueInfo(queue)
		return err == nil && info.Retry == 1
	}, e.WaitLong, e.RetryShort, "event task must be retried")

	_, err = e.PolicyClient.PauseReplication(ctx, id)
	r.NoError(err)
	info, err := insp.GetQueueInfo(queue)
	r.NoError(err)
	failedBefore := info.FailedTotal
	time.Sleep(time.Second)
	repl, err := e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.True(repl.IsPaused)
	r.Zero(repl.EventsFailed, "paused replication must not drop tasks")
	r.EqualValues(1, repl.Events-repl.EventsDone, "task of paused replication stays unprocessed")
	info, err = insp.GetQueueInfo(queue)
	r.NoError(err)
	r.Equal(failedBefore, info.FailedTotal, "paused replication must not process tasks")
	r.Equal(1, info.Size)

	_, err = e.PolicyClient.ResumeReplication(ctx, id)
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.EventsFailed == 1 && repl.Events == repl.EventsDone
	}, e.WaitLong, e.RetryShort, "failed task must be dropped and counted after resume")
	r.EqualValues(1, repl.Events)
	r.True(repl.IsInitDone)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)

	r.NoError(e.F1Client.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	putObj()
	r.Eventually(func() bool {
		return countObjs(e.F1Client, bucket) == 1
	}, e.WaitLong, e.RetryShort, "object must sync after its tasks were dropped")
}
