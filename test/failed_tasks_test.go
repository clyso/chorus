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

package test

import (
	"bytes"
	"testing"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func TestFailedTasks_WorkerRestartMidRetry(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	storages := noProxyStorages(t)
	conf := workerConfFor(t, storages, "")
	e := app.SetupChorus(t, conf, nil)
	src, dst := storageClient(t, storages["a"], noProxyUser), storageClient(t, storages["b"], noProxyUser)

	bucket := "bucket"
	r.NoError(src.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	_, err := src.PutObject(ctx, bucket, "obj", bytes.NewReader([]byte("obj")), 3, mclient.PutObjectOptions{})
	r.NoError(err)
	id := &pb.ReplicationID{User: noProxyUser, FromStorage: "a", ToStorage: "b", FromBucket: &bucket, ToBucket: &bucket}
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(noProxyUser, "a", bucket, "b", bucket))
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone && repl.InitObjDone == 1
	}, e.WaitLong, e.RetryShort)
	r.NoError(dst.RemoveObject(ctx, bucket, "obj", mclient.RemoveObjectOptions{}))
	r.NoError(dst.RemoveBucket(ctx, bucket))

	configDB := redis.NewClient(&redis.Options{Addr: e.RedisAddr, DB: conf.Redis.ConfigDB})
	t.Cleanup(func() { _ = configDB.Close() })
	generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
	r.NoError(err)
	opt := asynq.RedisClientOpt{Addr: e.RedisAddr, DB: conf.Redis.QueueDB}
	client := asynq.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	insp := asynq.NewInspector(opt)
	t.Cleanup(func() { _ = insp.Close() })
	copyTask := tasks.MigrateObjCopyPayload{Bucket: bucket, Obj: tasks.ObjPayload{Name: "obj"}}
	copyTask.SetReplicationID(uid, generation)
	r.NoError(tasks.NewQueueService(client, insp).EnqueueTask(ctx, copyTask))
	queue := tasks.InitMigrationCopyQueue(uid)
	r.Eventually(func() bool {
		info, err := insp.GetQueueInfo(queue)
		return err == nil && info.FailedTotal >= 3
	}, e.WaitLong, e.RetryShort)

	e.StopServices()
	info, err := insp.GetQueueInfo(queue)
	r.NoError(err)
	r.Equal(1, info.Size, "retrying task must survive the worker stop")

	conf.Redis.Addresses = []string{e.RedisAddr}
	e2 := app.SetupChorusWithRedis(t, e.RedisAddr, conf, nil)
	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e2.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone && repl.InitObjFailed == 1
	}, e2.WaitLong, e2.RetryShort)
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.EqualValues(2, repl.InitObjListed)
	info, err = insp.GetQueueInfo(queue)
	r.NoError(err)
	r.Equal(25, info.FailedTotal, "retry count must survive the restart")
	r.Zero(info.Size)
}
