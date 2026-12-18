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

package swift

import (
	"context"
	"strings"
	"testing"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/containers"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/objects"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

func Test_FailedTasks_DroppedAndCounted(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	swiftClient, err := clients.AsSwift(ctx, swiftTestKey, testAcc)
	r.NoError(err)
	cephClient, err := clients.AsSwift(ctx, cephTestKey, testAcc)
	r.NoError(err)

	workerConf, err := worker.GetConfig()
	r.NoError(err)
	workerConf.Log.Level = "warn"
	workerConf.Storage = swiftConf
	e := app.SetupChorus(t, workerConf, nil)

	replID := &pb.ReplicationID{User: testAcc, FromStorage: swiftTestKey, ToStorage: cephTestKey}
	uid := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{User: testAcc, FromStorage: swiftTestKey, ToStorage: cephTestKey})
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: replID})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, replID)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryLong)

	// container created on the source only: copies to it fail until it is created on the destination
	const container, obj = "failed-tasks-no-dst", "obj.txt"
	t.Cleanup(func() {
		for _, c := range []*gophercloud.ServiceClient{swiftClient, cephClient} {
			_ = objects.Delete(context.Background(), c, container, obj, objects.DeleteOpts{})
			_ = containers.Delete(context.Background(), c, container)
		}
	})
	r.NoError(containers.Create(ctx, swiftClient, container, containers.CreateOpts{}).Err)
	r.NoError(objects.Create(ctx, swiftClient, container, obj, objects.CreateOpts{Content: strings.NewReader(obj)}).Err)

	configDB := redis.NewClient(&redis.Options{Addr: e.RedisAddr, DB: workerConf.Redis.ConfigDB})
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
	r.NoError(err)
	taskClient := asynq.NewClient(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: workerConf.Redis.QueueDB})
	t.Cleanup(func() { r.NoError(taskClient.Close()) })
	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: workerConf.Redis.QueueDB})
	t.Cleanup(func() { r.NoError(inspector.Close()) })
	queueSvc := tasks.NewQueueService(taskClient, inspector)
	copyTask := tasks.SwiftObjectMigrationPayload{Bucket: container, ObjName: obj}
	copyTask.SetReplicationID(uid, generation)
	r.NoError(queueSvc.EnqueueTask(ctx, copyTask))

	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, replID)
		return err == nil && repl.IsInitDone && repl.InitObjFailed == 1
	}, e.WaitLong, e.RetryLong, "failed task must be dropped and counted")
	r.Equal(repl.InitObjListed, repl.InitObjDone, "dropped task counts as done")
	info, err := inspector.GetQueueInfo(tasks.InitMigrationCopyQueue(uid))
	r.NoError(err)
	r.Zero(info.Size)

	r.NoError(containers.Create(ctx, cephClient, container, containers.CreateOpts{}).Err)
	r.NoError(queueSvc.EnqueueTask(ctx, copyTask), "dropped task must not block the same task")
	r.Eventually(func() bool {
		return objects.Get(ctx, cephClient, container, obj, objects.GetOpts{}).Err == nil
	}, e.WaitLong, e.RetryLong, "object of dropped task must sync later")
}
