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

func swiftObjContent(t *testing.T, c *gophercloud.ServiceClient, container, obj string) string {
	t.Helper()
	res := objects.Download(t.Context(), c, container, obj, objects.DownloadOpts{})
	if res.Err != nil {
		return ""
	}
	data, err := res.ExtractContent()
	require.NoError(t, err)
	return string(data)
}

func Test_RestartReplication(t *testing.T) {
	ctx := t.Context()
	swiftClient, err := clients.AsSwift(ctx, swiftTestKey, testAcc)
	require.NoError(t, err)
	cephClient, err := clients.AsSwift(ctx, cephTestKey, testAcc)
	require.NoError(t, err)

	const container, obj = "restart-cont", "obj.txt"
	const laterContainer = "restart-later-cont"
	t.Cleanup(func() {
		for _, c := range []*gophercloud.ServiceClient{swiftClient, cephClient} {
			for _, cont := range []string{container, laterContainer} {
				_ = objects.Delete(context.Background(), c, cont, obj, objects.DeleteOpts{})
				_ = containers.Delete(context.Background(), c, cont)
			}
		}
	})
	put := func(c *gophercloud.ServiceClient, cont, content string) {
		t.Helper()
		require.NoError(t, objects.Create(ctx, c, cont, obj, objects.CreateOpts{Content: strings.NewReader(content)}).Err)
	}

	tests := []struct {
		id   *pb.ReplicationID
		name string
	}{
		{name: "account", id: &pb.ReplicationID{User: testAcc, FromStorage: swiftTestKey, ToStorage: cephTestKey}},
		{name: "container", id: &pb.ReplicationID{User: testAcc, FromStorage: swiftTestKey, ToStorage: cephTestKey, FromBucket: new(container), ToBucket: new(container)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			r.NoError(containers.Create(ctx, swiftClient, container, containers.CreateOpts{}).Err)
			put(swiftClient, container, "initial")

			workerConf, err := worker.GetConfig()
			r.NoError(err)
			workerConf.Log.Level = "warn"
			workerConf.Storage = swiftConf
			e := app.SetupChorus(t, workerConf, nil)
			_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: tt.id})
			r.NoError(err)
			r.Eventually(func() bool {
				repl, err := e.PolicyClient.GetReplication(ctx, tt.id)
				return err == nil && repl.IsInitDone
			}, e.WaitLong, e.RetryLong)
			r.Equal("initial", swiftObjContent(t, cephClient, container, obj))

			put(swiftClient, container, "changed on source")
			if tt.id.FromBucket == nil {
				// container created on the source only: its copy fails until restart creates it on the destination
				r.NoError(containers.Create(ctx, swiftClient, laterContainer, containers.CreateOpts{}).Err)
				put(swiftClient, laterContainer, "later")
				uid := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy(testAcc, swiftTestKey, cephTestKey))
				configDB := redis.NewClient(&redis.Options{Addr: e.RedisAddr, DB: workerConf.Redis.ConfigDB})
				t.Cleanup(func() { r.NoError(configDB.Close()) })
				generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
				r.NoError(err)
				taskClient := asynq.NewClient(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: workerConf.Redis.QueueDB})
				t.Cleanup(func() { r.NoError(taskClient.Close()) })
				inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: workerConf.Redis.QueueDB})
				t.Cleanup(func() { r.NoError(inspector.Close()) })
				copyTask := tasks.SwiftObjectMigrationPayload{Bucket: laterContainer, ObjName: obj}
				copyTask.SetReplicationID(uid, generation)
				r.NoError(tasks.NewQueueService(taskClient, inspector).EnqueueTask(ctx, copyTask))
				r.Eventually(func() bool {
					repl, err := e.PolicyClient.GetReplication(ctx, tt.id)
					return err == nil && repl.IsInitDone && repl.InitObjFailed == 1
				}, e.WaitLong, e.RetryLong, "failed task must be counted")
			}

			_, err = e.PolicyClient.RestartReplication(ctx, tt.id)
			r.NoError(err)
			repl, err := e.PolicyClient.GetReplication(ctx, tt.id)
			r.NoError(err)
			r.NotNil(repl.RestartedAt)
			r.Zero(repl.InitObjFailed, "restart resets failed init counters")

			r.Eventually(func() bool {
				return swiftObjContent(t, cephClient, container, obj) == "changed on source"
			}, e.WaitLong, e.RetryLong, "object changed on the source must be copied")
			if tt.id.FromBucket == nil {
				r.Eventually(func() bool {
					return swiftObjContent(t, cephClient, laterContainer, obj) == "later"
				}, e.WaitLong, e.RetryLong, "container created on the source must be replicated")
			}
			r.Eventually(func() bool {
				repl, err = e.PolicyClient.GetReplication(ctx, tt.id)
				return err == nil && repl.IsInitDone
			}, e.WaitLong, e.RetryLong)
			r.Equal(repl.InitObjListed, repl.InitObjDone)
			r.Zero(repl.InitObjFailed + repl.InitListFailed)
		})
	}
}
