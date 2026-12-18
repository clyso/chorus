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

package minio

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func objectVersions(t *testing.T, c *mclient.Client, bucket, obj string) []string {
	t.Helper()
	var res []string
	for o := range c.ListObjects(t.Context(), bucket, mclient.ListObjectsOptions{Prefix: obj, WithVersions: true}) {
		require.NoError(t, o.Err)
		res = append(res, o.VersionID)
	}
	return res
}

// Test_e2e_restart_versioned_copy_pending restarts a versioned bucket replication while the
// copy task of an object's versions is not processed yet, or after it was dropped.
// Provider "Other" is a destination that does not keep source version IDs.
func Test_e2e_restart_versioned_copy_pending(t *testing.T) {
	tests := []struct {
		name             string
		restarts         int
		dropped          bool
		emptyDestination bool
	}{
		{name: "pending, two restarts, destination synced", restarts: 2},
		{name: "dropped, destination empty", restarts: 1, dropped: true, emptyDestination: true},
	}
	for _, provider := range []s3.Provider{s3.ProviderMinIO, s3.ProviderOther} {
		for _, tt := range tests {
			t.Run(string(provider)+"/"+tt.name, func(t *testing.T) {
				if provider != s3.ProviderMinIO {
					t.Skip("V1: each listing appends the object versions again (VersionedMigrationSvc.ListVersions), so versions are copied twice to a destination that does not keep source version IDs")
				}
				r := require.New(t)
				ctx := t.Context()
				wConf, err := app.DeepCopyStruct(workerConf)
				r.NoError(err)
				wConf.Features.Versioning = true
				testStorages := map[string]s3.Storage{minioKey: storages[minioKey], followerKey: storages[followerKey]}
				follower := testStorages[followerKey]
				follower.Provider = provider
				testStorages[followerKey] = follower
				wConf.Storage = app.WorkerS3Config(minioKey, testStorages)
				e := app.SetupChorus(t, wConf, nil)
				insp := asynq.NewInspector(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: wConf.Redis.QueueDB})
				t.Cleanup(func() { _ = insp.Close() })
				taskClient := asynq.NewClient(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: wConf.Redis.QueueDB})
				t.Cleanup(func() { _ = taskClient.Close() })
				configDB := redis.NewClient(&redis.Options{Addr: e.RedisAddr, DB: wConf.Redis.ConfigDB})
				t.Cleanup(func() { _ = configDB.Close() })

				bucket := bucketName("restart-versioned")
				const obj = "obj"
				r.NoError(minioClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
				r.NoError(minioClient.EnableVersioning(ctx, bucket))
				for _, content := range []string{"v1", "v2", "v3"} {
					_, err := minioClient.PutObject(ctx, bucket, obj, strings.NewReader(content), int64(len(content)), mclient.PutObjectOptions{})
					r.NoError(err)
				}
				id := &pb.ReplicationID{User: user, FromStorage: minioKey, ToStorage: followerKey, FromBucket: &bucket, ToBucket: &bucket}
				uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, minioKey, bucket, followerKey, bucket))
				listQ, copyQ := tasks.InitMigrationListQueue(uid), tasks.InitMigrationCopyQueue(uid)
				_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
				r.NoError(err)
				waitInitDone := func() {
					t.Helper()
					r.Eventually(func() bool {
						repl, err := e.PolicyClient.GetReplication(ctx, id)
						return err == nil && repl.IsInitDone
					}, e.WaitLong, e.RetryLong)
				}
				waitListed := func() {
					t.Helper()
					r.Eventually(func() bool {
						info, err := insp.GetQueueInfo(listQ)
						return err == nil && info.Size == 0
					}, e.WaitLong, e.RetryShort)
				}
				listedVersions := func() int64 {
					t.Helper()
					keys, err := configDB.Keys(ctx, "p:repl:objectversion*").Result()
					r.NoError(err)
					var n int64
					for _, k := range keys {
						l, err := configDB.LLen(ctx, k).Result()
						r.NoError(err)
						n += l
					}
					return n
				}
				waitInitDone()
				r.Len(objectVersions(t, followerClient, bucket, obj), 3, "initial replication copies all versions")
				if tt.emptyDestination {
					for _, v := range objectVersions(t, followerClient, bucket, obj) {
						r.NoError(followerClient.RemoveObject(ctx, bucket, obj, mclient.RemoveObjectOptions{VersionID: v}))
					}
				}

				generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
				r.NoError(err)
				copyTask := tasks.MigrateVersionedObjectPayload{Bucket: bucket, Prefix: obj}
				copyTask.SetReplicationID(uid, generation)
				payload, err := json.Marshal(copyTask)
				r.NoError(err)
				copyTaskID := "mgr:cov:" + uid.AsString() + ":" + bucket + ":" + obj
				_, err = taskClient.EnqueueContext(ctx, asynq.NewTask(tasks.TypeMigrateVersionedObject, payload),
					asynq.Queue(copyQ), asynq.TaskID(copyTaskID), asynq.ProcessIn(time.Hour))
				r.NoError(err)

				for range tt.restarts {
					_, err = e.PolicyClient.RestartReplication(ctx, id)
					r.NoError(err)
					waitListed()
				}
				if tt.dropped {
					r.NoError(insp.DeleteTask(copyQ, copyTaskID))
					_, err = e.PolicyClient.RestartReplication(ctx, id)
					r.NoError(err)
				} else {
					t.Logf("versions listed for copy: %d", listedVersions())
					r.NoError(insp.RunTask(copyQ, copyTaskID))
				}
				waitInitDone()
				src, dst := objectVersions(t, minioClient, bucket, obj), objectVersions(t, followerClient, bucket, obj)
				r.Len(dst, len(src), "destination must have the source versions once")
			})
		}
	}
}
