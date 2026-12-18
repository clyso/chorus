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
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
)

// Test_e2e_migration_rejected_object checks that an object the destination
// rejects for good is not retried: its task is dropped and counted after the first attempt,
// while the rest of the bucket is migrated.
func Test_e2e_migration_rejected_object(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	// RGW accepts more user metadata than MinIO, which answers MetadataTooLarge
	const cephKey = "ceph"
	cephEnv, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		cephKey: env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	r.NoError(err)
	t.Cleanup(func() { _ = cephEnv.Terminate(context.Background()) })
	cephAccess, err := cephEnv.GetCephAccessConfig(cephKey)
	r.NoError(err)
	cephEndpoint := fmt.Sprintf("%s:%d", cephAccess.Host.Local, cephAccess.Port.Forwarded)
	cephCreds := s3.CredentialsV4{AccessKeyID: cephAccess.SystemUser, SecretAccessKey: cephAccess.SystemPassword}
	cephClient, err := newS3Client(cephEndpoint, cephCreds)
	r.NoError(err)

	testStorages := map[string]s3.Storage{
		cephKey: {
			StorageAddress: s3.StorageAddress{Address: "http://" + cephEndpoint, Provider: s3.ProviderCeph},
			Credentials:    map[string]s3.CredentialsV4{user: cephCreds},
		},
		followerKey: storages[followerKey],
	}
	wConf, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	wConf.Storage = app.WorkerS3Config(cephKey, testStorages)
	e := app.SetupChorus(t, wConf, nil)

	bucket := bucketName("rejected")
	r.NoError(cephClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	put := func(obj string, meta map[string]string) {
		_, err := cephClient.PutObject(ctx, bucket, obj, bytes.NewReader([]byte("x")), 1, mclient.PutObjectOptions{UserMetadata: meta, DisableContentSha256: true})
		r.NoError(err)
	}
	okObj, rejectedObj := "ok.txt", "big-meta.txt"
	put(okObj, nil)
	put(rejectedObj, map[string]string{"big": strings.Repeat("a", 3*1024)})

	replID := &pb.ReplicationID{User: user, FromStorage: cephKey, ToStorage: followerKey, FromBucket: &bucket, ToBucket: &bucket}
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: replID})
	r.NoError(err)

	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, replID)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryLong, "initial replication did not finish")
	r.EqualValues(1, repl.InitObjFailed, "rejected object must be counted as failed")
	r.Equal(repl.InitObjListed, repl.InitObjDone)

	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: wConf.Redis.QueueDB})
	t.Cleanup(func() { _ = inspector.Close() })
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, cephKey, bucket, followerKey, bucket))
	info, err := inspector.GetQueueInfo(tasks.InitMigrationCopyQueue(uid))
	r.NoError(err)
	r.Zero(info.FailedTotal, "rejected object task was retried")
	r.Zero(info.Archived)

	r.Eventually(func() bool {
		_, err := followerClient.StatObject(ctx, bucket, okObj, mclient.StatObjectOptions{})
		return err == nil
	}, e.WaitLong, e.RetryLong, "accepted object was not migrated")
	_, err = followerClient.StatObject(ctx, bucket, rejectedObj, mclient.StatObjectOptions{})
	r.Error(err)
}
