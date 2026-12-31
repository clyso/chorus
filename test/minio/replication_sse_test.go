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
	"strings"
	"testing"
	"time"

	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/sse"
	"github.com/stretchr/testify/require"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func TestReplicationSSE(t *testing.T) {
	e := app.SetupChorus(t, workerConf, nil)
	content := map[string][]byte{
		"small":     uploadBytes(t, smallUpload),
		"multipart": uploadBytes(t, minimumPartSize+smallUpload),
	}
	// replicate copies a bucket and returns the headers and modification times of its copies.
	replicate := func(t *testing.T, sourceSSE *sse.Configuration, mode pb.SSEMode) (*pb.ReplicationID, map[string]mclient.ObjectInfo) {
		t.Helper()
		r := require.New(t)
		ctx := t.Context()
		bucket := bucketName("sse")
		r.NoError(minioClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
		if sourceSSE != nil {
			r.NoError(minioClient.SetBucketEncryption(ctx, bucket, sourceSSE))
		}
		for name, data := range content {
			_, err := minioClient.PutObject(ctx, bucket, name, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{PartSize: minimumPartSize})
			r.NoError(err)
		}
		id := &pb.ReplicationID{User: user, FromStorage: minioKey, ToStorage: followerKey, FromBucket: &bucket, ToBucket: &bucket}
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Sse: mode.Enum()}})
		r.NoError(err)
		r.Zero(waitEncryptedReplication(t, e, id, 0).InitObjFailed)
		copies := map[string]mclient.ObjectInfo{}
		for name := range content {
			copies[name], err = followerClient.StatObject(ctx, bucket, name, mclient.StatObjectOptions{})
			r.NoError(err)
			requireSameObject(t, minioClient, followerClient, bucket, name)
		}
		r.True(strings.HasSuffix(copies["multipart"].ETag, "-2"), "copy must be multipart: %s", copies["multipart"].ETag)
		return id, copies
	}

	t.Run("copy uses the KMS key of the source", func(t *testing.T) {
		r := require.New(t)
		_, copies := replicate(t, sse.NewConfigurationSSEKMS(kmsKey), pb.SSEMode_SSE_MODE_COPY)
		for name, info := range copies {
			r.Equal("aws:kms", info.Metadata.Get("X-Amz-Server-Side-Encryption"), name)
			r.Equal("arn:aws:kms:"+kmsKey, info.Metadata.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"), name)
		}
	})

	t.Run("always encrypts and a restart copies nothing", func(t *testing.T) {
		r := require.New(t)
		id, copies := replicate(t, nil, pb.SSEMode_SSE_MODE_ALWAYS)
		for name, info := range copies {
			r.Equal("AES256", info.Metadata.Get("X-Amz-Server-Side-Encryption"), name)
		}
		// unlike HEAD, the listing has milliseconds
		modified := func() map[string]time.Time {
			res := map[string]time.Time{}
			for info := range followerClient.ListObjectsIter(t.Context(), id.GetToBucket(), mclient.ListObjectsOptions{}) {
				r.NoError(info.Err)
				res[info.Key] = info.LastModified
			}
			return res
		}
		before := modified()
		r.Len(before, len(content))
		_, err := e.PolicyClient.RestartReplication(t.Context(), id)
		r.NoError(err)
		state := waitEncryptedReplication(t, e, id, 0)
		r.GreaterOrEqual(state.InitObjDone, int64(2*len(content)), "the counter keeps the first run, and the restart checks every object again")
		r.Equal(before, modified())
	})
}
