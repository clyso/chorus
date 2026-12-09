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
	"testing"
	"time"

	mclient "github.com/minio/minio-go/v7"
	mcredentials "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

// Test_e2e_replication_object_metadata checks that replication keeps the
// standard content headers and the object tags, for objects copied by the
// initial migration and by event replication.
func Test_e2e_replication_object_metadata(t *testing.T) {
	r := require.New(t)
	e := app.SetupChorus(t, workerConf, proxyConf)
	ctx := t.Context()

	proxyClient, err := mclient.New(e.ProxyAddr, &mclient.Options{
		Creds:  mcredentials.NewStaticV4(storageCreds.AccessKeyID, storageCreds.SecretAccessKey, ""),
		Secure: false,
	})
	r.NoError(err)

	opts := mclient.PutObjectOptions{
		ContentType:        "text/plain",
		CacheControl:       "max-age=3600",
		ContentEncoding:    "gzip",
		ContentDisposition: `attachment; filename="h.txt"`,
		ContentLanguage:    "en-US",
		Expires:            time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
		// the proxy rejects streaming signatures, which minio-go uses over http
		DisableContentSha256: true,
		UserTags:             map[string]string{"k1": "v1", "k2": "v2"},
	}
	content := []byte("standard headers")
	put := func(c *mclient.Client, bucket, obj string) {
		_, err := c.PutObject(ctx, bucket, obj, bytes.NewReader(content), int64(len(content)), opts)
		r.NoError(err)
	}

	bucket := bucketName("obj-metadata")
	r.NoError(minioClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	migratedObj := "migrated.txt"
	put(minioClient, bucket, migratedObj)

	replID := &pb.ReplicationID{
		User:        user,
		FromStorage: minioKey,
		ToStorage:   followerKey,
		FromBucket:  &bucket,
		ToBucket:    &bucket,
	}
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: replID})
	r.NoError(err)

	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, replID)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryLong, "initial migration did not finish")

	eventObj := "event.txt"
	put(proxyClient, bucket, eventObj)

	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, replID)
		return err == nil && repl.Events != 0 && repl.EventsDone == repl.Events
	}, e.WaitLong, e.RetryLong, "replication did not drain the event queue")

	for _, obj := range []string{migratedObj, eventObj} {
		src, err := minioClient.StatObject(ctx, bucket, obj, mclient.StatObjectOptions{})
		r.NoError(err)
		dst, err := followerClient.StatObject(ctx, bucket, obj, mclient.StatObjectOptions{})
		r.NoError(err, obj)
		r.Equal(opts.ContentType, dst.ContentType, obj)
		for _, h := range []string{"Cache-Control", "Content-Encoding", "Content-Disposition", "Content-Language"} {
			r.NotEmpty(src.Metadata.Get(h), "%s: source %s", obj, h)
			r.Equal(src.Metadata.Get(h), dst.Metadata.Get(h), "%s: %s", obj, h)
		}
		r.True(opts.Expires.Equal(src.Expires), "%s: source Expires %v", obj, src.Expires)
		r.True(src.Expires.Equal(dst.Expires), "%s: Expires src %v dst %v", obj, src.Expires, dst.Expires)

		tags, err := followerClient.GetObjectTagging(ctx, bucket, obj, mclient.GetObjectTaggingOptions{})
		r.NoError(err, obj)
		r.Equal(opts.UserTags, tags.ToMap(), obj)
	}
}
