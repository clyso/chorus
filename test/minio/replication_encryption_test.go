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
	"crypto/sha256"
	"strings"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/stretchr/testify/require"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

// A Proxy tag change reaches a scanned object after tagging is enabled.
// MinIO exposes multipart ETags on both copies and a version ID on the
// restored object, so a failed replacement cannot pass by rewriting it.

const (
	replicationKey      = "example-only-key-32-bytes-long!!"
	replicationPhoto    = "trips/summer.jpg"
	replicationPartSize = 16 << 20
	replicationMaster   = "example-worker-master"
	replicationRetries  = 1
	multipartEvents     = 3
	taggedPutEvents     = 2
)

func TestEncryptedReplicationMetadata(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	wc, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	wc.Storage.DynamicCredentials.MasterPassword = replicationMaster
	wc.Worker.CustomMaxRetry = new(replicationRetries)
	writer := app.SetupChorus(t, wc, proxyConf)
	client, err := newS3Client(writer.ProxyAddr, storageCreds)
	r.NoError(err)

	bucket := bucketName("encrypted")
	r.NoError(minioClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	opts := mclient.PutObjectOptions{
		PartSize:             replicationPartSize,
		DisableContentSha256: true,
		ContentType:          "image/jpeg",
		CacheControl:         "private",
		UserMetadata:         map[string]string{"album": "summer"},
		UserTags:             map[string]string{"retention": "initial"},
	}
	initial := []byte("original image")
	_, err = minioClient.PutObject(ctx, bucket, replicationPhoto, bytes.NewReader(initial), int64(len(initial)), opts)
	r.NoError(err)

	id := &pb.ReplicationID{
		User:        user,
		FromStorage: minioKey,
		FromBucket:  &bucket,
		ToStorage:   followerKey,
		ToBucket:    &bucket,
	}
	_, err = writer.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
		Id: id,
		Opts: &pb.ReplicationOpts{
			Tagging:        new(false),
			Acl:            new(false),
			EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum(),
			KeyMaterial:    new(replicationKey),
			Cipher:         new("xchacha20-poly1305"),
			ObfuscateNames: new(true),
		},
	})
	r.NoError(err)
	state := waitEncryptedReplication(t, writer, id, 0)
	r.Zero(state.InitObjFailed)
	var scanned []mclient.ObjectInfo
	for obj := range followerClient.ListObjectsIter(ctx, bucket, mclient.ListObjectsOptions{Recursive: true}) {
		r.NoError(obj.Err)
		scanned = append(scanned, obj)
	}
	r.Len(scanned, 1)
	stored := scanned[0].Key
	r.NotEqual(replicationPhoto, stored)
	r.Empty(replicaTags(t, followerClient, bucket, stored))

	t.Log("Enable tagging on the scanned object without another body copy")
	r.NotNil(state.Opts)
	state.Opts.Tagging = new(true)
	_, err = writer.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{
		Id:   id,
		Opts: state.Opts,
	})
	r.NoError(err)
	updated, err := tags.NewTags(map[string]string{"retention": "updated"}, true)
	r.NoError(err)
	r.NoError(client.PutObjectTagging(ctx, bucket, replicationPhoto, updated, mclient.PutObjectTaggingOptions{}))
	state = waitEncryptedReplication(t, writer, id, 1)
	r.Zero(state.EventsFailed)
	r.Equal(updated.ToMap(), replicaTags(t, followerClient, bucket, stored))
	tagged, err := followerClient.StatObject(ctx, bucket, stored, mclient.StatObjectOptions{})
	r.NoError(err)
	r.Equal(scanned[0].ETag, tagged.ETag, "a tagging event must leave the encrypted body alone")

	t.Log("Overwrite through the Proxy and check the multipart archive")
	data := uploadBytes(t, replicationPartSize+minimumPartSize)
	opts.UserTags = map[string]string{"retention": "keep"}
	put, err := client.PutObject(ctx, bucket, replicationPhoto, bytes.NewReader(data), int64(len(data)), opts)
	r.NoError(err)
	r.True(strings.HasSuffix(put.ETag, "-2"), put.ETag)
	// Completing a multipart upload sends the body, ACL and tagging events.
	state = waitEncryptedReplication(t, writer, id, state.Events+multipartEvents)
	r.Zero(state.EventsFailed)
	storedInfo, err := followerClient.StatObject(ctx, bucket, stored, mclient.StatObjectOptions{})
	r.NoError(err)
	r.True(strings.HasSuffix(storedInfo.ETag, "-2"), storedInfo.ETag)
	r.Equal("application/octet-stream", storedInfo.ContentType)
	r.Empty(storedInfo.UserMetadata)
	r.Empty(storedInfo.Metadata.Get("Cache-Control"))
	r.Equal(opts.UserTags, replicaTags(t, followerClient, bucket, stored))
	record := readObject(t, followerClient, bucket, stored)
	r.True(bytes.HasPrefix(record, []byte("CHRB\x01\x87")))
	r.False(bytes.Contains(record, data[:minimumPartSize]))
	writer.StopServices()

	t.Log("Recover using a new Worker with the encrypted bucket on its main storage")
	recovered := bucketName("recovered")
	r.NoError(minioClient.MakeBucket(ctx, recovered, mclient.MakeBucketOptions{}))
	r.NoError(minioClient.EnableVersioning(ctx, recovered))
	wc.Storage.Main = followerKey
	pc, err := app.DeepCopyStruct(proxyConf)
	r.NoError(err)
	pc.Storage.Main = followerKey
	pc.Auth.UseStorage = followerKey
	reader := app.SetupChorus(t, wc, pc)
	id = &pb.ReplicationID{
		User:        user,
		FromStorage: followerKey,
		FromBucket:  &bucket,
		ToStorage:   minioKey,
		ToBucket:    &recovered,
	}
	_, err = reader.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
		Id: id,
		Opts: &pb.ReplicationOpts{
			Acl:            new(false),
			Tagging:        new(true),
			EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT.Enum(),
			KeyMaterial:    new(replicationKey),
		},
	})
	r.NoError(err)
	state = waitEncryptedReplication(t, reader, id, 0)
	r.Zero(state.InitObjFailed)
	r.EqualValues(1, state.InitObjDone)
	restored, err := minioClient.StatObject(ctx, recovered, replicationPhoto, mclient.StatObjectOptions{})
	r.NoError(err)
	r.NotEmpty(restored.VersionID)
	r.NotEqual("null", restored.VersionID)
	r.True(strings.HasSuffix(restored.ETag, "-2"), restored.ETag)
	r.Equal(opts.ContentType, restored.ContentType)
	r.Equal(opts.CacheControl, restored.Metadata.Get("Cache-Control"))
	r.Equal("summer", restored.UserMetadata["Album"])
	r.Equal(sha256.Sum256(data), sha256.Sum256(readObject(t, minioClient, recovered, replicationPhoto)))
	r.Equal(opts.UserTags, replicaTags(t, minioClient, recovered, replicationPhoto))

	t.Log("A damaged final segment must leave the restored version and its tags intact")
	client, err = newS3Client(reader.ProxyAddr, storages[followerKey].Credentials[user])
	r.NoError(err)
	record[len(record)-1] ^= 1
	replacementTags := map[string]string{"retention": "expire"}
	_, err = client.PutObject(ctx, bucket, stored, bytes.NewReader(record), int64(len(record)), mclient.PutObjectOptions{
		DisableContentSha256: true,
		DisableMultipart:     true,
		UserTags:             replacementTags,
	})
	r.NoError(err)
	r.Equal(replacementTags, replicaTags(t, followerClient, bucket, stored))
	state = waitEncryptedReplication(t, reader, id, taggedPutEvents)
	r.EqualValues(1, state.EventsFailed, "only the body event fails")
	current, err := minioClient.StatObject(ctx, recovered, replicationPhoto, mclient.StatObjectOptions{})
	r.NoError(err)
	r.Equal(restored.VersionID, current.VersionID)
	r.Equal(opts.UserTags, replicaTags(t, minioClient, recovered, replicationPhoto))
	for upload := range minioClient.ListIncompleteUploads(ctx, recovered, "", true) {
		r.NoError(upload.Err)
		r.Fail("unfinished recovery", "upload %s for %s", upload.UploadID, upload.Key)
	}
}

func waitEncryptedReplication(t *testing.T, e app.Chorus, id *pb.ReplicationID, events int64) *pb.Replication {
	t.Helper()
	r := require.New(t)
	r.Eventually(func() bool {
		state, err := e.PolicyClient.GetReplication(t.Context(), id)
		return err == nil && state.IsInitDone && state.Events >= events && state.EventsDone == state.Events
	}, e.WaitLong, e.RetryShort, "waiting for %s and %d events", id.GetToBucket(), events)
	// GetReplication reads failure counters before queue progress. Read them
	// again after the last task has left the queue.
	state, err := e.PolicyClient.GetReplication(t.Context(), id)
	r.NoError(err)
	r.Zero(state.InitListFailed)
	return state
}

func replicaTags(t *testing.T, client *mclient.Client, bucket, key string) map[string]string {
	t.Helper()
	got, err := client.GetObjectTagging(t.Context(), bucket, key, mclient.GetObjectTaggingOptions{})
	require.NoError(t, err, "tags on %s/%s", bucket, key)
	return got.ToMap()
}
