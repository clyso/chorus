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

package test

import (
	"bytes"
	"encoding/base64"
	"io"
	"maps"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const (
	replOptsUser       = "test"
	replRawKey         = "example-only-key-32-bytes-long!!"
	replWriterMaster   = "worker-master-for-test"
	replPhotos         = "repl-photos"
	replPrivate        = "repl-private"
	replSeed           = "example-only-passphrase-for-repl"
	replWrongKey       = "example-only-key-32-bytes-long22"
	replScannedPhoto   = "trips/winter.jpg"
	replUnknownPhoto   = "trips/future.jpg"
	replUpdatedPhoto   = "trips/summer:lake.jpg"
	replNewPhoto       = "ch1.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA"
	replPhotoType      = "image/jpeg"
	replReaderMaster   = "another-worker-master"
	replRetries        = 1
	replMultipartBytes = 16*mib + 1

	// Independently produced chorus-v1 records for the two encrypted buckets.
	replV1Photo       = "trips/spring.jpg"
	replV1Record      = "Q0hSQgECAEFsb2NhbC12MS41TjhjWWxITFIwTzJaWm1tY3NuelI4WVJMK1RES0c2eko4NGlxYjAwZGtKeUU1LzN6UVdTZnc9PShR0Rvv4RafGp8/XhPzOrBT15o6nzl4p80RZIcZkyumpoysp2AHFm3QlsxYXkAht15jV5bwu+UebHW129L+1YUYrG6filyf1qKqpqFHbICzdhTI8MVvyw7eH1wjyis0gwAG21BS7tW+uY6n78LaPfW8KZ9nJ0NOtOJLFXjGxOg6bY9jTaRlUmpXq67uoJHjkgxFxi1nJDh16cPcqCHTwKN2bqYc"
	replPrivateGroup  = "ch1.2s5Af2Pp5GTx37aTlewlr1h2jgvP6l_XVp1bzmPvJNI/"
	replPrivateObject = replPrivateGroup + "yrrjKNjL3fp895l_EargT-Mf6gZ6DPGP_F4lDqie-o4"
	replPrivateRecord = "Q0hSQgGCAFlzZWVkLXYxLkFBRUNBd1FGQmdjSUNRb0xEQTBPRHc9PS5aaUlpcUNnYkU5NGFNSHVXc0FpaXlVTHI0UXkwWEIvRXZ1THA1Sk5MbXl3ZlFPYmNjRjc3MXc9PSid+yIj5sPw9/EW0I3kaLYzdw65WQIq8Oa4VBiJBuffLhJjsOineNs78tTmuinuBIvjcd6Ykl2YHp3OAjnuTwTHHyEcGR8xDgLkwEOipw8w/MzBI3SzJpukA9oypvA6Dw5joiX50ncyMkP+BTMqWZ/E+nDDZ5P0mRpN3ehUS2TImwdaWmThkvRyi2DY+HRcP/83vlmgJVQtaN92jm1H+lfxvOa44cMPBTDI6XRQM7j5QeY9OE1ynSdiz18tX8gjB5n6nMfz66RKjCIAEJkd7ysFRlo7ZbRDGtc9xhL9644nkg8MBLhZK5RwI23tZ9vFqIxJswPZczd1+nih4+WP72jN6sDL0Ofaz+dZ"
)

type encryptedFollower struct {
	bucket   string
	material string
	kind     pb.KeyKind
	names    string
	scanned  string
	updated  string
	added    string
	records  map[string][]byte
}

func TestReplicationOptions_EncryptedFollower(t *testing.T) {
	r := require.New(t)
	seedRecord, err := base64.StdEncoding.DecodeString(replPrivateRecord)
	r.NoError(err)
	visible := encryptedFollower{
		bucket:   replPhotos,
		material: replRawKey,
		kind:     pb.KeyKind_KEY_KIND_RAW,
		names:    "visible",
		scanned:  replScannedPhoto,
		updated:  replUpdatedPhoto,
		added:    replNewPhoto,
		records:  map[string][]byte{},
	}
	hidden := encryptedFollower{
		bucket:   replPrivate,
		material: replSeed,
		kind:     pb.KeyKind_KEY_KIND_SEED,
		names:    "obfuscated",
		scanned:  replPrivateGroup + "7MUJ8nOzqsbzaizV4rQJSOln0kP2V-lBQkblyBP6UiI",
		updated:  replPrivateGroup + "KZfm5ex1LZeAFzMmIgjS5dUSdfESLSNJXBa7k4roRT8",
		added:    replPrivateGroup + "fOUZGCWs7ggs13J98acZTU7r0l1cIqh7OKIkt84sbLE",
		records:  map[string][]byte{replPrivateObject: seedRecord},
	}
	followers := []encryptedFollower{
		visible,
		hidden,
	}
	want := map[string][]byte{
		replV1Photo:      []byte("first photo"),
		replScannedPhoto: []byte("from the initial scan"),
		replUpdatedPhoto: []byte("overwritten through the Proxy"),
		replNewPhoto:     []byte("discovered after restart"),
	}

	// The subtest shuts down the writer and its Redis and S3 instances.
	var wrote bool
	t.Run("write", func(t *testing.T) {
		writeFollowers(t, followers, want)
		wrote = true
	})
	if !wrote || t.Failed() {
		return
	}

	rawRecord, err := base64.StdEncoding.DecodeString(replV1Record)
	r.NoError(err)
	visible.records[replV1Photo] = rawRecord
	visible.records[replUnknownPhoto] = []byte("CHRB\x7f")

	t.Log("Recover using only the encrypted objects and original credentials")
	wc, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	wc.Storage.DynamicCredentials.MasterPassword = replReaderMaster
	wc.Worker.CustomMaxRetry = new(replRetries)

	var wrongKeyScan atomic.Bool
	var unexpectedWrite atomic.Bool
	observeRecovery := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodDelete || wrongKeyScan.Load() && (req.Method == http.MethodPut || req.Method == http.MethodPost) {
				unexpectedWrite.Store(true)
			}
			next.ServeHTTP(w, req)
		})
	}
	e := app.SetupEmbedded(t, wc, proxyConf,
		app.WithStorageMiddleware("f1", observeRecovery),
		app.WithStorageMiddleware("f2", observeRecovery))
	ctx := t.Context()

	for _, follower := range followers {
		r.NoError(e.MainClient.MakeBucket(ctx, follower.bucket, mclient.MakeBucketOptions{}))
		for key, data := range follower.records {
			_, err := e.MainClient.PutObject(ctx, follower.bucket, key, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
			r.NoError(err)
		}
	}

	t.Log("An unknown version and a wrong key must leave old target versions current")
	previous := []byte("previous target")
	for _, client := range []*mclient.Client{
		e.F1Client,
		e.F2Client,
	} {
		r.NoError(client.MakeBucket(ctx, replPhotos, mclient.MakeBucketOptions{}))
		r.NoError(client.EnableVersioning(ctx, replPhotos))
	}
	future := putReplica(t, e.F1Client, replPhotos, replUnknownPhoto, previous)
	wrong := putReplica(t, e.F2Client, replPhotos, replNewPhoto, previous)

	wrongKeyScan.Store(true)
	wrongID := followerID(replPhotos, "f2", replPhotos)
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
		Id: wrongID,
		Opts: &pb.ReplicationOpts{
			EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT.Enum(),
			KeyMaterial:    new(replWrongKey),
		},
	})
	r.NoError(err)
	failed := waitForFollower(t, e, wrongID, 0)
	wrongKeyScan.Store(false)
	r.EqualValues(len(visible.records), failed.InitObjFailed)
	r.Equal(failed.InitObjListed, failed.InitObjFailed)
	r.False(unexpectedWrite.Load(), "wrong credentials must fail before any destination write")

	for _, follower := range followers {
		id := followerID(follower.bucket, "f1", follower.bucket)
		_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
			Id: id,
			Opts: &pb.ReplicationOpts{
				EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT.Enum(),
				KeyMaterial:    &follower.material,
				KeyKind:        follower.kind.Enum(),
			},
		})
		r.NoError(err)
		state := waitForFollower(t, e, id, 0)
		r.EqualValues(len(follower.records), state.InitObjDone)
		r.EqualValues(len(follower.records)-len(want), state.InitObjFailed)
		r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT, state.GetEncryptionMode())
		r.Equal(follower.kind.Enum(), state.KeyKind)
		r.Equal("auto", state.GetNames())
		r.Equal("auto", state.GetFormat())
		r.Nil(state.Cipher)
		r.NotContains(state.String(), follower.material)

		for key, body := range follower.records {
			r.Equal(body, readReplica(t, e.MainClient, follower.bucket, key), "encrypted object %s/%s", follower.bucket, key)
		}
		for key, data := range want {
			r.Equal(data, readReplica(t, e.F1Client, follower.bucket, key))
			info, err := e.F1Client.StatObject(ctx, follower.bucket, key, mclient.StatObjectOptions{})
			r.NoError(err)
			r.Equal(replPhotoType, info.ContentType)
			if key == replV1Photo {
				r.Equal("spring", info.UserMetadata["Album"])
			}
		}

		targets := []*pb.ReplicationID{id}
		names := slices.Collect(maps.Keys(want))
		if follower.bucket == replPhotos {
			targets = append(targets, wrongID)
			names = append(names, replUnknownPhoto)
		}
		follower.remove(t, e, targets)
		r.False(unexpectedWrite.Load(), "decryption must never attempt a destination DELETE")
		r.ElementsMatch(names, replicaNames(t, e.F1Client, follower.bucket))
		for key, data := range want {
			r.Equal(data, readReplica(t, e.F1Client, follower.bucket, key))
		}
	}

	r.Equal([]string{replNewPhoto}, replicaNames(t, e.F2Client, replPhotos))
	for client, upload := range map[*mclient.Client]mclient.UploadInfo{
		e.F1Client: future,
		e.F2Client: wrong,
	} {
		r.NotEmpty(upload.VersionID)
		info, err := client.StatObject(ctx, replPhotos, upload.Key, mclient.StatObjectOptions{})
		r.NoError(err)
		r.Equal(upload.VersionID, info.VersionID)
		r.Equal(previous, readReplica(t, client, replPhotos, upload.Key))
	}
}

func (f encryptedFollower) remove(t *testing.T, e app.EmbeddedEnv, targets []*pb.ReplicationID) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	t.Logf("Remove every object and the bucket %s through the Proxy", f.bucket)
	key := replV1Photo
	if f.bucket == replPrivate {
		key = replPrivateObject
	}
	// Pause can only stop a queue that already exists.
	r.NoError(e.ProxyClient.RemoveObject(ctx, f.bucket, key, mclient.RemoveObjectOptions{}))
	for _, id := range targets {
		waitForFollower(t, e, id, 1)
		_, err := e.PolicyClient.PauseReplication(ctx, id)
		r.NoError(err)
	}

	t.Log("Queue a PUT whose source will disappear before the Worker can read it")
	putReplica(t, e.ProxyClient, f.bucket, key, f.records[key])
	for key := range f.records {
		r.NoError(e.ProxyClient.RemoveObject(ctx, f.bucket, key, mclient.RemoveObjectOptions{}))
	}

	events := int64(len(f.records) + 2)
	for _, id := range targets {
		state, err := e.PolicyClient.GetReplication(ctx, id)
		r.NoError(err)
		r.True(state.IsPaused)
		r.Equal(events, state.Events)
		r.EqualValues(1, state.EventsDone)

		_, err = e.PolicyClient.ResumeReplication(ctx, id)
		r.NoError(err)
		waitForFollower(t, e, id, events)
	}

	r.NoError(e.ProxyClient.RemoveBucket(ctx, f.bucket))
	for _, id := range targets {
		waitForFollower(t, e, id, events+1)
	}
}

func writeFollowers(t *testing.T, followers []encryptedFollower, want map[string][]byte) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	wc, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	wc.Storage.DynamicCredentials.MasterPassword = replWriterMaster
	wc.Worker.CustomMaxRetry = new(replRetries)
	failedPart := &app.FailResponses{
		Count:  replRetries + 1,
		Status: http.StatusBadRequest,
		Code:   "InvalidPart",
		Match: func(req *http.Request) bool {
			return isUploadPart(req) && req.URL.Query().Get("partNumber") == "2"
		},
	}

	var bucketRemoved atomic.Bool
	var checked atomic.Bool
	source := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if bucketRemoved.Load() && req.Method == http.MethodHead && req.URL.Path == "/"+replPhotos+"/"+replUpdatedPhoto {
				checked.Store(true)
				w.Header().Set("X-Minio-Error-Code", mclient.NoSuchBucket)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			next.ServeHTTP(w, req)
		})
	}

	e := app.SetupEmbedded(t, wc, proxyConf,
		app.WithStorageMiddleware("main", source),
		app.WithStorageMiddleware("f2", failedPart.Middleware),
	)

	t.Log("Reuse an existing encrypted bucket and replace matching plaintext on the visible follower")
	r.NoError(e.MainClient.MakeBucket(ctx, replPhotos, mclient.MakeBucketOptions{}))
	for _, follower := range followers {
		r.NoError(e.F2Client.MakeBucket(ctx, follower.bucket, mclient.MakeBucketOptions{}))
		for key, record := range follower.records {
			putReplica(t, e.F2Client, follower.bucket, key, record)
		}
	}

	src := putReplica(t, e.MainClient, replPhotos, replScannedPhoto, want[replScannedPhoto])
	dst := putReplica(t, e.F2Client, replPhotos, replScannedPhoto, want[replScannedPhoto])
	r.NotEmpty(src.ETag)
	r.Equal(src.ETag, dst.ETag)
	r.Equal(src.Size, dst.Size)

	plain := followerID(replPhotos, "f1", replPhotos)
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: plain})
	r.NoError(err)
	normal := waitForFollower(t, e, plain, 0)
	r.Nil(normal.EncryptionMode)
	r.Nil(normal.KeyKind)
	r.Nil(normal.Names)
	r.Nil(normal.Format)
	r.Nil(normal.Cipher)
	r.Equal(want[replScannedPhoto], readReplica(t, e.F1Client, replPhotos, replScannedPhoto))

	for _, follower := range followers {
		id := followerID(replPhotos, "f2", follower.bucket)
		req := &pb.AddReplicationRequest{
			Id: id,
			Opts: &pb.ReplicationOpts{
				Acl:            new(false),
				EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum(),
				KeyMaterial:    &follower.material,
			},
		}
		if follower.bucket == replPrivate {
			req.Opts.KeyKind = follower.kind.Enum()
			req.Opts.ObfuscateNames = new(true)
		}
		_, err = e.PolicyClient.AddReplication(ctx, req)
		r.NoError(err)
		created := waitForFollower(t, e, id, 0)
		follower.checkStatus(t, created)
		_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{
			Id: id,
			Opts: &pb.ReplicationOpts{
				Tagging:        new(true),
				ObfuscateNames: new(false),
			},
		})
		r.Equal(codes.InvalidArgument, status.Code(err))
		created.Opts.Tagging = new(false)
		_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{
			Id:   id,
			Opts: created.Opts,
		})
		r.NoError(err)
		follower.capture(t, e.F2Client, follower.scanned)
	}

	t.Log("Capture the Proxy overwrite before a later listing can replace it")
	putReplica(t, e.ProxyClient, replPhotos, replUpdatedPhoto, []byte("first upload"))
	for _, follower := range followers {
		id := followerID(replPhotos, "f2", follower.bucket)
		status := waitForFollower(t, e, id, 1)
		follower.checkStatus(t, status)
		r.Equal(new(false), status.Opts.Tagging)
		follower.capture(t, e.F2Client, follower.updated)
	}
	waitForFollower(t, e, plain, 1)
	putReplica(t, e.ProxyClient, replPhotos, replUpdatedPhoto, want[replUpdatedPhoto])
	waitForFollower(t, e, plain, 2)
	r.Equal(want[replUpdatedPhoto], readReplica(t, e.F1Client, replPhotos, replUpdatedPhoto))
	for _, follower := range followers {
		id := followerID(replPhotos, "f2", follower.bucket)
		waitForFollower(t, e, id, 2)
		follower.capture(t, e.F2Client, follower.updated)
	}

	t.Log("A restart must discover a direct write without changing existing names")
	putReplica(t, e.MainClient, replPhotos, replNewPhoto, want[replNewPhoto])
	for _, follower := range followers {
		id := followerID(replPhotos, "f2", follower.bucket)
		_, err = e.PolicyClient.RestartReplication(ctx, id)
		r.NoError(err)
		status := waitForFollower(t, e, id, 2)
		r.NotNil(status.InitStartedAt)
		r.Len(status.InitHistory, 1)
		follower.checkStatus(t, status)
		r.Equal(new(false), status.Opts.Tagging)
		follower.capture(t, e.F2Client, follower.added)
		if follower.bucket == replPrivate {
			r.Equal(follower.records[replPrivateObject], readReplica(t, e.F2Client, replPrivate, replPrivateObject))
		}
	}

	t.Log("A queued forward DELETE runs after its source bucket was removed")
	bucketRemoved.Store(true)
	r.NoError(e.ProxyClient.RemoveObject(ctx, replPhotos, replUpdatedPhoto, mclient.RemoveObjectOptions{}))
	for _, follower := range followers {
		waitForFollower(t, e, followerID(replPhotos, "f2", follower.bucket), 3)
		expected := maps.Clone(follower.records)
		delete(expected, follower.updated)
		r.ElementsMatch(slices.Collect(maps.Keys(expected)), replicaNames(t, e.F2Client, follower.bucket))
	}

	r.True(checked.Load(), "expected a source HEAD after the deletion")

	t.Log("Interrupt a multipart replacement of the restart copy")
	previous := readReplica(t, e.F2Client, replPhotos, replNewPhoto)
	putReplica(t, e.MainClient, replPhotos, replNewPhoto, randomData(t, replMultipartBytes))
	id := followerID(replPhotos, "f2", replPhotos)
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	stopped := waitForFollower(t, e, id, 3)
	r.Positive(failedPart.Done.Load(), "the second part was never attempted")
	r.EqualValues(1, stopped.InitObjFailed)
	r.Equal(previous, readReplica(t, e.F2Client, replPhotos, replNewPhoto))

	t.Log("Deleting the failed policy must preserve an unrelated upload by ID")
	pending, err := e.MpF2Client.NewMultipartUpload(ctx, replPhotos, "unrelated", mclient.PutObjectOptions{})
	r.NoError(err)
	r.NotEmpty(pending)
	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	uploads, err := listUploads(ctx, e.MpF2Client, replPhotos)
	r.NoError(err)
	r.Len(uploads, 1)
	r.Equal(pending, uploads[0].UploadID)
	r.Equal(previous, readReplica(t, e.F2Client, replPhotos, replNewPhoto))
}

func (f encryptedFollower) checkStatus(t *testing.T, state *pb.Replication) {
	t.Helper()
	r := require.New(t)
	r.Zero(state.InitObjFailed)
	r.NotNil(state.Opts)
	r.Equal(new(false), state.Opts.Acl)
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT, state.GetEncryptionMode())
	r.Equal(f.kind.Enum(), state.KeyKind)
	r.Equal(f.names, state.GetNames())
	r.Equal("chorus-v1", state.GetFormat())
	r.Equal("aes-256-gcm-hkdf", state.GetCipher())
	r.NotContains(state.String(), f.material)
}

func (f encryptedFollower) capture(t *testing.T, client *mclient.Client, key string) {
	t.Helper()
	r := require.New(t)
	body := readReplica(t, client, f.bucket, key)
	prefix := "CHRB\x01\x02"
	if f.names == "obfuscated" {
		prefix = "CHRB\x01\x82"
	}
	r.True(bytes.HasPrefix(body, []byte(prefix)), "unexpected record header for %s", key)
	if previous, ok := f.records[key]; ok {
		r.NotEqual(previous, body, "the overwrite must replace %s", key)
	}
	f.records[key] = body
	r.ElementsMatch(slices.Collect(maps.Keys(f.records)), replicaNames(t, client, f.bucket))
}

func followerID(bucket, storage, target string) *pb.ReplicationID {
	return &pb.ReplicationID{
		User:        replOptsUser,
		FromStorage: "main",
		FromBucket:  &bucket,
		ToStorage:   storage,
		ToBucket:    &target,
	}
}

func waitForFollower(t *testing.T, e app.EmbeddedEnv, id *pb.ReplicationID, events int64) *pb.Replication {
	t.Helper()
	r := require.New(t)
	r.Eventually(func() bool {
		state, err := e.PolicyClient.GetReplication(t.Context(), id)
		return err == nil && state.IsInitDone && state.Events >= events && state.EventsDone == state.Events
	}, e.WaitLong, e.RetryShort, "waiting for %s and %d events", id, events)
	// GetReplication reads failure counters before queue progress. Read them
	// again after the last task has left the queue.
	state, err := e.PolicyClient.GetReplication(t.Context(), id)
	r.NoError(err)
	r.Zero(state.InitListFailed+state.EventsFailed, "replication %s", id)
	return state
}

func replicaNames(t *testing.T, client *mclient.Client, bucket string) []string {
	t.Helper()
	r := require.New(t)
	var names []string
	for obj := range client.ListObjectsIter(t.Context(), bucket, mclient.ListObjectsOptions{Recursive: true}) {
		r.NoError(obj.Err)
		names = append(names, obj.Key)
	}
	return names
}

func putReplica(t *testing.T, client *mclient.Client, bucket, key string, data []byte) mclient.UploadInfo {
	t.Helper()
	info, err := client.PutObject(t.Context(), bucket, key, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{ContentType: replPhotoType})
	require.NoError(t, err, "writing %s/%s", bucket, key)
	return info
}

func readReplica(t *testing.T, client *mclient.Client, bucket, key string) []byte {
	t.Helper()
	r := require.New(t)
	obj, err := client.GetObject(t.Context(), bucket, key, mclient.GetObjectOptions{})
	r.NoError(err)
	defer obj.Close()
	data, err := io.ReadAll(obj)
	r.NoError(err, "reading %s/%s", bucket, key)
	return data
}

func TestReplicationOptions_InitialTaggingWithGlobalTaggingOff(t *testing.T) {
	const (
		bucket = "repl-opts-tagging"
		object = "tagged"
	)
	r := require.New(t)
	ctx := t.Context()
	wc, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	wc.Features.Tagging = false
	e := app.SetupEmbedded(t, wc, proxyConf)

	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := []byte("data")
	objTags := map[string]string{"k": "v"}
	_, err = e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{UserTags: objTags})
	r.NoError(err)

	for toStorage, tagging := range map[string]bool{"f1": true, "f2": false} {
		_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
			Id: &pb.ReplicationID{
				User:        replOptsUser,
				FromStorage: "main",
				FromBucket:  proto.String(bucket),
				ToStorage:   toStorage,
				ToBucket:    proto.String(bucket),
			},
			Opts: &pb.ReplicationOpts{Tagging: proto.Bool(tagging)},
		})
		r.NoError(err)
	}

	for name, client := range map[string]*mclient.Client{"f1": e.F1Client, "f2": e.F2Client} {
		r.Eventually(func() bool {
			_, err := client.StatObject(ctx, bucket, object, mclient.StatObjectOptions{})
			return err == nil
		}, e.WaitLong, e.RetryLong, "object replicated to %s", name)
	}
	got, err := e.F1Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Equal(objTags, got.ToMap(), "replication with tagging=true copies tags despite global tagging=false")
	got, err = e.F2Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Empty(got.ToMap(), "replication with tagging=false does not copy tags")
}

func TestReplicationOptions_ProxyTaggingWithGlobalTaggingOff(t *testing.T) {
	const (
		bucket = "repl-opts-proxy-tagging"
		object = "obj"
	)
	r := require.New(t)
	ctx := t.Context()
	r.False(workerConf.Features.Tagging, "precondition: global tagging is off")
	e := app.SetupEmbedded(t, workerConf, proxyConf)

	r.NoError(e.ProxyClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	ids := map[string]*pb.ReplicationID{}
	for toStorage, opts := range map[string]*pb.ReplicationOpts{
		"f1": {Tagging: proto.Bool(true)},
		"f2": nil,
	} {
		ids[toStorage] = &pb.ReplicationID{
			User:        replOptsUser,
			FromStorage: "main",
			FromBucket:  proto.String(bucket),
			ToStorage:   toStorage,
			ToBucket:    proto.String(bucket),
		}
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: ids[toStorage], Opts: opts})
		r.NoError(err)
	}
	for name, id := range ids {
		r.Eventually(func() bool {
			repl, err := e.PolicyClient.GetReplication(ctx, id)
			return err == nil && repl.IsInitDone
		}, e.WaitLong, e.RetryLong, "initial replication to %s done", name)
	}

	data := []byte("data")
	_, err := e.ProxyClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.NoError(err)
	for name, id := range ids {
		r.Eventually(func() bool {
			repl, err := e.PolicyClient.GetReplication(ctx, id)
			return err == nil && repl.Events >= 1 && repl.EventsDone == repl.Events
		}, e.WaitLong, e.RetryLong, "object event to %s processed before tags are set, so only the tagging event can copy tags", name)
	}
	got, err := e.F1Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Empty(got.ToMap(), "precondition: object replicated to f1 without tags")

	objTags := map[string]string{"k": "v"}
	tagSet, err := tags.NewTags(objTags, true)
	r.NoError(err)
	r.NoError(e.ProxyClient.PutObjectTagging(ctx, bucket, object, tagSet, mclient.PutObjectTaggingOptions{}),
		"proxy accepts tagging calls with global tagging=false")
	got, err = e.MainClient.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Equal(objTags, got.ToMap(), "proxy forwards tags to main storage")

	for name, id := range ids {
		r.Eventually(func() bool {
			repl, err := e.PolicyClient.GetReplication(ctx, id)
			return err == nil && repl.Events >= 2 && repl.EventsDone == repl.Events
		}, e.WaitLong, e.RetryLong, "tagging event to %s processed", name)
	}
	got, err = e.F1Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Equal(objTags, got.ToMap(), "replication with tagging=true copies tags set through proxy")
	got, err = e.F2Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Empty(got.ToMap(), "replication without tagging option follows global tagging=false")
}

func TestReplicationOptions_API(t *testing.T) {
	const bucket = "repl-opts-api"
	r := require.New(t)
	ctx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := &pb.ReplicationID{
		User:        replOptsUser,
		FromStorage: "main",
		FromBucket:  proto.String(bucket),
		ToStorage:   "f1",
		ToBucket:    proto.String(bucket),
	}
	getOpts := func(t *testing.T) *pb.ReplicationOpts {
		t.Helper()
		r := require.New(t)
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		r.NoError(err)
		list, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
		r.NoError(err)
		r.Len(list.Replications, 1)
		r.True(proto.Equal(repl.Opts, list.Replications[0].Opts), "get and list return the same options")
		return repl.Opts
	}

	created := &pb.ReplicationOpts{Tagging: proto.Bool(true), Acl: proto.Bool(false)}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: created})
	r.NoError(err)
	r.True(proto.Equal(created, getOpts(t)), "options set on create are returned")

	updated := &pb.ReplicationOpts{Versioning: proto.Bool(false), PreserveAclGrants: proto.Bool(true)}
	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id, Opts: updated})
	r.NoError(err)
	r.True(proto.Equal(updated, getOpts(t)), "update replaces all options")

	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id})
	r.NoError(err)
	r.True(proto.Equal(&pb.ReplicationOpts{}, getOpts(t)), "update without options removes all")

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	_, err = e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id, Opts: created})
	r.Equal(codes.NotFound, status.Code(err), "deleted replication cannot be updated: %v", err)
	_, err = e.PolicyClient.GetReplication(ctx, id)
	r.Equal(codes.NotFound, status.Code(err), "update does not resurrect deleted replication: %v", err)
}

func TestReplicationOptions_UpdateAppliesToRunningReplication(t *testing.T) {
	const (
		bucket = "repl-opts-update"
		object = "obj"
	)
	r := require.New(t)
	ctx := t.Context()
	r.False(workerConf.Features.Tagging, "precondition: global tagging is off")
	e := app.SetupEmbedded(t, workerConf, proxyConf)

	r.NoError(e.ProxyClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := &pb.ReplicationID{
		User:        replOptsUser,
		FromStorage: "main",
		FromBucket:  proto.String(bucket),
		ToStorage:   "f1",
		ToBucket:    proto.String(bucket),
	}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryLong, "initial replication done")

	events := int64(0)
	waitEventsDone := func(msg string) {
		t.Helper()
		events++
		r.Eventually(func() bool {
			repl, err := e.PolicyClient.GetReplication(ctx, id)
			return err == nil && repl.Events >= events && repl.EventsDone == repl.Events
		}, e.WaitLong, e.RetryLong, msg)
	}
	putTags := func(objTags map[string]string) {
		t.Helper()
		tagSet, err := tags.NewTags(objTags, true)
		r.NoError(err)
		r.NoError(e.ProxyClient.PutObjectTagging(ctx, bucket, object, tagSet, mclient.PutObjectTaggingOptions{}))
		waitEventsDone("tagging event processed")
	}
	f1Tags := func() map[string]string {
		t.Helper()
		got, err := e.F1Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
		r.NoError(err)
		return got.ToMap()
	}
	updateOpts := func(opts *pb.ReplicationOpts) {
		t.Helper()
		_, err := e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id, Opts: opts})
		r.NoError(err)
	}

	data := []byte("data")
	_, err = e.ProxyClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.NoError(err)
	waitEventsDone("object event processed")

	putTags(map[string]string{"k": "first"})
	r.Empty(f1Tags(), "replication without tagging option follows global tagging=false")

	updateOpts(&pb.ReplicationOpts{Tagging: proto.Bool(true)})
	second := map[string]string{"k": "second"}
	putTags(second)
	r.Equal(second, f1Tags(), "tagging=true set by update applies to the running replication")

	updateOpts(&pb.ReplicationOpts{})
	putTags(map[string]string{"k": "third"})
	r.Equal(second, f1Tags(), "unset tagging option falls back to global tagging=false")
}

func TestReplicationOptions_UserReplicationTaggingWithGlobalTaggingOff(t *testing.T) {
	const (
		bucket = "repl-opts-user"
		object = "tagged"
	)
	r := require.New(t)
	ctx := t.Context()
	r.False(workerConf.Features.Tagging, "precondition: global tagging is off")
	e := app.SetupEmbedded(t, workerConf, proxyConf)

	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := []byte("data")
	objTags := map[string]string{"k": "v"}
	_, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{UserTags: objTags})
	r.NoError(err)

	for toStorage, opts := range map[string]*pb.ReplicationOpts{
		"f1": {Tagging: proto.Bool(true)},
		"f2": nil,
	} {
		_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
			Id:   &pb.ReplicationID{User: replOptsUser, FromStorage: "main", ToStorage: toStorage},
			Opts: opts,
		})
		r.NoError(err)
	}

	for name, client := range map[string]*mclient.Client{"f1": e.F1Client, "f2": e.F2Client} {
		r.Eventually(func() bool {
			_, err := client.StatObject(ctx, bucket, object, mclient.StatObjectOptions{})
			return err == nil
		}, e.WaitLong, e.RetryLong, "object replicated to %s", name)
	}
	got, err := e.F1Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Equal(objTags, got.ToMap(), "user replication with tagging=true copies tags despite global tagging=false")
	got, err = e.F2Client.GetObjectTagging(ctx, bucket, object, mclient.GetObjectTaggingOptions{})
	r.NoError(err)
	r.Empty(got.ToMap(), "user replication without tagging option follows global tagging=false")
}
