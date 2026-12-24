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
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"sync"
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
	backupSettingsKey = ".chorus/bucket-settings"

	backupLifecycle = `<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>tmp/</Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>`
	backupPolicy    = `{"Version":"2012-10-17","Statement":[]}`
	backupTopics    = `<ListTopicsResponse><ListTopicsResult><Topics><member><TopicArn>arn:aws:sns:::chorus-test</TopicArn></member></Topics></ListTopicsResult></ListTopicsResponse>`
)

// bucketAPI serves bucket lifecycle, policy and notifications, which the fake S3 does not have, and records writes to them.
type bucketAPI struct {
	writes []string
	mu     sync.Mutex
	isLost atomic.Bool
}

func (c *bucketAPI) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && req.URL.Path == "/" {
			_, _ = w.Write([]byte(backupTopics))
			return
		}
		for name, body := range map[string]string{"lifecycle": backupLifecycle, "policy": backupPolicy, "notification": "<NotificationConfiguration/>"} {
			if !req.URL.Query().Has(name) {
				continue
			}
			switch {
			case req.Method == http.MethodPut:
				c.mu.Lock()
				defer c.mu.Unlock()
				c.writes = append(c.writes, name)
			case c.isLost.Load() && name != "notification":
				w.WriteHeader(http.StatusNotFound)
				code := map[string]string{"lifecycle": "NoSuchLifecycleConfiguration", "policy": "NoSuchBucketPolicy"}[name]
				_, _ = w.Write([]byte("<Error><Code>" + code + "</Code></Error>"))
			default:
				_, _ = w.Write([]byte(body))
			}
			return
		}
		next.ServeHTTP(w, req)
	})
}

func (c *bucketAPI) written() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

func removeBucketWithVersions(t *testing.T, client *mclient.Client, bucket string) {
	t.Helper()
	r := require.New(t)
	for object := range client.ListObjects(t.Context(), bucket, mclient.ListObjectsOptions{Recursive: true, WithVersions: true}) {
		r.NoError(object.Err)
		r.NoError(client.RemoveObject(t.Context(), bucket, object.Key, mclient.RemoveObjectOptions{VersionID: object.VersionID}))
	}
	r.NoError(client.RemoveBucket(t.Context(), bucket))
}

func waitEventsDone(t *testing.T, e app.EmbeddedEnv, id *pb.ReplicationID, events int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		repl, err := e.PolicyClient.GetReplication(t.Context(), id)
		return err == nil && repl.Events >= events && repl.EventsDone == repl.Events
	}, e.WaitLong, e.RetryShort, "events must be processed")
}

func TestBackup_BucketSettings(t *testing.T) {
	const (
		source = "backup-source"
		dest   = "backup-dest"
	)
	r := require.New(t)
	ctx := t.Context()
	sourceAPI, backupAPI := &bucketAPI{}, &bucketAPI{}
	rejectVersioning := &app.FailResponses{
		Match:  func(req *http.Request) bool { return req.Method == http.MethodPut && req.URL.Query().Has("versioning") },
		Code:   "NotImplemented",
		Status: http.StatusNotImplemented,
		Count:  math.MaxInt32,
	}
	conf, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	conf.Api.Webhook.Enabled = true
	conf.Api.Webhook.BaseURL = "http://localhost:1"
	e := app.SetupEmbedded(t, conf, proxyConf,
		app.WithStorageMiddleware("main", sourceAPI.Middleware),
		app.WithStorageMiddleware("f1", func(next http.Handler) http.Handler { return backupAPI.Middleware(rejectVersioning.Middleware(next)) }))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(source), ToBucket: new(dest)}
	req := &pb.AddReplicationRequest{
		Id:   id,
		Opts: &pb.ReplicationOpts{Lifecycle: new(true), Policy: new(true), Versioning: new(true)},
		Mode: pb.ReplicationMode_MODE_BACKUP,
	}
	settings := func() map[string]any {
		var res map[string]any
		r.NoError(json.Unmarshal([]byte(objContent(t, e.F1Client, dest, backupSettingsKey)), &res))
		return res
	}

	r.NoError(e.MainClient.MakeBucket(ctx, source, mclient.MakeBucketOptions{}))
	r.NoError(e.MainClient.EnableVersioning(ctx, source))
	putObj(t, e.MainClient, source, "a", "a")
	putObj(t, e.MainClient, source, ".chorus/user-object", "not copied")
	_, err = e.PolicyClient.AddReplication(ctx, req)
	r.NoError(err)
	repl := waitInitDone(t, e, id)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	saved := settings()
	r.Len(saved["lifecycle"], 1)
	r.JSONEq(backupPolicy, saved["policy"].(string))
	r.Contains(saved["versioning"], "<Status>Enabled</Status>", "versioning is saved because the backup storage rejected it")
	r.Empty(backupAPI.written(), "lifecycle and policy must not be applied to the backup bucket")

	original, err := e.MainClient.StatObject(ctx, source, "a", mclient.StatObjectOptions{})
	r.NoError(err)
	stat, err := e.F1Client.StatObject(ctx, dest, "a", mclient.StatObjectOptions{})
	r.NoError(err)
	data, err := base64.RawURLEncoding.DecodeString(stat.UserMetadata["Chorus-Source"])
	r.NoError(err)
	r.Contains(string(data), original.LastModified.Format(`"mtime":"2006-01-02T15:04:05Z"`))

	t.Log("writing and deleting objects under the backup prefix on the source")
	putObj(t, e.ProxyClient, source, "b", "b")
	putObj(t, e.ProxyClient, source, ".chorus/new-user-object", "not copied")
	r.NoError(e.ProxyClient.RemoveObject(ctx, source, backupSettingsKey, mclient.RemoveObjectOptions{}))
	waitEventsDone(t, e, id, 3)
	objects, err := listObjects(e.F1Client, dest, "")
	r.NoError(err)
	r.ElementsMatch([]string{"a", "b", backupSettingsKey}, objects)

	t.Log("losing the source bucket and the replication")
	removeBucketWithVersions(t, e.MainClient, source)
	sourceAPI.isLost.Store(true)
	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.Equal(codes.InvalidArgument, status.Code(err), "only a backup can be created without the source bucket")
	noBackupID := proto.CloneOf(id)
	noBackupID.ToBucket = new("backup-missing")
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: noBackupID, Mode: pb.ReplicationMode_MODE_BACKUP})
	r.Equal(codes.InvalidArgument, status.Code(err), "the source or the backup bucket must exist")
	req.EventSource = pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION
	_, err = e.PolicyClient.AddReplication(ctx, req)
	r.NoError(err)
	waitInitDone(t, e, id)
	r.NoError(e.MainClient.MakeBucket(ctx, source, mclient.MakeBucketOptions{}))
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	waitInitDone(t, e, id)
	r.Equal(saved, settings(), "an empty source bucket must not overwrite saved settings")

	t.Log("restoring the settings and saving the current ones")
	r.Empty(sourceAPI.written(), "a backup does not write to the source")
	_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id, Force: true})
	r.NoError(err)
	repl = waitInitDone(t, e, id)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	r.Equal([]string{"policy", "lifecycle", "notification"}, sourceAPI.written())
	versioning, err := e.MainClient.GetBucketVersioning(ctx, source)
	r.NoError(err)
	r.True(versioning.Enabled())
	_, err = e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)
	r.NotContains(settings(), "policy", "settings removed from a source bucket with objects are removed from the backup")
}

func TestBackup_SourceBucketDeleted(t *testing.T) {
	const (
		bucket  = "backup-deleted"
		sidecar = ".chorus/objects/a"
	)
	r := require.New(t)
	ctx := t.Context()
	versionListings := &app.CountResponses{Match: func(req *http.Request) bool {
		return strings.HasPrefix(req.URL.Path, "/"+bucket) && req.URL.Query().Has("versions")
	}}
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("f1", versionListings.Middleware))
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	r.NoError(e.MainClient.EnableVersioning(ctx, bucket))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Versioning: new(true)}, Mode: pb.ReplicationMode_MODE_BACKUP})
	r.NoError(err)
	waitInitDone(t, e, id)
	putObj(t, e.F1Client, bucket, sidecar, "sidecar")
	putObj(t, e.F1Client, bucket, "kept", "kept")
	versionListings.OK.Store(0)

	r.NoError(e.ProxyClient.RemoveBucket(ctx, bucket))
	r.Eventually(func() bool { return versionListings.OK.Load() >= 2 }, e.WaitLong, e.RetryShort, "delete must be retried")
	r.Len(objectVersions(t, e.F1Client, bucket, sidecar), 1)
	r.Len(objectVersions(t, e.F1Client, bucket, backupSettingsKey), 1, "Chorus objects are kept while the backup has other objects")

	versions := objectVersions(t, e.F1Client, bucket, "kept")
	r.Len(versions, 1)
	r.NoError(e.F1Client.RemoveObject(ctx, bucket, "kept", mclient.RemoveObjectOptions{VersionID: versions[0]}))
	r.Eventually(func() bool {
		ok, err := e.F1Client.BucketExists(ctx, bucket)
		return err == nil && !ok
	}, e.WaitLong, e.RetryShort, "backup bucket must be deleted")
}

func TestRestore_User(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var isBlocked atomic.Bool
	isBlocked.Store(true)
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("f1", func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if isBlocked.Load() && req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/blocked") {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			// as Garage, which does not support tags
			if req.URL.Query().Has("tagging") {
				w.WriteHeader(http.StatusNotImplemented)
				return
			}
			req.Header.Del("X-Amz-Tagging")
			next.ServeHTTP(w, req)
		})
	}))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	buckets := []string{"restore-a", "restore-b"}
	setTag := func(client *mclient.Client, bucket, value string) {
		objTags, err := tags.NewTags(map[string]string{"tag": value}, true)
		r.NoError(err)
		r.NoError(client.PutObjectTagging(ctx, bucket, "obj", objTags, mclient.PutObjectTaggingOptions{}))
	}
	for _, bucket := range buckets {
		r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
		putObj(t, e.MainClient, bucket, "obj", bucket)
		setTag(e.MainClient, bucket, "backed up")
	}
	r.NoError(e.F1Client.MakeBucket(ctx, "not-a-backup", mclient.MakeBucketOptions{}))
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Tagging: new(true)}, Mode: pb.ReplicationMode_MODE_BACKUP})
	r.NoError(err)
	waitInitDone(t, e, id)
	setTag(e.ProxyClient, buckets[1], "changed")
	waitEventsDone(t, e, id, 1)
	setTag(e.MainClient, buckets[1], "not backed up")
	putObj(t, e.ProxyClient, buckets[1], "blocked", "blocked")
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.Events > repl.EventsDone
	}, e.WaitLong, e.RetryShort)

	removeBucketWithVersions(t, e.MainClient, buckets[0])
	_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id, Force: true})
	r.NoError(err)
	repl := waitInitDone(t, e, id)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	r.Zero(repl.Events, "tasks of the backup are deleted")
	for bucket, tag := range map[string]string{buckets[0]: "backed up", buckets[1]: "changed"} {
		r.Equal(bucket, objContent(t, e.MainClient, bucket, "obj"))
		objTags, err := e.MainClient.GetObjectTagging(ctx, bucket, "obj", mclient.GetObjectTaggingOptions{})
		r.NoError(err)
		r.Equal(map[string]string{"tag": tag}, objTags.ToMap(), "tags of %q", bucket)
	}
	ok, err := e.MainClient.BucketExists(ctx, "not-a-backup")
	r.NoError(err)
	r.False(ok, "a bucket without saved settings is not restored")

	t.Log("changing the source during the restore")
	putObj(t, e.ProxyClient, buckets[1], "obj", "changed")
	removeBucketWithVersions(t, e.ProxyClient, buckets[0])
	waitEventsDone(t, e, id, 3)
	for _, bucket := range buckets {
		r.Equal(bucket, objContent(t, e.F1Client, bucket, "obj"), "changes are not applied to the backup")
	}

	t.Log("pausing the restore and returning to backup")
	isBlocked.Store(false)
	_, err = e.PolicyClient.PauseReplication(ctx, id)
	r.NoError(err)
	_, err = e.PolicyClient.ResumeReplication(ctx, id)
	r.NoError(err)
	repl = waitInitDone(t, e, id)
	r.False(repl.IsPaused)
	r.Equal(pb.ReplicationMode_MODE_RESTORE, repl.Mode, "resume of a paused restore does not end it")
	_, err = e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
	r.NoError(err)
	r.Equal(pb.ReplicationMode_MODE_BACKUP, waitInitDone(t, e, id).Mode)
	r.Equal("changed", objContent(t, e.F1Client, buckets[1], "obj"), "the continued backup finds changes made during the restore")
	r.Equal("blocked", objContent(t, e.F1Client, buckets[1], "blocked"), "the continued backup finds changes of deleted tasks")

	t.Log("deleting the replication in restore mode")
	_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)
	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	for _, client := range []*mclient.Client{e.MainClient, e.F1Client} {
		r.Equal(buckets[0], objContent(t, client, buckets[0], "obj"))
	}
}
