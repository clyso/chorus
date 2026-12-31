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
	"encoding/xml"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/lifecycle"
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
	backupPhotoKey    = "trip/photo"

	backupLifecycle = `<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>tmp/</Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>`
	backupPolicy    = `{"Version":"2012-10-17","Statement":[]}`
	backupTopics    = `<ListTopicsResponse><ListTopicsResult><Topics><member><TopicArn>arn:aws:sns:::chorus-test</TopicArn></member></Topics></ListTopicsResult></ListTopicsResponse>`
	backupTopic     = `<GetTopicAttributesResponse><GetTopicAttributesResult><Attributes><entry><key>EndPoint</key><value>{"EndpointAddress":"http://localhost:1/webhook/main/s3-notifications"}</value></entry></Attributes></GetTopicAttributesResult></GetTopicAttributesResponse>`

	// Keep both chorus-v1 records fixed so the current writer cannot mask an incompatible reader.
	backupV1Source   = "photos-v1"
	backupV1Bucket   = "backup-v1"
	backupV1Key      = "example-only-key-32-bytes-long!!"
	backupV1Policy   = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::photos-v1/trip/*"}]}`
	backupV1Name     = "ch1.tl0NBb7orFgMto81xFphZV8H-1FHild0yL9AsJ2lbpQ/SoZqt6p0Dvxd-6FA3FThniZnYA2XfwLV8GNl9zXWHHc"
	backupV1Settings = "Q0hSQgECAEFsb2NhbC12MS5aZ3h0ck85RXV1RC8rNzdnMmV0UDVYNHRjcHlDRk1sZkUwUFd4bHhTTVpKR2xOQlZpclF6Qnc9PSj2Y4gbTiuKuxwibDZXc7rqVF872UaOevIlckchmPp88n+lTqXGME2/3UOvP3QIWmy4dDGKmaGWE1Bofas4X990CQ3FnfHapUZhLJDVJk4GIj+sV+Fq/bvyYSa53Avk5TsYULoBJgU1PsbKd6+KaoPv6eE8HqVXj7uuChBsIs1BFlIZi6xgqYQlFofggHEJiCoSypAvRN+NXaUxk0uZvv4WattmcO2UnBu+ln7mnyMRVqJqub5I9tnItuKwdupDvNr4R7LWiDwkZidoUS5py6t89WHFh+JP67bCepuDo1xCPcyM/j0L/jqguaXGZbHkwbDfzdIIpBDIxQkFzI1VC5LpA9lhIz1Rrm92wV9iIerQeD+4jVmhQcNSv1x24h0fLInbbeeBJO5W9t9A0GyxjBuBR3fE9Vz/HDnmHVDMh6Z91gb1ae1zOu/LLv70t0dUBc68+0C/8E7hA1yjC6YW42z+1uHtnjX8LtKv85wvvaXg3SYV6KfkpV6I3ufLA/7Kqhv04sn3cUpGcBu+W/SN6XhcAUfalcpTSVgk0Em+VoVHu3mW+aHxa2F9DY8MF/MlLSmoM6lBM2SHMnv66rCQ9/8uJVnm4jW+sXRHZl1NwjalGPog1LJRZ9za5VzqKdVaPavrC79XRgVYDt9esYBpwjZ+8kWLAw+Kp7ESmiitprGEdsN/n7f+uiYK75d0Q6IMaphdwS9j+O87Tu0rPlvYACWcx2QRWUH/Nb3xbk01H05lvfqq5/8+H8qxOCl/2dEK26Tv+tYenj/vloZdbwHWZIqXMucsJrGOF8O/OEm1zyayiczh2sNU1KHVdUVItlyYTzrqDm1kdxtNRwgF8Pm7eRPPO1mH+g0Rt2l6kTlYcPVCE5t2mR7jqHTzwAiYo+53kk0Y7D2I/dGfJr7yR/JCNB+C1w6h1LJeRzeXg9W2KUXozOq/+caNVIvDk6wQcqV1i/4UtdbEbVkbYuI1iAQORTVnA04E7Jfvybg+WjiFivfa/58="
	backupV1Photo    = "Q0hSQgGCAEFsb2NhbC12MS44Vit5cC9MM1VsVWQwWlZKeTlWM2JYRFNRMlNGd3k0aHlxRlFpNjBwdTZGcXU3bklhUXhWRnc9PSj4aJeF2VddWwdYOaxngOnQIq6MDn5Ou8EuSn96SK4OhznEmGJ+oG+ILxlf+5pU2RyAMNQm1qBTCwTKLXnyAQ7x6+y97vpeErM9jqD0QQpmUpz0WfY2LUcvZI515ESLMtlEQS8FlsZzxGHxhnrQ4lfGupulaKpAV6oQs2+Q8RrjOevJuVwNLf25nk2CUTiVVsQroJVM+rJGlXhLPf6G8qNG1BJ2SBqPTrVTbyqp4ancpojI7r+3a7y9lLHtthwIpmfNmftcR5Z0J+huetHeuxOVNoV4oEM0Rw5OpjtIubhMawJgdefR8GvtfpMZt/cC9sUVJMAoM/M24nGJ/bN0wIp9bl3V9mSokJghw9LqQT/BvzA7U8sYuOugE9rErBzaBMngA2EsulFbUvwAzV4C5IwOyJGk3PhS+GXtHAz6egFk6rjjFpPYE87XXtO+ZIXHjigLyiijp9DuqMVopYRrP+djyi+b"
)

// bucketAPI serves bucket lifecycle, policy and notifications, which the fake S3 does not have, and records writes to them.
type bucketAPI struct {
	writes    []string
	policy    []byte
	lifecycle []byte
	mu        sync.Mutex
	isLost    atomic.Bool
}

func (c *bucketAPI) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && req.URL.Path == "/" {
			res := backupTopics
			if req.FormValue("Action") == "GetTopicAttributes" {
				res = backupTopic
			}
			_, _ = w.Write([]byte(res))
			return
		}
		for name, body := range map[string]string{"lifecycle": backupLifecycle, "policy": backupPolicy, "notification": "<NotificationConfiguration/>"} {
			if !req.URL.Query().Has(name) {
				continue
			}
			switch {
			case req.Method == http.MethodPut:
				data, err := io.ReadAll(req.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}

				c.mu.Lock()
				defer c.mu.Unlock()
				c.writes = append(c.writes, name)

				switch name {
				case "policy":
					c.policy = data
				case "lifecycle":
					c.lifecycle = data
				}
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
	sourceSSE := &fakeBucketEncryption{configs: map[string]string{source: kmsBucketConfig}}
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
		app.WithStorageMiddleware("main", func(next http.Handler) http.Handler { return sourceAPI.Middleware(sourceSSE.Middleware(next)) }),
		app.WithStorageMiddleware("f1", func(next http.Handler) http.Handler { return backupAPI.Middleware(rejectVersioning.Middleware(next)) }))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(source), ToBucket: new(dest)}
	req := &pb.AddReplicationRequest{
		Id:   id,
		Opts: &pb.ReplicationOpts{Lifecycle: new(true), Policy: new(true), Versioning: new(true), Sse: pb.SSEMode_SSE_MODE_COPY.Enum()},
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
	r.Contains(saved, "sse", "default encryption is saved although the backup storage rejected it")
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
	sourceSSE.loseBucket(source)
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
	sourceSSE.checkRestored(t, source)
	versioning, err := e.MainClient.GetBucketVersioning(ctx, source)
	r.NoError(err)
	r.True(versioning.Enabled())
	_, err = e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)
	r.Equal(saved["sse"], settings()["sse"])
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
	var registering atomic.Bool
	var isBlocked atomic.Bool
	isBlocked.Store(true)
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("f1", func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Query().Has("location") {
				_, _ = io.WriteString(w, "<LocationConstraint>eu-west-1</LocationConstraint>")
				return
			}
			if registering.Load() && (req.URL.Path == "/not-a-backup/"+backupSettingsKey ||
				req.URL.Query().Has("versionId") || !strings.Contains(req.Header.Get("Authorization"), "/eu-west-1/s3/")) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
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
	r.NoError(e.F1Client.MakeBucket(ctx, buckets[0], mclient.MakeBucketOptions{}))
	r.NoError(e.F1Client.EnableVersioning(ctx, buckets[0]))
	req := &pb.AddReplicationRequest{
		Id:   id,
		Opts: &pb.ReplicationOpts{Tagging: new(true)},
		Mode: pb.ReplicationMode_MODE_BACKUP,
	}
	settings, err := base64.StdEncoding.DecodeString(backupV1Settings)
	r.NoError(err)
	putObj(t, e.F1Client, buckets[0], backupSettingsKey, string(settings))
	_, err = e.PolicyClient.AddReplication(ctx, req)
	r.Equal(codes.InvalidArgument, status.Code(err))
	r.ErrorContains(err, "saved bucket settings are encrypted or invalid")

	putObj(t, e.F1Client, buckets[0], backupSettingsKey, "{}")
	registering.Store(true)
	_, err = e.PolicyClient.AddReplication(ctx, req)
	registering.Store(false)
	r.NoError(err, "read current settings in the backup region only for buckets matching the source")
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

func TestBackup_Encrypted(t *testing.T) {
	r := require.New(t)
	conf, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)

	conf.Storage.DynamicCredentials.MasterPassword = "test-master-password"
	conf.Worker.CustomMaxRetry = new(2)

	sourceAPI := &bucketAPI{}
	backupAPI := &bucketAPI{}
	sourceSSE := &fakeBucketEncryption{configs: map[string]string{}}
	backupSSE := &fakeBucketEncryption{configs: map[string]string{}}
	rejectTags := &app.FailResponses{
		Match:  func(r *http.Request) bool { return r.URL.Query().Has("tagging") },
		Code:   "NotImplemented",
		Status: http.StatusNotImplemented,
		Count:  math.MaxInt32,
	}

	e := app.SetupEmbedded(t, conf, proxyConf,
		app.WithStorageMiddleware("main", func(next http.Handler) http.Handler { return sourceAPI.Middleware(sourceSSE.Middleware(next)) }),
		app.WithStorageMiddleware("f1", func(next http.Handler) http.Handler {
			return backupAPI.Middleware(rejectTags.Middleware(backupSSE.Middleware(next)))
		}))

	backupRequest := func(source, dest, key string, obfuscate bool) *pb.AddReplicationRequest {
		return &pb.AddReplicationRequest{
			Id: &pb.ReplicationID{
				User:        user,
				FromStorage: "main",
				ToStorage:   "f1",
				FromBucket:  &source,
				ToBucket:    &dest,
			},
			Mode: pb.ReplicationMode_MODE_BACKUP,
			Opts: &pb.ReplicationOpts{
				EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum(),
				KeyMaterial:    &key,
				ObfuscateNames: &obfuscate,
				Versioning:     new(false),
				Tagging:        new(true),
				Lifecycle:      new(true),
				Policy:         new(true),
				Sse:            pb.SSEMode_SSE_MODE_ALWAYS.Enum(),
			},
		}
	}

	t.Run("restore-v1", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		t.Log("Recover using only the backup and its key")
		sourceAPI.isLost.Store(true)
		defer sourceAPI.isLost.Store(false)

		settings, err := base64.StdEncoding.DecodeString(backupV1Settings)
		r.NoError(err)
		photo, err := base64.StdEncoding.DecodeString(backupV1Photo)
		r.NoError(err)

		r.NoError(e.F1Client.MakeBucket(ctx, backupV1Bucket, mclient.MakeBucketOptions{}))
		putObj(t, e.F1Client, backupV1Bucket, backupSettingsKey, string(settings))
		putObj(t, e.F1Client, backupV1Bucket, backupV1Name, string(photo))

		req := backupRequest(backupV1Source, backupV1Bucket, backupV1Key, true)
		_, err = e.PolicyClient.AddReplication(ctx, req)
		r.NoError(err)
		repl := waitInitDone(t, e, req.Id)
		r.Zero(repl.InitListFailed + repl.InitObjFailed)

		_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: req.Id})
		r.NoError(err)
		repl = waitInitDone(t, e, req.Id)
		r.Zero(repl.InitListFailed + repl.InitObjFailed)

		objects, err := listObjects(e.MainClient, backupV1Source, "")
		r.NoError(err)
		r.Equal([]string{backupPhotoKey}, objects)
		r.Equal("first photo", objContent(t, e.MainClient, backupV1Source, backupPhotoKey))

		info, err := e.MainClient.StatObject(ctx, backupV1Source, backupPhotoKey, mclient.StatObjectOptions{})
		r.NoError(err)
		r.Equal("image/jpeg", info.ContentType)
		r.Equal("summer", info.UserMetadata["Album"])

		got, err := e.MainClient.GetObjectTagging(ctx, backupV1Source, backupPhotoKey, mclient.GetObjectTaggingOptions{})
		r.NoError(err)
		r.Equal(map[string]string{"category": "travel"}, got.ToMap())

		r.True(string(settings) == objContent(t, e.F1Client, backupV1Bucket, backupSettingsKey), "restore changed the saved settings")
		r.True(string(photo) == objContent(t, e.F1Client, backupV1Bucket, backupV1Name), "restore changed the saved photo")

		r.Empty(sourceSSE.config(backupV1Source), "settings saved without default encryption do not add it")
		sourceAPI.mu.Lock()
		defer sourceAPI.mu.Unlock()
		r.JSONEq(backupV1Policy, string(sourceAPI.policy))

		var config lifecycle.Configuration
		r.NoError(xml.Unmarshal(sourceAPI.lifecycle, &config))
		r.Len(config.Rules, 1)

		rule := config.Rules[0]
		r.Equal("expire-drafts", rule.ID)
		r.Equal("Enabled", rule.Status)
		r.Equal("drafts/", rule.RuleFilter.Prefix)
		r.EqualValues(30, rule.Expiration.Days)
	})

	for _, obfuscate := range []bool{
		false,
		true,
	} {
		names := "visible"
		if obfuscate {
			names = "hidden"
		}

		t.Run(names, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			source := "photos-" + names
			dest := "backup-" + names
			r.NoError(e.MainClient.MakeBucket(ctx, source, mclient.MakeBucketOptions{}))
			putObj(t, e.MainClient, source, backupPhotoKey, "original photo")
			sourceSSE.setConfig(source, kmsBucketConfig)

			req := backupRequest(source, dest, "backup test passphrase", obfuscate)
			req.Opts.KeyKind = pb.KeyKind_KEY_KIND_SEED.Enum()
			id := req.Id
			_, err := e.PolicyClient.AddReplication(ctx, req)
			r.NoError(err)
			repl := waitInitDone(t, e, id)
			r.Zero(repl.InitListFailed + repl.InitObjFailed)

			objects, err := listObjects(e.F1Client, dest, "")
			r.NoError(err)
			r.Len(objects, 2)
			r.Contains(objects, backupSettingsKey)

			settings := objContent(t, e.F1Client, dest, backupSettingsKey)
			r.True(strings.HasPrefix(settings, "CHRB\x01"), "the settings must be encrypted")
			r.NotContains(settings, "expire")
			r.NotContains(settings, "key-1")
			r.Contains(backupSSE.config(dest), "AES256")
			r.Empty(backupAPI.written())

			key := objects[0]
			if key == backupSettingsKey {
				key = objects[1]
			}
			if obfuscate {
				r.Regexp(`^ch1\.[a-zA-Z0-9_-]{43}/[a-zA-Z0-9_-]{43}$`, key)
			} else {
				r.Equal(backupPhotoKey, key)
			}

			data := objContent(t, e.F1Client, dest, key)
			r.True(strings.HasPrefix(data, "CHRB\x01"))
			r.NotContains(data, "original photo")

			t.Log("Reopen the backup with the original passphrase")
			_, err = e.PolicyClient.DeleteReplication(ctx, id)
			r.NoError(err)
			_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
				Id:   id,
				Mode: pb.ReplicationMode_MODE_BACKUP,
			})
			r.Equal(codes.InvalidArgument, status.Code(err), "a plain writer cannot reuse an encrypted backup")

			wrong := proto.CloneOf(req)
			wrong.Opts.KeyMaterial = new("another passphrase")
			_, err = e.PolicyClient.AddReplication(ctx, wrong)
			r.Equal(codes.InvalidArgument, status.Code(err))

			_, err = e.PolicyClient.AddReplication(ctx, req)
			r.NoError(err)
			repl = waitInitDone(t, e, id)
			r.Zero(repl.InitListFailed + repl.InitObjFailed)

			r.True(data == objContent(t, e.F1Client, dest, key), "a new policy reuses a record with the previous salt")

			t.Log("Update tags on a backup storage without tag support")
			tag, err := tags.NewTags(map[string]string{"category": "private-tag"}, true)
			r.NoError(err)
			r.NoError(e.ProxyClient.PutObjectTagging(ctx, source, backupPhotoKey, tag, mclient.PutObjectTaggingOptions{}))
			waitEventsDone(t, e, id, 1)
			data = objContent(t, e.F1Client, dest, key)
			r.True(strings.HasPrefix(data, "CHRB\x01"))
			r.NotContains(data, "private-tag")

			objects, err = listObjects(e.F1Client, dest, "")
			r.NoError(err)
			r.ElementsMatch([]string{
				backupSettingsKey,
				key,
			}, objects)

			t.Log("Reject incomplete settings before replacing source data")
			putObj(t, e.MainClient, source, backupPhotoKey, "changed locally")
			putObj(t, e.F1Client, dest, backupSettingsKey, settings[:len(settings)-1])
			_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{
				Id:    id,
				Force: true,
			})
			r.Equal(codes.InvalidArgument, status.Code(err))

			repl, err = e.PolicyClient.GetReplication(ctx, id)
			r.NoError(err)
			r.Equal(pb.ReplicationMode_MODE_BACKUP, repl.Mode)
			r.Equal("changed locally", objContent(t, e.MainClient, source, backupPhotoKey))

			t.Log("Restore the object, tags and bucket settings")
			putObj(t, e.F1Client, dest, backupSettingsKey, settings)
			sourceSSE.loseBucket(source)
			before := len(sourceAPI.written())
			_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id})
			r.NoError(err)
			repl = waitInitDone(t, e, id)
			r.Zero(repl.InitListFailed + repl.InitObjFailed)
			sourceSSE.checkRestored(t, source)
			r.Equal("original photo", objContent(t, e.MainClient, source, backupPhotoKey))
			got, err := e.MainClient.GetObjectTagging(ctx, source, backupPhotoKey, mclient.GetObjectTaggingOptions{})
			r.NoError(err)
			r.Equal(tag.ToMap(), got.ToMap())
			r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT, repl.GetEncryptionMode())
			r.Contains(sourceAPI.written()[before:], "lifecycle")
			r.Contains(sourceAPI.written()[before:], "policy")

			t.Log("Resume the backup without rewriting unchanged objects")
			_, err = e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
			r.NoError(err)
			repl = waitInitDone(t, e, id)
			r.Zero(repl.InitListFailed + repl.InitObjFailed)
			r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT, repl.GetEncryptionMode())
			r.True(settings == objContent(t, e.F1Client, dest, backupSettingsKey), "end-restore keeps unchanged settings")
			r.True(data == objContent(t, e.F1Client, dest, key), "end-restore keeps an unchanged backup")
		})
	}
}
