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
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func putObj(t *testing.T, c *mclient.Client, bucket, name, content string) {
	t.Helper()
	_, err := c.PutObject(t.Context(), bucket, name, strings.NewReader(content), int64(len(content)), mclient.PutObjectOptions{})
	require.NoError(t, err)
}

func objContent(t *testing.T, c *mclient.Client, bucket, name string) string {
	t.Helper()
	obj, err := c.GetObject(t.Context(), bucket, name, mclient.GetObjectOptions{})
	require.NoError(t, err)
	defer obj.Close()
	data, err := io.ReadAll(obj)
	require.NoError(t, err, "read %s/%s", bucket, name)
	return string(data)
}

func requireBucketsEqual(t *testing.T, e app.EmbeddedEnv, bucket string) {
	t.Helper()
	r := require.New(t)
	src, err := listObjects(e.MainClient, bucket, "")
	r.NoError(err)
	dst, err := listObjects(e.F1Client, bucket, "")
	r.NoError(err)
	r.ElementsMatch(src, dst, "bucket %s", bucket)
	for _, name := range src {
		r.Equal(objContent(t, e.MainClient, bucket, name), objContent(t, e.F1Client, bucket, name), "object %s/%s", bucket, name)
	}
}

func waitInitDone(t *testing.T, e app.EmbeddedEnv, id *pb.ReplicationID) *pb.Replication {
	t.Helper()
	var repl *pb.Replication
	require.Eventually(t, func() bool {
		var err error
		repl, err = e.PolicyClient.GetReplication(t.Context(), id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryShort, "initial replication must be done")
	return repl
}

func objectVersions(t *testing.T, c *mclient.Client, bucket, obj string) []string {
	t.Helper()
	var res []string
	for o := range c.ListObjects(t.Context(), bucket, mclient.ListObjectsOptions{Prefix: obj, WithVersions: true}) {
		require.NoError(t, o.Err)
		res = append(res, o.VersionID)
	}
	return res
}

func Test_Restart_Bucket_Replication(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	tstCtx := t.Context()

	bucket := "restart"
	r := require.New(t)
	err := e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{Region: "us-east"})
	r.NoError(err)
	ok, err := e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.True(ok)
	ok, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(ok)
	ok, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(ok)

	// add initial objects
	obj1 := getTestObj("obj1", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj2 := getTestObj("obj2", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj2.bucket, obj2.name, bytes.NewReader(obj2.data), int64(len(obj2.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	// start replication
	id := &pb.ReplicationID{
		User:        user,
		FromStorage: "main",
		ToStorage:   "f1",
		FromBucket:  &bucket,
		ToBucket:    &bucket,
	}
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: id,
	})
	r.NoError(err)

	reps, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(reps.Replications, 1)
	r.True(proto.Equal(id, reps.Replications[0].Id))

	r.Eventually(func() bool {
		reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		if len(reps.Replications) != 1 {
			return false
		}
		return reps.Replications[0].InitObjDone > 0
	}, e.WaitShort, e.RetryShort)

	// add live event
	obj3 := getTestObj("obj3", bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj3.bucket, obj3.name, bytes.NewReader(obj3.data), int64(len(obj3.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	// wait replication to be done
	r.Eventually(func() bool {
		reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		if len(reps.Replications) != 1 {
			return false
		}
		return reps.Replications[0].IsInitDone && reps.Replications[0].Events > 0 && reps.Replications[0].Events == reps.Replications[0].EventsDone
	}, e.WaitShort, e.RetryShort)

	diff := replicationDiff(t, e, id)
	r.True(diff.IsMatch)
	r.Empty(diff.Differ)
	r.Empty(diff.MissFrom)
	r.Empty(diff.MissTo)

	// delete replication
	_, err = e.PolicyClient.DeleteReplication(tstCtx, id)
	r.NoError(err)

	// delete dest bucket
	r.NoError(rmBucket(e.F1Client, bucket))

	diff = replicationDiff(t, e, id)
	r.False(diff.IsMatch)

	reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Empty(reps.Replications)

	// restart replication
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: id,
	})
	r.NoError(err)

	reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(reps.Replications, 1)

	// wait replication to be done
	r.Eventually(func() bool {
		reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		if len(reps.Replications) != 1 {
			return false
		}
		stat := reps.Replications[0]
		return stat.IsInitDone && stat.Events == stat.EventsDone
	}, e.WaitShort, e.RetryShort)

	// check that sync was correct
	diff = replicationDiff(t, e, id)
	r.True(diff.IsMatch)
	r.Empty(diff.Differ)
	r.Empty(diff.MissFrom)
	r.Empty(diff.MissTo)
}

func Test_Restart_User_Replication(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	tstCtx := t.Context()

	buckets := []string{"restart1", "restart2"}
	r := require.New(t)
	for _, bucket := range buckets {
		err := e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{Region: "us-east"})
		r.NoError(err)
		ok, err := e.MainClient.BucketExists(tstCtx, bucket)
		r.NoError(err)
		r.True(ok)
		ok, err = e.F1Client.BucketExists(tstCtx, bucket)
		r.NoError(err)
		r.False(ok)
		ok, err = e.F2Client.BucketExists(tstCtx, bucket)
		r.NoError(err)
		r.False(ok)

		// add initial objects
		obj1 := getTestObj("obj1", bucket)
		_, err = e.MainClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
		r.NoError(err)
		obj2 := getTestObj("obj2", bucket)
		_, err = e.MainClient.PutObject(tstCtx, obj2.bucket, obj2.name, bytes.NewReader(obj2.data), int64(len(obj2.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
		r.NoError(err)
	}
	// start replication
	id := &pb.ReplicationID{
		User:        user,
		FromStorage: "main",
		ToStorage:   "f1",
		FromBucket:  nil,
		ToBucket:    nil,
	}
	_, err := e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: id,
	})
	r.NoError(err)

	reps, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(reps.Replications, 1)
	r.True(proto.Equal(id, reps.Replications[0].Id))

	r.Eventually(func() bool {
		reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		if len(reps.Replications) != 1 {
			return false
		}
		return reps.Replications[0].InitObjDone > 0
	}, e.WaitLong, e.RetryShort)

	// add live event
	for _, bucket := range buckets {
		obj3 := getTestObj("obj3", bucket)
		_, err = e.ProxyClient.PutObject(tstCtx, obj3.bucket, obj3.name, bytes.NewReader(obj3.data), int64(len(obj3.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
		r.NoError(err)
	}

	// wait replication to be done
	r.Eventually(func() bool {
		reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		if len(reps.Replications) != 1 {
			return false
		}
		return reps.Replications[0].IsInitDone && reps.Replications[0].Events > 0 && reps.Replications[0].Events == reps.Replications[0].EventsDone
	}, e.WaitLong, e.RetryShort)

	for _, bucket := range buckets {
		buckID := proto.Clone(id).(*pb.ReplicationID)
		buckID.FromBucket = &bucket
		buckID.ToBucket = &bucket
		diff := replicationDiff(t, e, buckID)
		r.True(diff.IsMatch)
		r.Empty(diff.Differ)
		r.Empty(diff.MissFrom)
		r.Empty(diff.MissTo)
	}

	// delete replication
	_, err = e.PolicyClient.DeleteReplication(tstCtx, id)
	r.NoError(err)

	// delete dest bucket
	for _, bucket := range buckets {
		r.NoError(rmBucket(e.F1Client, bucket))
	}

	for _, bucket := range buckets {
		buckID := proto.Clone(id).(*pb.ReplicationID)
		buckID.FromBucket = &bucket
		buckID.ToBucket = &bucket
		diff := replicationDiff(t, e, buckID)
		r.False(diff.IsMatch)
	}

	reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Empty(reps.Replications)

	// restart replication
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: id,
	})
	r.NoError(err)

	reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(reps.Replications, 1)

	// wait replication to be done
	r.Eventually(func() bool {
		reps, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		if len(reps.Replications) != 1 {
			return false
		}
		stat := reps.Replications[0]
		return stat.IsInitDone && stat.Events == stat.EventsDone
	}, e.WaitLong, e.RetryShort)

	// check that sync was correct
	for _, bucket := range buckets {
		buckID := proto.Clone(id).(*pb.ReplicationID)
		buckID.FromBucket = &bucket
		buckID.ToBucket = &bucket
		diff := replicationDiff(t, e, buckID)
		r.True(diff.IsMatch)
		r.Empty(diff.Differ)
		r.Empty(diff.MissFrom)
		r.Empty(diff.MissTo)
	}
}

func TestRestartReplication_BucketAfterInitDone(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const bucket = "restart-done"
	fillBucket(t, e.MainClient, bucket, 3, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)
	putObj(t, e.ProxyClient, bucket, "event", "event")
	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.Events == 1 && repl.EventsDone == 1
	}, e.WaitLong, e.RetryShort)
	r.Equal(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime(), "replication that was never restarted has no restart time")
	r.EqualValues(3, repl.InitObjListed)

	putObj(t, e.MainClient, bucket, "obj-000000", "changed on source")
	putObj(t, e.MainClient, bucket, "added", "added on source")
	putObj(t, e.F1Client, bucket, "obj-000001", "changed on destination")
	putObj(t, e.F1Client, bucket, "event", "changed on destination")
	r.NoError(e.F1Client.RemoveObject(ctx, bucket, "obj-000002", mclient.RemoveObjectOptions{}))

	beforeRestart := time.Now()
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	repl, err = e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.False(repl.IsInitDone, "restarted initial replication is not done")
	r.NotEqual(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
	r.WithinRange(repl.InitStartedAt.AsTime(), beforeRestart.Add(-time.Second), time.Now().Add(time.Second))

	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone && repl.InitObjListed == 3+5
	}, e.WaitLong, e.RetryShort, "all source objects must be listed again")
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	requireBucketsEqual(t, e, bucket)
	r.False(repl.IsPaused)
}

func TestRestartReplication_UserAfterInitDone(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const bucket, laterBucket = "restart-user", "restart-later"
	fillBucket(t, e.MainClient, bucket, 2, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)

	r.NoError(e.MainClient.MakeBucket(ctx, laterBucket, mclient.MakeBucketOptions{}))
	putObj(t, e.MainClient, laterBucket, "obj", "later")
	putObj(t, e.MainClient, bucket, "obj-000000", "changed on source")

	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	repl := waitInitDone(t, e, id)
	r.NotEqual(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
	for _, b := range []string{bucket, laterBucket} {
		requireBucketsEqual(t, e, b)
	}
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	r.Equal(repl.InitObjListed, repl.InitObjDone)

	putObj(t, e.ProxyClient, laterBucket, "event", "event")
	r.Eventually(func() bool {
		return countObjs(e.F1Client, laterBucket) == 2
	}, e.WaitLong, e.RetryShort, "events are replicated after restart")
}

func TestRestartReplication_WhileListing(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()

	const n = 3000
	const bucket = "restart-listing"
	fillBucket(t, e.MainClient, bucket, n, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
	listQ := tasks.InitMigrationListQueue(uid)
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	r.Eventually(func() bool { return queueState(t, insp, listQ).active == 1 }, e.WaitLong, time.Millisecond)
	restart := func() {
		t.Helper()
		_, err := e.PolicyClient.RestartReplication(ctx, id)
		r.NoError(err)
		r.False(queueState(t, insp, listQ).paused, "restart must not pause the list queue")
	}
	restart()

	const first = "obj-000000"
	r.Eventually(func() bool {
		_, err := e.F1Client.StatObject(ctx, bucket, first, mclient.StatObjectOptions{})
		return err == nil
	}, e.WaitLong, time.Millisecond)
	// already copied: only a listing that starts over copies the change
	putObj(t, e.MainClient, bucket, first, "changed on source")
	t.Logf("list tasks active at second restart: %d", queueState(t, insp, listQ).active)
	restart()
	restart()

	repl := waitInitDone(t, e, id)
	r.Equal(n, countObjs(e.F1Client, bucket))
	r.Equal("changed on source", objContent(t, e.F1Client, bucket, first))
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.GreaterOrEqual(repl.InitObjListed, int64(n))
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	r.False(repl.IsPaused)
}

func TestRestartReplication_Rejected(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	unknown := "unknown"
	_, err := e.PolicyClient.RestartReplication(ctx, &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: &unknown, ToBucket: &unknown})
	r.Equal(codes.NotFound, status.Code(err), "unknown replication")
	r.Equal("NotFound: replication "+user+":main:unknown->f1:unknown not found", status.Convert(err).Message(), "error message names the replication")
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, e.UrlHttpApi+"/replication/restart",
		strings.NewReader(`{"user":"`+user+`","fromStorage":"main","toStorage":"f1"}`))
	r.NoError(err)
	resp, err := http.DefaultClient.Do(req)
	r.NoError(err)
	var body struct{ Message string }
	r.NoError(json.NewDecoder(resp.Body).Decode(&body))
	r.NoError(resp.Body.Close())
	r.Equal(http.StatusNotFound, resp.StatusCode, "unknown replication over REST")
	r.Equal("NotFound: replication "+user+":main->f1 not found", body.Message, "REST error message names the replication")

	const paused, archived = "paused", "archived"
	ids := map[string]*pb.ReplicationID{}
	for _, b := range []string{paused, archived} {
		r.NoError(e.MainClient.MakeBucket(ctx, b, mclient.MakeBucketOptions{}))
		ids[b] = &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(b), ToBucket: new(b)}
		_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: ids[b]})
		r.NoError(err)
		waitInitDone(t, e, ids[b])
	}

	_, err = e.PolicyClient.PauseReplication(ctx, ids[paused])
	r.NoError(err)
	_, err = e.PolicyClient.RestartReplication(ctx, ids[paused])
	r.Equal(codes.InvalidArgument, status.Code(err), "paused replication")
	r.Contains(status.Convert(err).Message(), "resume it first", "error message tells why restart is rejected")
	repl, err := e.PolicyClient.GetReplication(ctx, ids[paused])
	r.NoError(err)
	r.True(repl.IsPaused, "rejected restart keeps replication paused")
	r.Equal(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
	_, err = e.PolicyClient.ResumeReplication(ctx, ids[paused])
	r.NoError(err)
	_, err = e.PolicyClient.RestartReplication(ctx, ids[paused])
	r.NoError(err, "resumed replication can be restarted")

	_, err = e.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{ReplicationId: ids[archived], MultipartTtl: durationpb.New(time.Minute)})
	r.NoError(err)
	_, err = e.PolicyClient.RestartReplication(ctx, ids[archived])
	r.Equal(codes.InvalidArgument, status.Code(err), "archived replication")
}

func TestRestartReplication_CustomDestinationBucketDeleted(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const src, dst = "restart-src", "restart-dst"
	fillBucket(t, e.MainClient, src, 3, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(src), ToBucket: new(dst)}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)
	r.NoError(rmBucket(e.F1Client, dst))

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, e.UrlHttpApi+"/replication/restart",
		strings.NewReader(`{"user":"`+user+`","fromStorage":"main","toStorage":"f1","fromBucket":"`+src+`","toBucket":"`+dst+`"}`))
	r.NoError(err)
	resp, err := http.DefaultClient.Do(req)
	r.NoError(err)
	r.NoError(resp.Body.Close())
	r.Equal(http.StatusOK, resp.StatusCode, "restart over REST")

	repl := waitInitDone(t, e, id)
	r.NotEqual(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
	r.Equal(3, countObjs(e.F1Client, dst), "deleted destination bucket must be created again with all objects")
	for _, name := range []string{"obj-000000", "obj-000001", "obj-000002"} {
		r.Equal(objContent(t, e.MainClient, src, name), objContent(t, e.F1Client, dst, name), "object %s", name)
	}
	exists, err := e.F1Client.BucketExists(ctx, src)
	r.NoError(err)
	r.False(exists, "source bucket name must not be created on the destination")
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.EqualValues(6, repl.InitObjListed)
}

func TestRestartReplication_OtherReplicationsUntouched(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()
	appDB := util.NewRedis(workerConf.Redis, workerConf.Redis.MetaDB)
	t.Cleanup(func() { r.NoError(appDB.Close()) })
	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	objListStore := store.NewMigrationObjectListStateStore(appDB)
	bucketListStore := store.NewMigrationBucketListStateStore(appDB)
	queueSvc := tasks.NewQueueService(e.TaskClient, insp)

	const b1, b2 = "restart-b1", "restart-b2"
	fillBucket(t, e.MainClient, b1, 3, 64)
	fillBucket(t, e.MainClient, b2, 3, 64)
	type repl struct {
		id  *pb.ReplicationID
		uid entity.UniversalReplicationID
	}
	newRepl := func(bucket, to string) repl {
		return repl{
			id:  &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: to, FromBucket: new(bucket), ToBucket: new(bucket)},
			uid: entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, to, bucket)),
		}
	}
	restarted := newRepl(b1, "f1")
	others := []repl{newRepl(b1, "f2"), newRepl(b2, "f1")}
	for _, rp := range append(others, restarted) {
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: rp.id})
		r.NoError(err)
		waitInitDone(t, e, rp.id)
	}

	before := map[string]*pb.Replication{}
	for _, o := range others {
		_, err := e.PolicyClient.PauseReplication(ctx, o.id)
		r.NoError(err)
		generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, o.uid)
		r.NoError(err)
		listTask := tasks.MigrateBucketListObjectsPayload{Bucket: *o.id.FromBucket}
		listTask.SetReplicationID(o.uid, generation)
		r.NoError(queueSvc.EnqueueTask(ctx, listTask))
		r.NoError(objListStore.Set(ctx, entity.NewMigrationObjectIDFromUniversalReplicationID(o.uid, *o.id.FromBucket, ""), "obj-000000"))
		r.NoError(bucketListStore.Set(ctx, entity.NewMigrationBucketIDFromUniversalReplicationID(o.uid), *o.id.FromBucket))
		before[o.uid.AsString()], err = e.PolicyClient.GetReplication(ctx, o.id)
		r.NoError(err)
	}
	for _, q := range []string{tasks.InitMigrationCopyQueue(restarted.uid), tasks.EventMigrationQueue(restarted.uid)} {
		_, err := e.TaskClient.EnqueueContext(ctx, asynq.NewTask("probe", nil), asynq.Queue(q), asynq.TaskID("probe"), asynq.ProcessIn(time.Hour))
		r.NoError(err)
	}

	_, err := e.PolicyClient.RestartReplication(ctx, restarted.id)
	r.NoError(err)

	for _, q := range []string{tasks.InitMigrationCopyQueue(restarted.uid), tasks.EventMigrationQueue(restarted.uid)} {
		_, err := insp.GetTaskInfo(q, "probe")
		r.NoError(err, "restart must keep tasks of queue %s", q)
		r.NoError(insp.DeleteTask(q, "probe"))
	}
	for _, o := range others {
		listQ := tasks.InitMigrationListQueue(o.uid)
		st := queueState(t, insp, listQ)
		r.Equal(1, st.pending, "list task of %s must stay", o.uid.AsString())
		r.True(st.paused)
		last, err := objListStore.Get(ctx, entity.NewMigrationObjectIDFromUniversalReplicationID(o.uid, *o.id.FromBucket, ""))
		r.NoError(err, "object list checkpoint of %s must stay", o.uid.AsString())
		r.Equal("obj-000000", last)
		_, err = bucketListStore.Get(ctx, entity.NewMigrationBucketIDFromUniversalReplicationID(o.uid))
		r.NoError(err, "bucket list checkpoint of %s must stay", o.uid.AsString())
		after, err := e.PolicyClient.GetReplication(ctx, o.id)
		r.NoError(err)
		r.Equal(after.CreatedAt.AsTime(), after.InitStartedAt.AsTime())
		r.Equal(before[o.uid.AsString()].String(), after.String(), "status of %s must not change", o.uid.AsString())
	}

	waitInitDone(t, e, restarted.id)
	for _, o := range others {
		_, err := e.PolicyClient.ResumeReplication(ctx, o.id)
		r.NoError(err)
		waitInitDone(t, e, o.id)
	}
	requireBucketsEqual(t, e, b1)
	requireBucketsEqual(t, e, b2)
}

func TestRestartReplication_RedisFailure(t *testing.T) {
	const bucket = "restart-redis-fail"
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
	listQ := tasks.InitMigrationListQueue(uid)
	isEval := func(cmd string) bool { return cmd == "EVALSHA" || cmd == "EVAL" }
	tests := []struct {
		fail func(cmd string, args []string) bool
		name string
	}{
		{
			name: "restart time",
			// all writes of the transaction: Redis aborts it when it rejects one of them, miniredis does not
			fail: func(cmd string, args []string) bool {
				return (isEval(cmd) || slices.Contains([]string{"HDEL", "RPUSH", "LTRIM"}, cmd)) && slices.ContainsFunc(args, func(arg string) bool {
					return strings.HasPrefix(arg, "p:repl_status_bucket:") || strings.HasPrefix(arg, "p:repl_init_bucket_history:")
				})
			},
		},
		{
			name: "list task removal",
			fail: func(cmd string, args []string) bool {
				return isEval(cmd) && len(args) > 2 && args[1] == "1" && args[2] == "asynq:{"+listQ+"}:pending"
			},
		},
		{
			name: "list checkpoint removal",
			fail: func(cmd string, args []string) bool {
				return isEval(cmd) && len(args) > 2 && strings.HasPrefix(args[2], "m:objectlist:"+uid.AsString())
			},
		},
		{
			name: "root task enqueue",
			fail: func(cmd string, args []string) bool {
				return isEval(cmd) && len(args) > 2 && args[1] == "3" && strings.HasPrefix(args[2], "asynq:{"+listQ+"}:t:")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			e := app.SetupEmbedded(t, workerConf, proxyConf)
			if e.Redis == nil {
				t.Skip("requires miniredis")
			}
			insp := newInspector(t)
			ctx := t.Context()

			const n = 1000
			fillBucket(t, e.MainClient, bucket, n, 64)
			id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
			_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
			r.NoError(err)
			r.Eventually(func() bool { return queueState(t, insp, listQ).active == 1 }, e.WaitLong, time.Millisecond)

			var failed atomic.Bool
			e.Redis.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
				if tt.fail(strings.ToUpper(cmd), args) {
					failed.Store(true)
					c.WriteError("LOADING Redis is loading the dataset in memory")
					return true
				}
				return false
			})
			_, err = e.PolicyClient.RestartReplication(ctx, id)
			e.Redis.Server().SetPreHook(nil)
			r.True(failed.Load(), "restart must reach the failing step")
			r.Error(err, "restart must fail while Redis is failing")

			repl, err := e.PolicyClient.GetReplication(ctx, id)
			r.NoError(err)
			r.False(repl.IsPaused, "failed restart must not pause the replication")
			r.Equal(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
			r.Empty(repl.InitHistory)
			r.False(queueState(t, insp, listQ).paused)

			_, err = e.PolicyClient.RestartReplication(ctx, id)
			r.NoError(err, "retried restart must succeed")
			repl = waitInitDone(t, e, id)
			r.NotEqual(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
			r.Len(repl.InitHistory, 1)
			r.Equal(n, countObjs(e.F1Client, bucket))
			r.Equal(repl.InitObjListed, repl.InitObjDone)
			r.Zero(repl.InitObjFailed + repl.InitListFailed)
		})
	}
}

// retryRejected repeats an API call while the replication is locked by another call or paused.
func retryRejected(e app.EmbeddedEnv, call func() error) error {
	deadline := time.Now().Add(e.WaitLong)
	for {
		err := call()
		code := status.Code(err)
		if (code != codes.ResourceExhausted && code != codes.InvalidArgument) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(e.RetryShort)
	}
}

func TestRestartReplication_ConcurrentWithPauseEventsAndDelete(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	ctx := t.Context()

	const n, events = 1000, 20
	const bucket = "restart-concurrent"
	fillBucket(t, e.MainClient, bucket, n, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool { return queueState(t, insp, tasks.InitMigrationListQueue(uid)).active == 1 }, e.WaitLong, time.Millisecond)

	restart := func() error {
		_, err := e.PolicyClient.RestartReplication(ctx, id)
		return err
	}
	var wg sync.WaitGroup
	restartErrs := make(chan error, 5)
	for range 5 {
		wg.Go(func() { restartErrs <- retryRejected(e, restart) })
	}
	var putErr, pauseErr, resumeErr error
	wg.Go(func() {
		for i := range events {
			name := fmt.Sprintf("event-%d", i)
			if _, putErr = e.ProxyClient.PutObject(ctx, bucket, name, strings.NewReader(name), int64(len(name)), mclient.PutObjectOptions{}); putErr != nil {
				return
			}
		}
	})
	wg.Go(func() {
		pauseErr = retryRejected(e, func() error {
			_, err := e.PolicyClient.PauseReplication(ctx, id)
			return err
		})
		resumeErr = retryRejected(e, func() error {
			_, err := e.PolicyClient.ResumeReplication(ctx, id)
			return err
		})
	})
	wg.Wait()
	r.NoError(putErr)
	r.NoError(pauseErr)
	r.NoError(resumeErr)
	close(restartErrs)
	for err := range restartErrs {
		r.NoError(err, "restart may only be rejected while the replication is locked or paused")
	}

	repl := waitInitDone(t, e, id)
	r.False(repl.IsPaused)
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.Events == events && repl.EventsDone == events
	}, e.WaitLong, e.RetryShort, "events must be replicated")
	r.Equal(n+events, countObjs(e.F1Client, bucket))
	requireBucketsEqual(t, e, bucket)
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.Zero(repl.InitObjFailed + repl.InitListFailed + repl.EventsFailed)

	var restartErr, deleteErr error
	wg.Go(func() { restartErr = retryRejected(e, restart) })
	wg.Go(func() {
		deleteErr = retryRejected(e, func() error {
			_, err := e.PolicyClient.DeleteReplication(ctx, id)
			return err
		})
	})
	wg.Wait()
	r.NoError(deleteErr)
	if restartErr != nil {
		r.Equal(codes.NotFound, status.Code(restartErr), "restart after delete: %v", restartErr)
	}
	r.Eventually(func() bool {
		all, err := insp.Queues()
		r.NoError(err)
		for _, q := range tasks.AllReplicationQueues(uid) {
			if slices.Contains(all, q) {
				return false
			}
		}
		return true
	}, e.WaitShort, e.RetryShort, "queues of deleted replication must be removed")
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.Equal(codes.NotFound, status.Code(err), "deleted replication")
	reps, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Empty(reps.Replications)
}

func TestRestartReplication_WorkerRestarted(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	storages := map[string]s3.Storage{"main": app.NewFakeS3Storage(t, user), "f1": app.NewFakeS3Storage(t, user)}
	conf, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	conf.Storage = app.WorkerS3Config("main", storages)
	conf.Api.HttpPort = 0
	mainClient, _ := app.CreateClient(t, storages["main"].StorageAddress, storages["main"].Credentials[user])
	f1Client, _ := app.CreateClient(t, storages["f1"].StorageAddress, storages["f1"].Credentials[user])
	e := app.SetupChorus(t, conf, nil)
	insp := asynq.NewInspector(asynq.RedisClientOpt{Addr: e.RedisAddr, DB: conf.Redis.QueueDB})
	t.Cleanup(func() { r.NoError(insp.Close()) })

	const n = 3000
	const bucket = "restart-worker"
	fillBucket(t, mainClient, bucket, n, 64)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool { return queueState(t, insp, tasks.InitMigrationListQueue(uid)).active == 1 }, e.WaitLong, time.Millisecond)
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	r.Eventually(func() bool { return countObjs(f1Client, bucket) > 0 }, e.WaitLong, time.Millisecond)
	e.StopServices()

	e = app.SetupChorusWithRedis(t, e.RedisAddr, conf, nil)
	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err, "restart after the worker restarted")
	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryShort)
	r.Equal(n, countObjs(f1Client, bucket))
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
	r.False(repl.IsPaused)
}

// The fake S3 destination does not keep source version IDs.
func TestRestartReplication_VersionedCopyPending(t *testing.T) {
	tests := []struct {
		name             string
		restarts         int
		dropped          bool
		emptyDestination bool
	}{
		{name: "completed copy repeated without a restart"},
		{name: "pending, two restarts, destination synced", restarts: 2},
		{name: "dropped, destination empty", restarts: 1, dropped: true, emptyDestination: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			wConf, err := app.DeepCopyStruct(workerConf)
			r.NoError(err)
			wConf.Features.Versioning = true
			pConf, err := app.DeepCopyStruct(proxyConf)
			r.NoError(err)
			pConf.Features.Versioning = true
			e := app.SetupEmbedded(t, wConf, pConf)
			insp := asynq.NewInspector(util.NewRedisAsynq(wConf.Redis, wConf.Redis.QueueDB))
			t.Cleanup(func() { r.NoError(insp.Close()) })
			configDB := util.NewRedis(wConf.Redis, wConf.Redis.ConfigDB)
			t.Cleanup(func() { r.NoError(configDB.Close()) })

			const bucket, obj = "restart-versioned", "obj"
			r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
			r.NoError(e.MainClient.EnableVersioning(ctx, bucket))
			for _, content := range []string{"v1", "v2", "v3"} {
				putObj(t, e.MainClient, bucket, obj, content)
			}
			id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
			uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f1", bucket))
			listQ, copyQ := tasks.InitMigrationListQueue(uid), tasks.InitMigrationCopyQueue(uid)
			_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
			r.NoError(err)

			initial := waitInitDone(t, e, id)
			initialIDs := objectVersions(t, e.F1Client, bucket, obj)
			r.Len(initialIDs, 3, "initial replication copies all versions")
			if tt.emptyDestination {
				for _, v := range initialIDs {
					r.NoError(e.F1Client.RemoveObject(ctx, bucket, obj, mclient.RemoveObjectOptions{VersionID: v}))
				}
			}

			generation, err := store.NewReplicationGenerationStore(configDB).Get(ctx, uid)
			r.NoError(err)
			copyTask := tasks.MigrateVersionedObjectPayload{Bucket: bucket, Prefix: obj}
			copyTask.SetReplicationID(uid, generation)
			payload, err := json.Marshal(copyTask)
			r.NoError(err)
			copyTaskID := "mgr:cov:" + uid.AsString() + ":" + bucket + ":" + obj
			_, err = e.TaskClient.EnqueueContext(ctx, asynq.NewTask(tasks.TypeMigrateVersionedObject, payload),
				asynq.Queue(copyQ), asynq.TaskID(copyTaskID), asynq.ProcessIn(time.Hour))
			r.NoError(err)

			for range tt.restarts {
				_, err = e.PolicyClient.RestartReplication(ctx, id)
				r.NoError(err)
				r.Eventually(func() bool {
					info, err := insp.GetQueueInfo(listQ)
					return err == nil && info.Size == 0
				}, e.WaitLong, e.RetryShort, "restart must list the bucket")
			}
			if tt.dropped {
				r.NoError(insp.DeleteTask(copyQ, copyTaskID))
				_, err = e.PolicyClient.RestartReplication(ctx, id)
				r.NoError(err)
			} else {
				r.NoError(insp.RunTask(copyQ, copyTaskID))
			}

			repl := waitInitDone(t, e, id)
			r.Zero(repl.InitObjFailed + repl.InitListFailed)

			dst := objectVersions(t, e.F1Client, bucket, obj)
			if tt.restarts == 0 {
				r.Equal(initial.InitObjDone+1, repl.InitObjDone, "the repeated copy must be processed")
				info, err := insp.GetQueueInfo(copyQ)
				r.NoError(err)
				r.Zero(info.Archived)
				r.Equal(initialIDs, dst, "the repeated copy must preserve destination version IDs")
				return
			}
			src := objectVersions(t, e.MainClient, bucket, obj)
			r.Len(dst, len(src), "destination must have the source versions once")
		})
	}
}
