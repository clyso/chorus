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

const replOptsUser = "test"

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
