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

package migration

import (
	"testing"
	"time"

	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func requireStatus(t *testing.T, err error, code codes.Code, message string) {
	t.Helper()
	st := status.Convert(err)
	require.Equal(t, code, st.Code(), "error %v", err)
	require.Equal(t, message, st.Message())
}

func TestApiErrors_RequiredFields(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	_, err := e.PolicyClient.DeleteReplication(ctx, &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", ToBucket: new("b")})
	requireStatus(t, err, codes.InvalidArgument, "InvalidArg: from bucket is required when to bucket is set")
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: bucketReplID("b"), Mode: pb.ReplicationMode_MODE_RESTORE})
	requireStatus(t, err, codes.InvalidArgument, "InvalidArg: replication cannot be created in mode MODE_RESTORE")
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: bucketReplID("b"), Mode: 9})
	requireStatus(t, err, codes.InvalidArgument, "InvalidArg: replication cannot be created in mode 9")
}

func TestApiErrors_Diff(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	_, err := e.DiffClient.Start(ctx, &pb.StartDiffCheckRequest{})
	requireStatus(t, err, codes.InvalidArgument, "unable to validate storage locations: InvalidArg: at least 2 migration locations should be provided")
	_, err = e.DiffClient.Start(ctx, &pb.StartDiffCheckRequest{User: user, Locations: []*pb.MigrateLocation{{Storage: "main", Bucket: "b"}, {Storage: "f1"}}})
	requireStatus(t, err, codes.InvalidArgument, "unable to validate storage locations: InvalidArg: location 1 bucket is empty")
	_, err = e.DiffClient.Start(ctx, &pb.StartDiffCheckRequest{User: user, Locations: []*pb.MigrateLocation{{Storage: "main", Bucket: "nobkt"}, {Storage: "f1", Bucket: "nobkt"}}})
	requireStatus(t, err, codes.NotFound, `unable to determine if should check version: unable to check if bucket is versioned: NotFound: bucket "nobkt" not found`)

	missing := []*pb.MigrateLocation{{Storage: "main", Bucket: "x"}, {Storage: "f1", Bucket: "x"}}
	_, err = e.DiffClient.Fix(ctx, &pb.StartDiffFixRequest{Locations: missing, SourceIndex: 5})
	requireStatus(t, err, codes.InvalidArgument, "InvalidArg: source index 5 is out of bound of location count 2")

	const bucket = "diff-consistent"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	r.NoError(e.F1Client.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	locations := []*pb.MigrateLocation{{Storage: "main", Bucket: bucket}, {Storage: "f1", Bucket: bucket}}

	_, err = e.DiffClient.Start(ctx, &pb.StartDiffCheckRequest{
		User:      user,
		Locations: append(locations, locations[0]),
	})
	requireStatus(t, err, codes.InvalidArgument, "unable to validate storage locations: InvalidArg: location 2 duplicates location 0")

	list, err := e.DiffClient.List(ctx, &emptypb.Empty{})
	r.NoError(err)
	r.Empty(list.Checks)

	_, err = e.DiffClient.Start(ctx, &pb.StartDiffCheckRequest{User: user, Locations: locations})
	r.NoError(err)
	r.Eventually(func() bool {
		res, err := e.DiffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
		return err == nil && res.Check.Ready
	}, e.WaitLong, e.RetryShort, "diff check must complete")
	_, err = e.DiffClient.Fix(ctx, &pb.StartDiffFixRequest{Locations: locations})
	requireStatus(t, err, codes.InvalidArgument, "unable to fix diff: InvalidArg: storages are consistent, nothing to do")
}

func TestApiErrors_BucketNotificationSetupFails(t *testing.T) {
	r := require.New(t)
	wc, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	wc.Api.Webhook.Enabled = true
	wc.Api.Webhook.BaseURL = "http://localhost:1"
	e := app.SetupEmbedded(t, wc, proxyConf)
	ctx := t.Context()

	const bucket = "notification-setup"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	for _, source := range []pb.EventSource{pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION, pb.EventSource_EVENT_SOURCE_WEBHOOK} {
		_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, EventSource: source})
		requireStatus(t, err, codes.InvalidArgument,
			`InvalidArg: unable to set up bucket notifications for bucket "notification-setup" on storage "main": the storage returned error code UnknownError: check that it supports SNS topics and bucket notifications and that the user may use them: unable to create agent bucket notification`)
		_, err = e.PolicyClient.GetReplication(ctx, id)
		r.Equal(codes.NotFound, status.Code(err), "failed %s replication is not left behind", source)
	}
}

func TestApiErrors_SwitchOfAnotherReplication(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const bucket = "switch-other"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket)}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	waitInitDone(t, e, id)
	switchReq := &pb.SwitchZeroDowntimeRequest{ReplicationId: id, MultipartTtl: durationpb.New(time.Minute)}
	_, err = e.PolicyClient.SwitchWithZeroDowntime(ctx, switchReq)
	r.NoError(err)

	_, err = e.PolicyClient.SwitchWithZeroDowntime(ctx, switchReq)
	requireStatus(t, err, codes.AlreadyExists, "AlreadyExists: switch of replication test:main:switch-other->f1:switch-other already exists")

	reverse := &pb.ReplicationID{User: user, FromStorage: "f1", ToStorage: "main", FromBucket: new(bucket), ToBucket: new(bucket)}
	_, err = e.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{ReplicationId: reverse, MultipartTtl: durationpb.New(time.Minute)})
	requireStatus(t, err, codes.AlreadyExists, "unable to get replication switch info: AlreadyExists: switch of replication test:main:switch-other->f1:switch-other already exists, delete it first")
	_, err = e.PolicyClient.SwitchWithDowntime(ctx, &pb.SwitchDowntimeRequest{ReplicationId: reverse})
	requireStatus(t, err, codes.AlreadyExists, "unable to get replication switch info: AlreadyExists: switch of replication test:main:switch-other->f1:switch-other already exists, delete it first")
}

func TestApiErrors_RoutingBlocked(t *testing.T) {
	r := require.New(t)
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	const bucket = "routing-blocked"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	_, err := e.PolicyClient.BlockRouting(ctx, &pb.RoutingID{User: user, Bucket: new(bucket)})
	r.NoError(err)
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: &pb.ReplicationID{
		User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new(bucket), ToBucket: new(bucket),
	}})
	requireStatus(t, err, codes.FailedPrecondition, "RoutingBlockedError")
}

func TestApiErrors_PauseMissingReplication(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()

	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new("nobucket"), ToBucket: new("nobucket")}
	_, err := e.PolicyClient.PauseReplication(ctx, id)
	requireStatus(t, err, codes.NotFound, "NotFound: replication test:main:nobucket->f1:nobucket not found")
	_, err = e.PolicyClient.ResumeReplication(ctx, id)
	requireStatus(t, err, codes.NotFound, "NotFound: replication test:main:nobucket->f1:nobucket not found")
	_, err = e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id})
	requireStatus(t, err, codes.NotFound, "NotFound: replication test:main:nobucket->f1:nobucket not found")
	_, err = e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
	requireStatus(t, err, codes.NotFound, "NotFound: replication test:main:nobucket->f1:nobucket not found")
}

func TestApiErrors_InvalidSourceBucketName(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: new("a"), ToBucket: new("a")}
	_, err := e.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id})
	requireStatus(t, err, codes.InvalidArgument, "InvalidArg: bucket name cannot be shorter than 3 characters")
}
