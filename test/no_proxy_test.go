package test

import (
	"bytes"
	"context"
	"io"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/rs/xid"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

const (
	noProxyUser        = "test"
	restartSource      = "a"
	restartDestination = "b"
	restartBucket      = "bucket"
)

func noProxyStorages(t *testing.T) map[string]s3.Storage {
	t.Helper()
	return map[string]s3.Storage{
		restartSource:      app.NewFakeS3Storage(t, noProxyUser),
		restartDestination: app.NewFakeS3Storage(t, noProxyUser),
		"c":                app.NewFakeS3Storage(t, noProxyUser),
	}
}

func workerConfFor(t *testing.T, storages map[string]s3.Storage, main string) *worker.Config {
	t.Helper()
	conf, err := app.DeepCopyStruct(workerConf)
	require.NoError(t, err)
	conf.Storage = app.WorkerS3Config(main, storages)
	conf.Storage.DisableProxy = main == ""
	conf.Api.HttpPort = 0 // SetupChorus picks a random port only if unset
	return conf
}

func storageClient(t *testing.T, stor s3.Storage, user string) *mclient.Client {
	t.Helper()
	client, _ := app.CreateClient(t, stor.StorageAddress, stor.Credentials[user])
	return client
}

func requireErrorInfo(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	r := require.New(t)
	st := status.Convert(err)
	r.Equal(code, st.Code(), "error code of %v", err)
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			r.Contains(info.Reason, reason)
			return
		}
	}
	r.Fail("missing ErrorInfo", "%v", err)
}

func TestNoProxy_ReplicationWithoutMainStorage(t *testing.T) {
	tests := []struct {
		name   string
		bucket *string
	}{
		{name: "bucket replication", bucket: proto.String("bucket")},
		{name: "user replication"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			storages := noProxyStorages(t)
			e := app.SetupChorus(t, workerConfFor(t, storages, ""), nil)

			src := storageClient(t, storages["b"], noProxyUser)
			r.NoError(src.MakeBucket(ctx, "bucket", mclient.MakeBucketOptions{}))
			obj := getTestObj("obj1", "bucket")
			_, err := src.PutObject(ctx, obj.bucket, obj.name, bytes.NewReader(obj.data), int64(len(obj.data)), mclient.PutObjectOptions{})
			r.NoError(err)

			id := &pb.ReplicationID{User: noProxyUser, FromStorage: "b", ToStorage: "c", FromBucket: tt.bucket, ToBucket: tt.bucket}
			_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
			r.NoError(err)

			r.Eventually(func() bool {
				repl, err := e.PolicyClient.GetReplication(ctx, id)
				return err == nil && repl.IsInitDone
			}, e.WaitShort, e.RetryShort, "replication init done")
			got, err := storageClient(t, storages["c"], noProxyUser).GetObject(ctx, obj.bucket, obj.name, mclient.GetObjectOptions{})
			r.NoError(err)
			defer got.Close()
			data, err := io.ReadAll(got)
			r.NoError(err, "read replicated object")
			r.Equal(obj.data, data, "replicated object content")

			repl, err := e.PolicyClient.GetReplication(ctx, id)
			r.NoError(err)
			r.True(repl.DisableProxy, "GetReplication disable_proxy")

			list, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
			r.NoError(err)
			r.Len(list.Replications, 1)
			r.True(proto.Equal(id, list.Replications[0].Id), "listed replication %v", list.Replications[0].Id)
			r.True(list.Replications[0].DisableProxy, "ListReplications disable_proxy")
		})
	}
}

func TestNoProxy_ReplicationFromSecondSourceIsRejected(t *testing.T) {
	tests := []struct {
		name   string
		bucket *string
	}{
		{name: "bucket replication", bucket: proto.String("bucket")},
		{name: "user replication"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			storages := noProxyStorages(t)
			e := app.SetupChorus(t, workerConfFor(t, storages, ""), nil)
			r.NoError(storageClient(t, storages["a"], noProxyUser).MakeBucket(ctx, "bucket", mclient.MakeBucketOptions{}))
			r.NoError(storageClient(t, storages["b"], noProxyUser).MakeBucket(ctx, "bucket", mclient.MakeBucketOptions{}))

			_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: &pb.ReplicationID{
				User: noProxyUser, FromStorage: "b", ToStorage: "c", FromBucket: tt.bucket, ToBucket: tt.bucket,
			}})
			r.NoError(err)

			var toBucket *string
			if tt.bucket != nil {
				toBucket = proto.String("other")
			}
			_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: &pb.ReplicationID{
				User: noProxyUser, FromStorage: "a", ToStorage: "c", FromBucket: tt.bucket, ToBucket: toBucket,
			}})
			requireErrorInfo(t, err, codes.InvalidArgument, "already has replication from b")
		})
	}
}

func TestNoProxy_RoutingSwitchAndTestProxyApisAreUnimplemented(t *testing.T) {
	e := app.SetupChorus(t, workerConfFor(t, noProxyStorages(t), ""), nil)

	bucket := "bucket"
	replID := &pb.ReplicationID{User: noProxyUser, FromStorage: "a", ToStorage: "b", FromBucket: &bucket, ToBucket: &bucket}
	routingID := &pb.RoutingID{User: noProxyUser, Bucket: &bucket}
	tests := []struct {
		name string
		call func(ctx context.Context) error
	}{
		{name: "AddRouting", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{User: noProxyUser, ToStorage: "a"})
			return err
		}},
		{name: "DeleteRouting", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.DeleteRouting(ctx, routingID)
			return err
		}},
		{name: "BlockRouting", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.BlockRouting(ctx, routingID)
			return err
		}},
		{name: "UnblockRouting", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.UnblockRouting(ctx, routingID)
			return err
		}},
		{name: "ListRoutings", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.ListRoutings(ctx, &pb.RoutingsRequest{})
			return err
		}},
		{name: "TestProxy", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.TestProxy(ctx, &pb.TestProxyRequest{User: noProxyUser, Bucket: bucket})
			return err
		}},
		{name: "SwitchWithDowntime", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.SwitchWithDowntime(ctx, &pb.SwitchDowntimeRequest{ReplicationId: replID})
			return err
		}},
		{name: "SwitchWithZeroDowntime", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{ReplicationId: replID})
			return err
		}},
		{name: "DeleteSwitch", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.DeleteSwitch(ctx, replID)
			return err
		}},
		{name: "GetSwitchStatus", call: func(ctx context.Context) error {
			_, err := e.PolicyClient.GetSwitchStatus(ctx, replID)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireErrorInfo(t, tt.call(t.Context()), codes.Unimplemented, "not supported with storage.disableProxy")
		})
	}
}

func TestListReplications_IncludesUserMissingOnMainStorage(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	soloUser := "solo"
	storages := map[string]s3.Storage{
		"a": app.NewFakeS3Storage(t, noProxyUser),
		"b": app.NewFakeS3Storage(t, noProxyUser, soloUser),
		"c": app.NewFakeS3Storage(t, soloUser),
	}
	e := app.SetupChorus(t, workerConfFor(t, storages, "a"), nil)
	r.NoError(storageClient(t, storages["b"], soloUser).MakeBucket(ctx, "bucket", mclient.MakeBucketOptions{}))
	_, err := e.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{User: soloUser, ToStorage: "b"})
	r.NoError(err)

	bucket := "bucket"
	id := &pb.ReplicationID{User: soloUser, FromStorage: "b", ToStorage: "c", FromBucket: &bucket, ToBucket: &bucket}
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	list, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{HideUserReplications: true})
	r.NoError(err)
	r.Len(list.Replications, 1)
	r.True(proto.Equal(id, list.Replications[0].Id), "listed replication %v", list.Replications[0].Id)

	routings, err := e.PolicyClient.ListRoutings(ctx, &pb.RoutingsRequest{HideUserRoutings: true})
	r.NoError(err)
	r.Len(routings.BucketRoutings, 1)
	r.Equal(soloUser, routings.BucketRoutings[0].User)
	r.Equal("b", routings.BucketRoutings[0].ToStorage)
}

func createReplicationBeforeRestart(t *testing.T, deployment app.Chorus, source s3.Storage) *pb.ReplicationID {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	t.Log("create a bucket replication and wait for its initial copy before stopping the Worker")
	client := storageClient(t, source, noProxyUser)
	r.NoError(client.MakeBucket(ctx, restartBucket, mclient.MakeBucketOptions{}))

	id := &pb.ReplicationID{
		User:        noProxyUser,
		FromStorage: restartSource,
		ToStorage:   restartDestination,
		FromBucket:  new(restartBucket),
		ToBucket:    new(restartBucket),
	}
	_, err := deployment.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	r.Eventually(func() bool {
		repl, err := deployment.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, deployment.WaitShort, deployment.RetryShort, "replication did not finish its initial copy")
	return id
}

func TestNoProxy_WorkerWithProxyRefusesToStartAfterNoProxyReplication(t *testing.T) {
	r := require.New(t)
	storages := noProxyStorages(t)
	e := app.SetupChorus(t, workerConfFor(t, storages, ""), nil)
	createReplicationBeforeRestart(t, e, storages[restartSource])

	t.Log("stop the Worker before restarting with proxy support and the same replication state")
	e.StopServices()

	restartConf := workerConfFor(t, storages, restartSource)
	restartConf.Redis.Addresses = []string{e.RedisAddr}
	restartConf.Api.Enabled = false
	r.NoError(restartConf.Validate())

	startCtx, cancel := context.WithTimeout(t.Context(), e.WaitShort)
	defer cancel()

	info := dom.AppInfo{
		Version: "test",
		App:     "worker",
		AppID:   xid.New().String(),
	}
	err := worker.Start(startCtx, info, restartConf)
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.ErrorContains(err, "storage.disableProxy")
	r.ErrorContains(err, "test:a:b:bucket:bucket")
}

func TestNoProxy_WorkerStartsAfterProxyReplication(t *testing.T) {
	r := require.New(t)
	storages := noProxyStorages(t)
	withProxy := app.SetupChorus(t, workerConfFor(t, storages, restartSource), nil)
	id := createReplicationBeforeRestart(t, withProxy, storages[restartSource])

	t.Log("restart without proxy support and check the saved mode of the original replication")
	withProxy.StopServices()
	noProxy := app.SetupChorusWithRedis(t, withProxy.RedisAddr, workerConfFor(t, storages, ""), nil)

	repl, err := noProxy.PolicyClient.GetReplication(t.Context(), id)
	r.NoError(err)
	r.False(repl.DisableProxy)
}
