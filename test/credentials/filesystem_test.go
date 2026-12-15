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

//go:build unix

package credentials_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/api"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/proxy/auth"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

const (
	filesystemUser         = "user1"
	inlineOwner            = "other"
	filesystemBucket       = "filesystem-credentials"
	filesystemProfile      = "onDisk"
	filesystemPollInterval = 50 * time.Millisecond
	modeCheckTimeout       = 5 * time.Second
	privateDirectoryMode   = 0o700
	readOnlyDirectoryMode  = 0o500
	readOnlyFileMode       = 0o400
)

func filesystemConfig(storage string, address s3.StorageAddress) serviceOverrides {
	return serviceOverrides{
		Auth: &auth.Config{UseStorage: mainStorage},
		CredentialProviders: objstore.CredentialProviders{
			filesystemProfile: {
				Type: objstore.CredentialProviderFilesystem,
				Filesystem: &objstore.FilesystemCredentialConfig{
					Directory:             "/run/chorus/credentials",
					CredentialCacheConfig: objstore.CredentialCacheConfig{PollInterval: time.Minute},
				},
			},
		},
		Storage: objstore.Config{
			Main: mainStorage,
			Storages: map[string]objstore.Storage{
				storage: providerStorage(filesystemProfile, address),
			},
		},
	}
}

// The bucket policy survives an outage of its provider. The other storage
// still has a user, so a non-empty credential list cannot prove completeness.
func TestFilesystemCredentialsProxyRestart(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("configure a named provider on the follower and a different inline user on main")
	main := app.NewFakeS3Storage(t, inlineOwner)
	follower := app.NewFakeS3Storage(t)
	settings := filesystemConfig(followerStorage, follower.StorageAddress)
	settings.Storage.Storages[mainStorage] = objstore.Storage{
		CommonConfig: objstore.CommonConfig{Type: dom.S3},
		S3:           &main,
	}

	files := settings.CredentialProviders[filesystemProfile].Filesystem
	files.Directory = filepath.Join(t.TempDir(), "unavailable")
	files.PollInterval = filesystemPollInterval

	redisAddr := testutil.SetupRedisAddr(t)
	wc, err := worker.GetConfig(settings.yamlSource(t))
	r.NoError(err)
	wc.Redis.Addresses = []string{redisAddr}
	wc.Api.Enabled = false
	wc.Api.HttpPort = 0
	wc.Metrics.Port = 0

	pc, err := proxy.GetConfig(settings.yamlSource(t))
	r.NoError(err)
	pc.Redis.Addresses = []string{redisAddr}
	pc.Port = 0
	pc.Metrics.Port = 0

	t.Log("save a Worker-only bucket replication without a user replication")
	client := util.NewRedis(wc.Redis, wc.Redis.ConfigDB)
	t.Cleanup(func() { r.NoError(client.Close()) })
	r.NoError(policy.CheckSchemaCompatibility(ctx, "test", client))

	policies, err := policy.NewService(ctx, client, &tasks.QueueServiceMock{}, "", true, nil)
	r.NoError(err)
	id := entity.NewBucketReplicationPolicy(filesystemUser, mainStorage, filesystemBucket, followerStorage, filesystemBucket)
	_, err = policies.AddBucketReplicationPolicy(ctx, id, entity.ReplicationOptions{})
	r.NoError(err)

	t.Run("Worker", func(t *testing.T) {
		r := require.New(t)
		start, cancel := context.WithTimeout(t.Context(), modeCheckTimeout)
		defer cancel()

		t.Log("restart the Worker with proxy support and the same replication state")
		err := worker.Start(start, dom.AppInfo{App: "worker"}, wc)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "storage.disableProxy")
		r.ErrorContains(err, filesystemBucket)
	})

	t.Run("Proxy", func(t *testing.T) {
		r := require.New(t)
		start, cancel := context.WithTimeout(t.Context(), modeCheckTimeout)
		defer cancel()

		t.Log("start the Proxy independently with the same replication state")
		err := proxy.Start(start, dom.AppInfo{App: "proxy"}, pc)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "storage.disableProxy")
		r.ErrorContains(err, filesystemBucket)
	})

	t.Log("start in Worker-only mode while the directory remains unavailable")
	wc.Storage.DisableProxy = true
	workerOnly := app.SetupChorusWithRedis(t, redisAddr, wc, nil)
	_, err = workerOnly.ChorusClient.GetStorages(ctx, &emptypb.Empty{})
	r.Equal(codes.Unavailable, status.Code(err))

	t.Run("list routing without proxy", func(t *testing.T) {
		r := require.New(t)
		_, err := workerOnly.PolicyClient.ListRoutings(t.Context(), &pb.RoutingsRequest{})
		r.Equal(codes.Unimplemented, status.Code(err))
	})

	t.Run("add routing without proxy", func(t *testing.T) {
		r := require.New(t)
		_, err := workerOnly.PolicyClient.AddRouting(t.Context(), &pb.AddRoutingRequest{
			User:      filesystemUser,
			ToStorage: followerStorage,
		})
		r.Equal(codes.Unimplemented, status.Code(err))
	})

	t.Log("find the incompatible replication by owner without waiting for credentials")
	list, err := workerOnly.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{
		Filter: &pb.ListReplicationsRequest_Filter{User: new(filesystemUser)},
	})
	r.NoError(err)
	r.Len(list.Replications, 1)
	saved := list.Replications[0]
	r.True(saved.DisableProxy)
	r.Equal(filesystemBucket, saved.GetId().GetFromBucket())

	t.Log("delete the Worker-only replication before enabling the Proxy")
	_, err = workerOnly.PolicyClient.DeleteReplication(ctx, saved.Id)
	r.NoError(err)
	workerOnly.StopServices()

	t.Log("save a compatible replication for the same owner while the directory remains offline")
	withProxy, err := policy.NewService(ctx, client, &tasks.QueueServiceMock{}, mainStorage, false, nil)
	r.NoError(err)
	_, err = withProxy.AddBucketReplicationPolicy(ctx, id, entity.ReplicationOptions{})
	r.NoError(err)

	t.Log("restart both services and check access to the unaffected inline storage")
	wc.Storage.DisableProxy = false
	restarted := app.SetupChorusWithRedis(t, redisAddr, wc, pc)
	credentials := main.Credentials[inlineOwner]
	direct, _ := app.CreateClient(t, main.StorageAddress, credentials)
	r.NoError(direct.MakeBucket(ctx, filesystemBucket, mclient.MakeBucketOptions{}))

	endpoint := s3.StorageAddress{Address: restarted.ProxyAddr}
	viaProxy, _ := app.CreateClient(t, endpoint, credentials)
	requireProxyBucket(t, ctx, restarted, viaProxy, filesystemBucket)
}

// Worker manages the files while a separate read-only Proxy discovers them by polling.
func TestFilesystemCredentials(t *testing.T) {
	r := require.New(t)

	t.Log("load the same directory and S3 backend with the Proxy's default read-only mode")
	backend := app.NewFakeS3Storage(t, filesystemUser)
	directory := t.TempDir()
	settings := filesystemConfig(mainStorage, backend.StorageAddress)

	t.Log("override both the directory and polling interval for Worker and Proxy")
	t.Setenv("CFG_CREDENTIALPROVIDERS_ONDISK_DIRECTORY", directory)
	t.Setenv("CFG_CREDENTIALPROVIDERS_ONDISK_POLLINTERVAL", filesystemPollInterval.String())

	pc, err := proxy.GetConfig(settings.yamlSource(t))
	r.NoError(err)
	pc.Metrics.Port = 0

	reader := pc.CredentialProviders[filesystemProfile]
	r.Empty(reader.Mode, "the Proxy must use the read-only default")
	r.NotNil(reader.Filesystem)
	r.False(reader.Filesystem.UnixGroupReadable)
	r.Equal(directory, reader.Filesystem.Directory)
	r.Equal(filesystemPollInterval, reader.Filesystem.PollInterval)

	t.Log("enable group-readable writes and the management API on Worker alone")
	settings.API = &api.Config{Enabled: true}
	writer := settings.CredentialProviders[filesystemProfile]
	writer.Mode = objstore.CredentialReadWrite
	writer.Filesystem.UnixGroupReadable = true
	settings.CredentialProviders[filesystemProfile] = writer

	wc, err := worker.GetConfig(settings.yamlSource(t))
	r.NoError(err)
	wc.Metrics.Port = 0

	r.True(wc.Api.Enabled)

	provider := wc.CredentialProviders[filesystemProfile]
	r.Equal(objstore.CredentialReadWrite, provider.Mode)
	r.NotNil(provider.Filesystem)
	r.True(provider.Filesystem.UnixGroupReadable)
	r.Equal(directory, provider.Filesystem.Directory)
	r.Equal(filesystemPollInterval, provider.Filesystem.PollInterval)

	deployment := app.SetupChorus(t, wc, pc)
	ctx, cancel := context.WithTimeout(t.Context(), deployment.WaitLong)
	defer cancel()

	t.Log("create the user through the management API and confirm the exact file path")
	original := backend.Credentials[filesystemUser]
	r.NoError(setStorageUser(ctx, deployment.ChorusClient, mainStorage, filesystemUser, original))

	file := filepath.Join(directory, "S3", mainStorage, filesystemUser)
	r.FileExists(file)

	direct, _ := app.CreateClient(t, backend.StorageAddress, original)
	r.NoError(direct.MakeBucket(ctx, filesystemBucket, mclient.MakeBucketOptions{}))

	endpoint := s3.StorageAddress{Address: deployment.ProxyAddr}
	first, _ := app.CreateClient(t, endpoint, original)
	requireProxyBucket(t, ctx, deployment, first, filesystemBucket)

	rotated := original
	rotated.SecretAccessKey = "rotated-credential-value"
	t.Run("restrictedPermissions", func(t *testing.T) {
		r := require.New(t)
		if os.Geteuid() == 0 {
			t.Skip("permission checks need an unprivileged user")
		}

		originalBytes, err := os.ReadFile(file)
		r.NoError(err)
		storage := filepath.Dir(file)
		t.Cleanup(func() {
			r.NoError(os.Chmod(storage, privateDirectoryMode))
			r.NoError(os.Chmod(file, privateFileMode))
		})

		t.Log("deny an update on the file, then on its parent, while the original key still works")
		r.NoError(os.Chmod(file, readOnlyFileMode))
		err = setStorageUser(ctx, deployment.ChorusClient, mainStorage, filesystemUser, rotated)
		r.Equal(codes.PermissionDenied, status.Code(err))
		r.Equal(dom.ErrCredentialsWriteDenied.Error(), status.Convert(err).Message())

		afterDenial, err := os.ReadFile(file)
		r.NoError(err)
		r.True(bytes.Equal(originalBytes, afterDenial), "a denied file update changed the credential")

		r.NoError(os.Chmod(file, privateFileMode))
		r.NoError(os.Chmod(storage, readOnlyDirectoryMode))
		err = setStorageUser(ctx, deployment.ChorusClient, mainStorage, filesystemUser, rotated)
		r.Equal(codes.PermissionDenied, status.Code(err))

		afterDenial, err = os.ReadFile(file)
		r.NoError(err)
		r.True(bytes.Equal(originalBytes, afterDenial), "a denied directory update changed the credential")
		requireProxyBucket(t, ctx, deployment, first, filesystemBucket)

		t.Log("losing read access must make the storage unavailable instead of reporting an empty user list")
		r.NoError(os.Chmod(storage, privateDirectoryMode))
		r.NoError(os.Chmod(file, 0))
		err = setStorageUser(ctx, deployment.ChorusClient, mainStorage, filesystemUser, rotated)
		r.Equal(codes.Unavailable, status.Code(err))

		_, err = deployment.ChorusClient.GetStorages(ctx, &emptypb.Empty{})
		r.Equal(codes.Unavailable, status.Code(err))
	})

	t.Log("rotate the secret without changing the alias or access key")
	r.NoError(setStorageUser(ctx, deployment.ChorusClient, mainStorage, filesystemUser, rotated))
	second, _ := app.CreateClient(t, endpoint, rotated)
	requireProxyBucket(t, ctx, deployment, second, filesystemBucket)

	_, err = first.ListBuckets(ctx)
	r.Error(err)
	denied := mclient.ToErrorResponse(err)
	r.Equal(http.StatusForbidden, denied.StatusCode)
	r.Equal("SignatureDoesNotMatch", denied.Code)

	t.Log("check that Worker lists the live identity without its secret before removing it")
	waitForIdentities(t, deployment.ChorusClient, map[string]map[string]string{
		mainStorage: {filesystemUser: rotated.AccessKeyID},
	})

	t.Log("delete the alias externally and wait for both services to retire it")
	r.NoError(os.Remove(file))
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		storages, err := deployment.ChorusClient.GetStorages(ctx, &emptypb.Empty{})
		check.NoError(err)
		check.Equal(1, len(storages.Storages))
		check.Equal(mainStorage, storages.Storages[0].Name)
		check.Zero(len(storages.Storages[0].Credentials))

		_, err = second.ListBuckets(ctx)
		check.Error(err)
		removed := mclient.ToErrorResponse(err)
		check.Equal(http.StatusForbidden, removed.StatusCode)
		check.Equal("InvalidAccessKeyId", removed.Code)
	}, deployment.WaitShort, deployment.RetryShort)
}

func requireProxyBucket(t *testing.T, ctx context.Context, deployment app.Chorus, client *mclient.Client, name string) {
	t.Helper()
	r := require.New(t)

	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		buckets, err := client.ListBuckets(ctx)
		check.NoError(err)
		check.Len(buckets, 1)
		check.Equal(name, buckets[0].Name)
	}, deployment.WaitShort, deployment.RetryShort)
}
