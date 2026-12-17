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

// These tests run Worker and Proxy against in-process S3 storages. They
// follow writes by configured and dynamically registered callers through
// a shared replication policy. For routed requests they also check which
// access key Proxy used, since the fake storages accept any signature.

package credentials

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/test/app"
)

const (
	secondFollower  = "archive"
	laptop          = "laptop"
	uploader        = "uploader"
	customBucket    = "proxy-alias-custom"
	dynamicBucket   = "proxy-alias-dynamic"
	routedBucket    = "proxy-alias-routed"
	multipartObject = "report-parts"
	reportSize      = 1024
	partSize        = 1 << 20
)

func signingPair() s3.CredentialsV4 {
	return s3.CredentialsV4{
		AccessKeyID:     rand.Text(),
		SecretAccessKey: rand.Text(),
	}
}

func laptopRegistration(storage string, pair s3.CredentialsV4) *pb.SetUserCredentialsRequest {
	return &pb.SetUserCredentialsRequest{
		User:    ownerAlias,
		Storage: storage,
		S3AliasCred: &pb.S3AliasCredential{
			Alias: laptop,
			Credentials: &pb.S3Credential{
				AccessKey: pair.AccessKeyID,
				SecretKey: pair.SecretAccessKey,
			},
		},
	}
}

func TestProxyChecksOwnerBeforeFirstDynamicCredential(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	owner := signingPair()
	settings := newMigration(t, nil, owner)

	t.Log("Saving a bucket replication through a Worker running without Proxy")
	settings.worker.Storage.DisableProxy = true
	settings.worker.Storage.Main = ""
	deployment := app.SetupChorus(t, settings.worker, nil)
	storage := settings.worker.Storage.Storages[sourceStorage].S3
	source, _ := app.CreateClient(t, storage.StorageAddress, owner)
	r.NoError(source.MakeBucket(ctx, copyBucket, minio.MakeBucketOptions{}))

	id := &pb.ReplicationID{
		User:        ownerAlias,
		FromStorage: sourceStorage,
		ToStorage:   followerStorage,
		FromBucket:  new(copyBucket),
		ToBucket:    new(copyBucket),
	}
	_, err := deployment.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	deployment.StopServices()

	t.Log("Restarting with only an alias declaration for the owner")
	conf := settings.proxy
	conf.Redis.Addresses = []string{deployment.RedisAddr}
	conf.Port = 0
	conf.Storage.DynamicCredentials = objstore.DynamicCredentialsConfig{
		Enabled:           true,
		DisableEncryption: true,
		PollInterval:      dynamicInterval,
	}
	for _, storage := range conf.Storage.S3Storages() {
		storage.Credentials = nil
		storage.CredentialAliases = map[string][]string{ownerAlias: {laptop}}
	}
	r.NoError(conf.Validate())

	t.Log("Proxy must detect the incompatible policy before the laptop key arrives")
	start, cancel := context.WithTimeout(ctx, deployment.WaitShort)
	defer cancel()
	err = proxy.Start(start, dom.AppInfo{App: "proxy"}, conf)
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.ErrorContains(err, "storage.disableProxy")
	r.ErrorContains(err, copyBucket)
}

func TestProxyCredentialReplication(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	owner := signingPair()
	settings := newMigration(t, nil, owner)
	archive := app.NewFakeS3Storage(t, ownerAlias)
	additional := map[string]s3.Storage{secondFollower: archive}
	maps.Copy(settings.worker.Storage.Storages, app.WorkerS3Config(secondFollower, additional).Storages)
	maps.Copy(settings.proxy.Storage.Storages, app.ProxyS3Config(secondFollower, additional).Storages)

	t.Log("Giving Worker only the owner keys and Proxy a separate uploader on each storage")
	custom := signingPair()
	settings.proxy.Auth.Custom = map[string]s3.CredentialsV4{uploader: custom}
	for _, storage := range settings.proxy.Storage.S3Storages() {
		storage.Credentials = map[string]s3.CredentialsV4{uploader: signingPair()}
		storage.CredentialAliases = map[string][]string{ownerAlias: {uploader}}
	}

	dynamic := objstore.DynamicCredentialsConfig{
		Enabled:           true,
		DisableEncryption: true,
		PollInterval:      dynamicInterval,
	}
	settings.worker.Storage.DynamicCredentials = dynamic
	settings.proxy.Storage.DynamicCredentials = dynamic

	deployment := app.SetupChorus(t, settings.worker, settings.proxy)
	for _, target := range []string{
		followerStorage,
		secondFollower,
	} {
		_, err := deployment.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
			Id: &pb.ReplicationID{
				User:        ownerAlias,
				FromStorage: sourceStorage,
				ToStorage:   target,
			},
		})
		r.NoError(err)
	}

	main := settings.worker.Storage.Storages[sourceStorage].S3
	source, _ := app.CreateClient(t, main.StorageAddress, owner)
	second, _ := app.CreateClient(t, archive.StorageAddress, archive.Credentials[ownerAlias])
	backends := []*minio.Client{
		source,
		settings.follower,
		second,
	}

	t.Log("Replicating a custom caller's bucket and rejecting an unregistered caller")
	client := signedProxy(t, deployment, custom)
	r.NoError(client.MakeBucket(ctx, customBucket, minio.MakeBucketOptions{}))
	requireBucketAndReport(t, deployment, backends, client, customBucket, bytes.Repeat([]byte("c"), reportSize))

	unknown := signedProxy(t, deployment, signingPair())
	err := unknown.MakeBucket(ctx, "proxy-alias-unknown", minio.MakeBucketOptions{})
	r.Equal("InvalidAccessKeyId", minio.ToErrorResponse(err).Code)

	t.Log("Registering a second caller at runtime and checking its replication under the same owner")
	pair := signingPair()
	request := laptopRegistration(sourceStorage, pair)
	request.SwiftCred = &pb.SwiftCredential{
		Username: "swift-user",
		Password: "swift-password",
	}
	_, err = deployment.ChorusClient.SetUserCredentials(ctx, request)
	r.Equal(codes.InvalidArgument, status.Code(err))

	for name, keys := range map[string]s3.CredentialsV4{
		sourceStorage:   pair,
		followerStorage: signingPair(),
		secondFollower:  signingPair(),
	} {
		_, err = deployment.ChorusClient.SetUserCredentials(ctx, laptopRegistration(name, keys))
		r.NoError(err)
	}

	client = signedProxy(t, deployment, pair)
	r.EventuallyWithT(func(c *assert.CollectT) {
		require.NoError(c, client.MakeBucket(ctx, dynamicBucket, minio.MakeBucketOptions{}))
	}, deployment.WaitShort, deployment.RetryLong)
	requireBucketAndReport(t, deployment, backends, client, dynamicBucket, bytes.Repeat([]byte("d"), reportSize))

	t.Log("Completing a multipart upload with the dynamic key and reading every replica")
	core := minio.Core{Client: client}
	upload, err := core.NewMultipartUpload(ctx, dynamicBucket, multipartObject, minio.PutObjectOptions{DisableContentSha256: true})
	r.NoError(err)

	data := bytes.Repeat([]byte("e"), partSize)
	part, err := core.PutObjectPart(ctx, dynamicBucket, multipartObject, upload, 1, bytes.NewReader(data), int64(len(data)), minio.PutObjectPartOptions{})
	r.NoError(err)
	parts := []minio.CompletePart{{
		PartNumber: 1,
		ETag:       part.ETag,
	}}
	_, err = core.CompleteMultipartUpload(ctx, dynamicBucket, multipartObject, upload, parts, minio.PutObjectOptions{})
	r.NoError(err)
	requireReplicatedData(t, deployment, backends, dynamicBucket, multipartObject, data)
}

func requireBucketAndReport(t *testing.T, deployment app.Chorus, backends []*minio.Client, client *minio.Client, bucket string, data []byte) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	r.EventuallyWithT(func(c *assert.CollectT) {
		for _, backend := range backends {
			exists, err := backend.BucketExists(ctx, bucket)
			require.NoError(c, err)
			require.True(c, exists, "missing bucket %s at %s", bucket, backend.EndpointURL())
		}
	}, deployment.WaitShort, deployment.RetryShort)

	_, err := client.PutObject(ctx, bucket, copyObject, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	r.NoError(err)
	requireReplicatedData(t, deployment, backends, bucket, copyObject, data)
}

func requireReplicatedData(t *testing.T, deployment app.Chorus, backends []*minio.Client, bucket, key string, want []byte) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	for _, backend := range backends {
		r.EventuallyWithT(func(c *assert.CollectT) {
			info, err := backend.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
			require.NoError(c, err)
			require.Equal(c, int64(len(want)), info.Size)
		}, deployment.WaitShort, deployment.RetryShort, "%s missing at %s", key, backend.EndpointURL())

		object, err := backend.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
		r.NoError(err)
		got, err := io.ReadAll(object)
		r.NoError(object.Close())
		r.NoError(err)
		r.Equal(want, got)
	}
}

// Fake S3 accepts any signing key. Observe the actual bucket request on the
// Proxy connection so an accidental use of the owner's key fails the test.
func observeBucketSigner(t *testing.T, address *s3.StorageAddress) *atomic.Pointer[string] {
	t.Helper()
	r := require.New(t)
	target, err := url.Parse(address.Address)
	r.NoError(err)

	var signer atomic.Pointer[string]
	server := httptest.NewServer(&httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Host = req.In.Host
			if req.In.Method != http.MethodPut {
				return
			}

			signed, err := s3.ParseSignV4(req.In.Header.Get(s3.Authorization))
			if err != nil {
				t.Errorf("unable to parse the forwarded signature: %v", err)
				return
			}
			signer.Store(&signed.Credential.AccessKey)
		},
	})
	t.Cleanup(server.Close)

	address.Address = server.URL
	return &signer
}

func TestProxyCredentialRouting(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	settings := fileSettings(t, directory)
	owner := signingPair()
	settings.worker.Storage.GetMain().S3.Credentials = map[string]s3.CredentialsV4{ownerAlias: owner}
	settings.proxy.Storage.GetMain().S3.Credentials = nil

	dynamic := objstore.DynamicCredentialsConfig{
		Enabled:        true,
		MasterPassword: dynamicMaster,
		PollInterval:   dynamicInterval,
	}
	settings.worker.Storage.DynamicCredentials = dynamic
	settings.proxy.Storage.DynamicCredentials = dynamic

	main := settings.worker.Storage.Storages[sourceStorage].S3
	source, _ := app.CreateClient(t, main.StorageAddress, owner)
	target := settings.proxy.Storage.Storages[followerStorage].S3
	signer := observeBucketSigner(t, &target.StorageAddress)
	deployment := app.SetupChorus(t, settings.worker, settings.proxy)

	t.Log("Routing an owner's bucket and resolving its laptop key from Redis and the filesystem")
	_, err := deployment.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      ownerAlias,
		Bucket:    new(routedBucket),
		ToStorage: followerStorage,
	})
	r.NoError(err)

	references := s3.CredentialsV4{
		AccessKeyID:     fileAccess,
		SecretAccessKey: fileSecret,
	}
	_, err = deployment.ChorusClient.SetUserCredentials(ctx, laptopRegistration(sourceStorage, references))
	r.NoError(err)
	pair := signingPair()
	writeFilePair(t, directory, pair)
	client := signedProxy(t, deployment, pair)
	r.EventuallyWithT(func(c *assert.CollectT) {
		_, err := client.ListBuckets(ctx)
		require.NoError(c, err)
	}, deployment.WaitShort, deployment.RetryLong)

	t.Log("The target has the owner's key alone and must receive no bucket request")
	err = client.MakeBucket(ctx, routedBucket, minio.MakeBucketOptions{})
	r.Equal(http.StatusForbidden, minio.ToErrorResponse(err).StatusCode)
	r.Nil(signer.Load())

	t.Log("Registering a different destination key and verifying the forwarded signature")
	destination := signingPair()
	_, err = deployment.ChorusClient.SetUserCredentials(ctx, laptopRegistration(followerStorage, destination))
	r.NoError(err)
	r.EventuallyWithT(func(c *assert.CollectT) {
		require.NoError(c, client.MakeBucket(ctx, routedBucket, minio.MakeBucketOptions{}))
	}, deployment.WaitShort, deployment.RetryLong)

	r.NotNil(signer.Load())
	r.Equal(destination.AccessKeyID, *signer.Load())
	exists, err := settings.follower.BucketExists(ctx, routedBucket)
	r.NoError(err)
	r.True(exists)
	exists, err = source.BucketExists(ctx, routedBucket)
	r.NoError(err)
	r.False(exists)

	t.Log("Rotating the inbound identity and then removing its signing secret")
	replacement := signingPair()
	writeFilePair(t, directory, replacement)
	_, err = client.ListBuckets(ctx)
	r.Equal("InvalidAccessKeyId", minio.ToErrorResponse(err).Code)

	rotated := signedProxy(t, deployment, replacement)
	_, err = rotated.ListBuckets(ctx)
	r.NoError(err)
	r.NoError(os.Remove(filepath.Join(directory, accountFile)))
	_, err = rotated.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)
}

func TestProxyRoutedCredentialOwner(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	settings := newMigration(t, nil, signingPair())

	t.Log("Using identical keys on both storages with one credential assigned to a different owner")
	shared := signingPair()
	reassigned := signingPair()
	for _, storage := range settings.proxy.Storage.S3Storages() {
		storage.Credentials = map[string]s3.CredentialsV4{
			uploader: shared,
			laptop:   reassigned,
		}
	}
	settings.proxy.Storage.GetMain().S3.CredentialAliases = map[string][]string{
		ownerAlias: {
			uploader,
			laptop,
		},
	}
	target := settings.proxy.Storage.Storages[followerStorage].S3
	target.CredentialAliases = map[string][]string{
		ownerAlias: {uploader},
		"other":    {laptop},
	}
	signer := observeBucketSigner(t, &target.StorageAddress)
	deployment := app.SetupChorus(t, settings.worker, settings.proxy)
	_, err := deployment.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      ownerAlias,
		Bucket:    new(routedBucket),
		ToStorage: followerStorage,
	})
	r.NoError(err)

	t.Log("The laptop can sign at the source but belongs to a different owner at the destination")
	denied := signedProxy(t, deployment, reassigned)
	_, err = denied.ListBuckets(ctx)
	r.NoError(err)

	err = denied.MakeBucket(ctx, routedBucket, minio.MakeBucketOptions{})
	r.Equal(http.StatusForbidden, minio.ToErrorResponse(err).StatusCode)
	r.Nil(signer.Load())

	t.Log("The uploader belongs to the same owner on both storages")
	allowed := signedProxy(t, deployment, shared)
	r.NoError(allowed.MakeBucket(ctx, routedBucket, minio.MakeBucketOptions{}))
	r.NotNil(signer.Load())
	r.Equal(shared.AccessKeyID, *signer.Load())
}
