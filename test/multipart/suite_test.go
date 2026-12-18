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

package multipart

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	cadmin "github.com/ceph/go-ceph/rgw/admin"
	"github.com/minio/madmin-go/v4"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
)

const (
	sourceStorage      = "source"
	destinationStorage = "destination"
	redisInstance      = "redis"
	replicationUser    = "test"

	storageUser     = "user"
	storagePassword = "userpass"
	minioPolicy     = "readwrite"
	cephAccessKey   = "AKIAIOSFODNN7EXAMPLE"
	cephSecretKey   = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

	migrationTimeout      = 2 * time.Minute
	migrationPollInterval = time.Second

	mib = 1 << 20
)

// sourcePartSizes differ from the parts minio-go PutObject would make.
var sourcePartSizes = []int{5 * mib, 7*mib + 3, 6 * mib, 123}

type multipartSuite struct {
	suite.Suite
	environment *env.TestEnvironment
}

func TestMultipart(t *testing.T) {
	suite.Run(t, new(multipartSuite))
}

func (s *multipartSuite) TestMinIOKeepsSourceParts() {
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	s.migrateObjects(s.minioStorage(sourceStorage), s.minioStorage(destinationStorage), "buck", "buck", unversioned)
}

func (s *multipartSuite) TestMinIOVersionedKeepsSourcePartsAndVersionIDs() {
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	s.migrateObjects(s.minioStorage(sourceStorage), s.minioStorage(destinationStorage), "buck", "buck", versionIDsKept)
}

func (s *multipartSuite) TestCephKeepsSourceParts() {
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	source, destination := s.cephStorages()
	s.migrateObjects(source, destination, "buck1", "buck2", unversioned)
}

func (s *multipartSuite) TestCephVersionedKeepsSourcePartsAndVersionIDs() {
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	source, destination := s.cephStorages()
	s.migrateObjects(source, destination, "buck1", "buck2", versionIDsKept)
}

func (s *multipartSuite) TestMinIOResumesSourceParts() {
	t := s.T()
	ctx := t.Context()
	r := s.Require()
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	source, destination := s.minioStorage(sourceStorage), s.minioStorage(destinationStorage)

	cut := &app.CutResponses{Count: 3, After: mib, Match: func(req *http.Request) bool {
		return app.IsObjectGet(req) && req.URL.Query().Get("partNumber") == "3"
	}}
	uploadedParts := &app.CountResponses{Match: func(req *http.Request) bool {
		return req.Method == http.MethodPut && req.URL.Query().Has("partNumber") && req.URL.Query().Has("uploadId")
	}}

	bucket, object := "buck", "multipart"
	_, fromCore := app.CreateClient(t, source.StorageAddress, source.Credentials[replicationUser])
	to, _ := app.CreateClient(t, destination.StorageAddress, destination.Credentials[replicationUser])
	r.NoError(fromCore.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}))
	data, _ := uploadParts(t, fromCore, bucket, object, minio.PutObjectOptions{})
	stat, err := fromCore.StatObject(ctx, bucket, object, minio.StatObjectOptions{})
	r.NoError(err)

	client := s.startWorker(withMiddleware(t, source, cut.Middleware), withMiddleware(t, destination, uploadedParts.Middleware))
	_, err = client.AddReplication(ctx, &pb.AddReplicationRequest{Id: &pb.ReplicationID{
		User:        replicationUser,
		FromStorage: sourceStorage,
		FromBucket:  &bucket,
		ToStorage:   destinationStorage,
		ToBucket:    &bucket,
	}})
	r.NoError(err)
	r.EventuallyWithT(func(c *assert.CollectT) {
		toStat, err := to.StatObject(ctx, bucket, object, minio.StatObjectOptions{})
		require.NoError(c, err)
		require.Equal(c, stat.ETag, toStat.ETag)
	}, migrationTimeout, migrationPollInterval, "object was not copied")

	obj, err := to.GetObject(ctx, bucket, object, minio.GetObjectOptions{})
	r.NoError(err)
	got, err := io.ReadAll(obj)
	r.NoError(err)
	r.NoError(obj.Close())
	r.True(bytes.Equal(data, got), "content of %q", object)
	r.EqualValues(3, cut.Done.Load(), "source responses closed early")
	r.EqualValues(len(sourcePartSizes), uploadedParts.OK.Load(), "each part is uploaded once")
}

func withMiddleware(t *testing.T, storage s3.Storage, middleware func(http.Handler) http.Handler) s3.Storage {
	t.Helper()
	target, err := url.Parse("http://" + storage.Address)
	require.NoError(t, err)
	server := httptest.NewServer(middleware(httputil.NewSingleHostReverseProxy(target)))
	t.Cleanup(server.Close)
	storage.Address = server.URL
	return storage
}

func (s *multipartSuite) startEnvironment(components map[string]env.ComponentCreationConfig) {
	t := s.T()
	t.Helper()
	r := s.Require()

	// Keep containers alive until the Worker's test cleanup has drained its tasks.
	ctx := context.WithoutCancel(t.Context())
	components[redisInstance] = env.AsRedis(env.WithDisabledSTDOutLog())
	environment, err := env.NewTestEnvironment(ctx, components)
	r.NoError(err)
	t.Cleanup(func() {
		r.NoError(environment.Terminate(ctx))
	})
	s.environment = environment
}

func (s *multipartSuite) minioStorage(instance string) s3.Storage {
	t := s.T()
	t.Helper()
	r := s.Require()
	cfg, err := s.environment.GetMinioAccessConfig(instance)
	r.NoError(err)

	endpoint := cfg.Host.LocalAddress(cfg.S3Port)
	admin, err := madmin.NewWithOptions(endpoint, &madmin.Options{
		Creds: credentials.NewStaticV4(cfg.User, cfg.Password, ""),
	})
	r.NoError(err)
	r.NoError(admin.AddUser(t.Context(), storageUser, storagePassword))
	_, err = admin.AttachPolicy(t.Context(), madmin.PolicyAssociationReq{
		Policies: []string{minioPolicy},
		User:     storageUser,
	})
	r.NoError(err)

	return storage(endpoint, s3.ProviderMinIO, s3.CredentialsV4{
		AccessKeyID:     storageUser,
		SecretAccessKey: storagePassword,
	})
}

// cephStorages uses a regular source user and the destination system user,
// which RGW requires to keep the source version IDs.
func (s *multipartSuite) cephStorages() (s3.Storage, s3.Storage) {
	r := s.Require()
	from, err := s.environment.GetCephAccessConfig(sourceStorage)
	r.NoError(err)
	to, err := s.environment.GetCephAccessConfig(destinationStorage)
	r.NoError(err)

	endpoint := url.URL{
		Scheme: "http",
		Host:   from.Host.LocalAddress(from.Port),
	}
	admin, err := cadmin.New(endpoint.String(), from.SystemUser, from.SystemPassword, nil)
	r.NoError(err)
	_, err = admin.CreateUser(s.T().Context(), cadmin.User{
		ID:          storageUser,
		DisplayName: storageUser,
		Keys: []cadmin.UserKeySpec{{
			AccessKey: cephAccessKey,
			SecretKey: cephSecretKey,
		}},
	})
	r.NoError(err)

	source := storage(endpoint.Host, s3.ProviderCeph, s3.CredentialsV4{
		AccessKeyID:     cephAccessKey,
		SecretAccessKey: cephSecretKey,
	})
	destination := storage(to.Host.LocalAddress(to.Port), s3.ProviderCeph, s3.CredentialsV4{
		AccessKeyID:     to.SystemUser,
		SecretAccessKey: to.SystemPassword,
	})
	return source, destination
}

func storage(address string, provider s3.Provider, pair s3.CredentialsV4) s3.Storage {
	return s3.Storage{
		StorageAddress: s3.StorageAddress{
			Address:  address,
			Provider: provider,
		},
		Credentials: map[string]s3.CredentialsV4{replicationUser: pair},
	}
}

func (s *multipartSuite) startWorker(source, destination s3.Storage) pb.PolicyClient {
	t := s.T()
	t.Helper()
	r := s.Require()
	redis, err := s.environment.GetRedisAccessConfig(redisInstance)
	r.NoError(err)

	cfg, err := worker.GetConfig()
	r.NoError(err)
	cfg.Api.HttpPort = 0
	cfg.Redis.Password = redis.Password
	cfg.Features.ACL = false
	cfg.Features.Tagging = true
	cfg.Features.Versioning = true
	cfg.Log.Level = "warn"
	cfg.Storage = app.WorkerS3Config(sourceStorage, map[string]s3.Storage{
		sourceStorage:      source,
		destinationStorage: destination,
	})

	ready, cancel := context.WithTimeout(t.Context(), migrationTimeout)
	defer cancel()
	deadline, _ := ready.Deadline()
	chorus := app.SetupChorusWithRedis(t, redis.Host.LocalAddress(redis.Port), cfg, nil)
	r.EventuallyWithT(func(c *assert.CollectT) {
		_, err := chorus.ChorusClient.GetAppVersion(ready, &emptypb.Empty{})
		require.NoError(c, err)
	}, time.Until(deadline), migrationPollInterval, "Worker API must become ready")

	return chorus.PolicyClient
}

type versioning int

const (
	unversioned versioning = iota
	versionIDsKept
)

type sourceObject struct {
	name     string
	data     []byte
	versions []string
}

func (s *multipartSuite) migrateObjects(source, destination s3.Storage, fromBucket, toBucket string, mode versioning) {
	t := s.T()
	versioned := mode != unversioned
	ctx := t.Context()
	r := s.Require()

	from, fromCore := app.CreateClient(t, source.StorageAddress, source.Credentials[replicationUser])
	to, _ := app.CreateClient(t, destination.StorageAddress, destination.Credentials[replicationUser])
	r.NoError(from.MakeBucket(ctx, fromBucket, minio.MakeBucketOptions{}))
	if versioned {
		r.NoError(from.EnableVersioning(ctx, fromBucket))
	}

	putOpts := minio.PutObjectOptions{
		ContentType:  "application/x-test",
		CacheControl: "max-age=60",
		UserMetadata: map[string]string{"Origin": "multipart-test"},
		UserTags:     map[string]string{"kind": "big"},
	}
	multipart := sourceObject{name: "multipart"}
	single := sourceObject{name: "single"}
	versionCount := 1
	if versioned {
		versionCount = 2
	}
	for range versionCount {
		var versionID string
		multipart.data, versionID = uploadParts(t, fromCore, fromBucket, multipart.name, putOpts)
		multipart.versions = append(multipart.versions, versionID)

		single.data = randomData(t, 7*mib)
		singleOpts := putOpts
		singleOpts.DisableMultipart = true
		info, err := from.PutObject(ctx, fromBucket, single.name, bytes.NewReader(single.data), int64(len(single.data)), singleOpts)
		r.NoError(err)
		single.versions = append(single.versions, info.VersionID)
	}

	client := s.startWorker(source, destination)
	_, err := client.AddReplication(ctx, &pb.AddReplicationRequest{Id: &pb.ReplicationID{
		User:        replicationUser,
		FromStorage: sourceStorage,
		FromBucket:  &fromBucket,
		ToStorage:   destinationStorage,
		ToBucket:    &toBucket,
	}})
	r.NoError(err)
	r.EventuallyWithT(func(c *assert.CollectT) {
		current, err := client.ListReplications(ctx, &pb.ListReplicationsRequest{})
		require.NoError(c, err)
		require.Len(c, current.Replications, 1)
		require.True(c, current.Replications[0].IsInitDone)
	}, migrationTimeout, migrationPollInterval, "initial migration did not complete")

	for _, object := range []sourceObject{multipart, single} {
		for i, version := range object.versions {
			fromStat, err := from.StatObject(ctx, fromBucket, object.name, minio.StatObjectOptions{VersionID: version})
			r.NoError(err)
			toVersion := ""
			if versioned {
				toVersion = version
			}
			toStat, err := to.StatObject(ctx, toBucket, object.name, minio.StatObjectOptions{VersionID: toVersion})
			r.NoError(err, "destination keeps version %d of %q with the source version ID", i, object.name)
			r.Equal(fromStat.ETag, toStat.ETag, "ETag of %q version %d", object.name, i)
			r.Equal(fromStat.Size, toStat.Size, "size of %q version %d", object.name, i)
			r.Equal(putOpts.ContentType, toStat.ContentType, "content type of %q", object.name)
			r.Equal(putOpts.CacheControl, toStat.Metadata.Get("Cache-Control"), "cache control of %q", object.name)
			r.Equal(putOpts.UserMetadata["Origin"], toStat.UserMetadata["Origin"], "user metadata of %q", object.name)

			tags, err := to.GetObjectTagging(ctx, toBucket, object.name, minio.GetObjectTaggingOptions{VersionID: toVersion})
			r.NoError(err)
			r.Equal(putOpts.UserTags, tags.ToMap(), "tags of %q", object.name)
		}
		obj, err := to.GetObject(ctx, toBucket, object.name, minio.GetObjectOptions{})
		r.NoError(err)
		data, err := io.ReadAll(obj)
		r.NoError(err)
		r.NoError(obj.Close())
		r.True(bytes.Equal(object.data, data), "content of %q", object.name)
	}
	stat, err := from.StatObject(ctx, fromBucket, multipart.name, minio.StatObjectOptions{})
	r.NoError(err)
	r.True(strings.HasSuffix(stat.ETag, "-"+strconv.Itoa(len(sourcePartSizes))), "source ETag %q is of a multipart upload", stat.ETag)
}

func uploadParts(t *testing.T, client *minio.Core, bucket, name string, opts minio.PutObjectOptions) ([]byte, string) {
	t.Helper()
	ctx := t.Context()
	r := require.New(t)
	uploadID, err := client.NewMultipartUpload(ctx, bucket, name, opts)
	r.NoError(err)

	var data []byte
	parts := make([]minio.CompletePart, 0, len(sourcePartSizes))
	for i, size := range sourcePartSizes {
		part := randomData(t, size)
		data = append(data, part...)
		uploaded, err := client.PutObjectPart(ctx, bucket, name, uploadID, i+1, bytes.NewReader(part), int64(size), minio.PutObjectPartOptions{})
		r.NoError(err)
		parts = append(parts, minio.CompletePart{PartNumber: i + 1, ETag: uploaded.ETag})
	}
	info, err := client.CompleteMultipartUpload(ctx, bucket, name, uploadID, parts, minio.PutObjectOptions{})
	r.NoError(err)
	return data, info.VersionID
}

func randomData(t *testing.T, size int) []byte {
	t.Helper()
	data := make([]byte, size)
	_, err := rand.Read(data)
	require.NoError(t, err)
	return data
}
