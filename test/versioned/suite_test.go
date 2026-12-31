// Copyright 2025 Clyso GmbH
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

package versioned

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"

	cadmin "github.com/ceph/go-ceph/rgw/admin"
	"github.com/google/uuid"
	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack"
	kcredentials "github.com/gophercloud/gophercloud/v2/openstack/identity/v3/credentials"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/projects"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/roles"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/users"
	"github.com/minio/madmin-go/v4"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/cors"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/service/worker/copy"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
	"github.com/clyso/chorus/test/gen"
)

const (
	sourceStorage      = "source"
	destinationStorage = "destination"
	redisInstance      = "redis"
	keystoneInstance   = "keystone"
	replicationUser    = "test"

	minioBucket            = "buck"
	cephSourceBucket       = "buck1"
	cephDestinationBucket  = "buck2"
	storageUser            = "user"
	storagePassword        = "userpass"
	minioPolicy            = "readwrite"
	keystoneProject        = "test"
	keystoneCredentialType = "ec2"
	cephAccessKey          = "AKIAIOSFODNN7EXAMPLE"
	cephSecretKey          = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

	migrationTimeout      = time.Minute
	migrationPollInterval = time.Second

	preserveVersionIDs           = true
	checkSourceIDsInMetadataOnly = false

	revisionKey = "photo"
)

var legacySeed = flag.Int64("ginkgo.seed", time.Now().UnixNano(), "replay versioned migrations from earlier runs")

type migrationSuite struct {
	suite.Suite
	seed        int64
	environment *env.TestEnvironment
}

type ec2Credentials struct {
	Access string `json:"access"`
	Secret string `json:"secret"`
}

type sourceRevision struct {
	id       string
	body     string
	revision string
}

func TestEnv(t *testing.T) {
	suite.Run(t, new(migrationSuite))
}

func (s *migrationSuite) SetupSuite() {
	r := s.Require()
	seed, err := gen.TestSeedWithDefault(*legacySeed)
	r.NoError(err)

	s.seed = seed
	s.T().Logf("Replay versioned object generation with -seed=%d", seed)
}

func (s *migrationSuite) startEnvironment(components map[string]env.ComponentCreationConfig) {
	t := s.T()
	t.Helper()
	r := s.Require()
	t.Log("Starting the storage backends and password-protected Redis")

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

func (s *migrationSuite) TestMinIOPreservesObjectVersions() {
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})

	s.T().Log("Creating independent read-write users on both MinIO servers")
	source := s.minioStorage(sourceStorage)
	destination := s.minioStorage(destinationStorage)
	s.migrate(source, destination, minioBucket, minioBucket, preserveVersionIDs)
}

func (s *migrationSuite) minioStorage(instance string) s3.Storage {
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

func (s *migrationSuite) TestCephSystemUserPreservesObjectVersions() {
	r := s.Require()
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})

	s.T().Log("Creating a Ceph source user and using the system user on the destination")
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
	s.migrate(source, destination, cephSourceBucket, cephDestinationBucket, preserveVersionIDs)
}

func (s *migrationSuite) TestObjectVersionsBetweenMinIOAndCeph() {
	t := s.T()
	r := s.Require()
	s.startEnvironment(map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsMinio(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})

	minioStorage := s.minioStorage(sourceStorage)
	cfg, err := s.environment.GetCephAccessConfig(destinationStorage)
	r.NoError(err)
	cephStorage := storage(cfg.Host.LocalAddress(cfg.Port), s3.ProviderCeph, s3.CredentialsV4{
		AccessKeyID:     cfg.SystemUser,
		SecretAccessKey: cfg.SystemPassword,
	})

	minioClient, minioCore := app.CreateClient(t, minioStorage.StorageAddress, minioStorage.Credentials[replicationUser])
	cephClient, cephCore := app.CreateClient(t, cephStorage.StorageAddress, cephStorage.Credentials[replicationUser])
	client := s.startWorker(minioStorage, cephStorage)

	s.Run("minio-to-ceph", func() {
		id := &pb.ReplicationID{
			User:        replicationUser,
			FromStorage: sourceStorage,
			FromBucket:  new(minioBucket),
			ToStorage:   destinationStorage,
			ToBucket:    new(minioBucket),
		}
		s.migrateAndRestart(client, id, minioClient, cephCore, preserveVersionIDs)
	})

	s.Run("ceph-to-minio", func() {
		t := s.T()
		r := require.New(t)

		_, err := client.AddRouting(t.Context(), &pb.AddRoutingRequest{
			User:      replicationUser,
			Bucket:    new(cephSourceBucket),
			ToStorage: destinationStorage,
		})
		r.NoError(err)

		id := &pb.ReplicationID{
			User:        replicationUser,
			FromStorage: destinationStorage,
			FromBucket:  new(cephSourceBucket),
			ToStorage:   sourceStorage,
			ToBucket:    new(cephSourceBucket),
		}
		s.migrateAndRestart(client, id, cephClient, minioCore, checkSourceIDsInMetadataOnly)
	})
}

func (s *migrationSuite) migrateAndRestart(client pb.PolicyClient, id *pb.ReplicationID, from *minio.Client, to *minio.Core, preserveIDs bool) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	bucket := id.GetFromBucket()
	r.NoError(from.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}))
	r.NoError(from.EnableVersioning(ctx, bucket))

	var revisions []sourceRevision
	put := func(body, revision string) {
		t.Helper()
		opts := minio.PutObjectOptions{
			UserMetadata: map[string]string{"revision": revision},
		}
		info, err := from.PutObject(ctx, bucket, revisionKey, strings.NewReader(body), int64(len(body)), opts)
		r.NoError(err)
		r.NotEmpty(info.VersionID)

		revisions = append(revisions, sourceRevision{
			id:       info.VersionID,
			body:     body,
			revision: revision,
		})
	}

	waitForCopy := func(done int64) {
		t.Helper()
		var status *pb.Replication
		r.EventuallyWithT(func(c *assert.CollectT) {
			check := require.New(c)
			repl, err := client.GetReplication(ctx, id)
			check.NoError(err)
			check.True(repl.IsInitDone)
			check.Equal(done, repl.InitObjDone)
			status = repl
		}, migrationTimeout, migrationPollInterval, "copying %s", bucket)

		r.Zero(status.InitListFailed, "listing %s", bucket)
		r.Zero(status.InitObjFailed, "copying %s", bucket)
		r.Equal(done, status.InitObjListed)
	}

	t.Log("Migrating three versions including two with identical contents")
	put("A", "1")
	put("B", "2")
	put("B", "3")

	_, err := client.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	waitForCopy(1)
	initial := requireRevisions(t, to, id.GetToBucket(), revisions, preserveIDs)

	t.Log("Restarting after one more write of the same contents")
	put("B", "4")

	_, err = client.RestartReplication(ctx, id)
	r.NoError(err)

	waitForCopy(2)
	restarted := requireRevisions(t, to, id.GetToBucket(), revisions, preserveIDs)
	r.Equal(initial, restarted[1:], "earlier destination versions must survive restart")
}

func requireRevisions(t *testing.T, to *minio.Core, bucket string, revisions []sourceRevision, preserveIDs bool) []objectVersion {
	t.Helper()
	r := require.New(t)
	history := listHistories(t, to.Client, bucket)
	r.Len(history, 1)
	versions := history[revisionKey]
	r.Len(versions, len(revisions))

	check := func(versionID string, index int) {
		t.Helper()
		opts := minio.GetObjectOptions{VersionID: versionID}
		body, info, _, err := to.GetObject(t.Context(), bucket, revisionKey, opts)
		r.NoError(err, "reading destination version %q", versionID)

		data, err := io.ReadAll(body)
		closeErr := body.Close()
		r.NoError(err)
		r.NoError(closeErr)

		want := revisions[len(revisions)-1-index]
		r.Equal(versions[index].id, info.VersionID)
		r.Equal(want.body, string(data))
		r.Equal(want.revision, info.Metadata.Get("X-Amz-Meta-Revision"))
		r.Equal([]string{want.id}, info.Metadata.Values(copy.CChorusSourceVersionIDMetaHeader))
		if preserveIDs {
			r.Equal(want.id, info.VersionID, "the RGW system user preserves MinIO version IDs")
		}
	}

	for i, v := range versions {
		r.NoError(uuid.Validate(v.id), "destination version %q", v.id)
		check(v.id, i)
	}
	check("", 0)
	return versions
}

func (s *migrationSuite) TestCephKeystonePreservesObjectVersions() {
	t := s.T()
	t.Skip("The test runner cannot run Ceph with Keystone yet")
	r := s.Require()

	s.startEnvironment(map[string]env.ComponentCreationConfig{
		keystoneInstance: env.AsKeystone(),
		sourceStorage:    env.AsCeph(env.WithKeystone(keystoneInstance)),
	})
	ceph, err := s.environment.GetCephAccessConfig(sourceStorage)
	r.NoError(err)

	t.Log("Granting the Keystone project access to both buckets on the same Ceph endpoint")
	pair := s.keystoneCredentials(ceph)
	backend := storage(ceph.Host.LocalAddress(ceph.Port), s3.ProviderCeph, pair)
	s.migrate(backend, backend, cephSourceBucket, cephDestinationBucket, checkSourceIDsInMetadataOnly)
}

func (s *migrationSuite) keystoneCredentials(ceph *env.CephAccessConfig) s3.CredentialsV4 {
	t := s.T()
	t.Helper()
	ctx := t.Context()
	r := s.Require()
	cfg, err := s.environment.GetKeystoneAccessConfig(keystoneInstance)
	r.NoError(err)

	identityURL := url.URL{
		Scheme: "http",
		Host:   cfg.Host.LocalAddress(cfg.ExternalPort),
		Path:   "/v3",
	}
	provider, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: identityURL.String(),
		Username:         cfg.User,
		Password:         cfg.Password,
		DomainName:       cfg.DefaultDomain.Name,
		TenantName:       cfg.TenantName,
	})
	r.NoError(err)

	identity, err := openstack.NewIdentityV3(provider, gophercloud.EndpointOpts{})
	r.NoError(err)

	project, err := projects.Create(ctx, identity, projects.CreateOpts{
		DomainID: cfg.DefaultDomain.ID,
		Name:     keystoneProject,
	}).Extract()
	r.NoError(err)

	user, err := users.Create(ctx, identity, users.CreateOpts{
		Name:     storageUser,
		Password: storagePassword,
		DomainID: cfg.DefaultDomain.ID,
	}).Extract()
	r.NoError(err)

	err = roles.Assign(ctx, identity, ceph.Keystone.OperatorRole.ID, roles.AssignOpts{
		UserID:    user.ID,
		ProjectID: project.ID,
	}).ExtractErr()
	r.NoError(err)

	pair := ec2Credentials{
		Access: cephAccessKey,
		Secret: cephSecretKey,
	}
	data, err := json.Marshal(pair)
	r.NoError(err)

	_, err = kcredentials.Create(ctx, identity, kcredentials.CreateOpts{
		ProjectID: project.ID,
		UserID:    user.ID,
		Type:      keystoneCredentialType,
		Blob:      string(data),
	}).Extract()
	r.NoError(err)

	return s3.CredentialsV4{
		AccessKeyID:     pair.Access,
		SecretAccessKey: pair.Secret,
	}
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

func (s *migrationSuite) startWorker(source, destination s3.Storage) pb.PolicyClient {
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
	cfg.Features.Tagging = false
	cfg.Features.Versioning = true
	cfg.Log.Level = "warn"

	cfg.Storage = app.WorkerS3Config(sourceStorage, map[string]s3.Storage{
		sourceStorage:      source,
		destinationStorage: destination,
	})

	// Dialing and the API check share the original one-minute startup budget.
	ready, cancel := context.WithTimeout(t.Context(), migrationTimeout)
	defer cancel()
	deadline, _ := ready.Deadline()
	chorus := app.SetupChorusWithRedis(t, redis.Host.LocalAddress(redis.Port), cfg, nil)
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		_, err := chorus.ChorusClient.GetAppVersion(ready, &emptypb.Empty{})
		check.NoError(err)
	}, time.Until(deadline), migrationPollInterval, "Worker API must become ready")

	return chorus.PolicyClient
}

func (s *migrationSuite) migrate(source, destination s3.Storage, fromBucket, toBucket string, preserveIDs bool) {
	t := s.T()
	t.Helper()
	ctx := t.Context()
	r := s.Require()

	t.Log("Seeding the source bucket with versioned objects and explicit delete histories")
	generator, err := gen.NewTreeGenerator(
		gen.WithObjectGenerator[*gen.GeneratedObject](gen.NewCommonObjectGenerator(gen.WithVersioned())),
		gen.WithRandomSeed[*gen.GeneratedObject](s.seed),
	)
	r.NoError(err)
	tree, err := generator.Generate()
	r.NoError(err)

	from, _ := app.CreateClient(t, source.StorageAddress, source.Credentials[replicationUser])
	to, _ := app.CreateClient(t, destination.StorageAddress, destination.Credentials[replicationUser])

	r.NoError(from.MakeBucket(ctx, fromBucket, minio.MakeBucketOptions{}))
	r.NoError(from.EnableVersioning(ctx, fromBucket))
	r.NoError(gen.NewS3Filler(tree, from).FillBucket(ctx, fromBucket))
	if preserveIDs {
		fillHistories(t, from, fromBucket)
	}

	bucketCORS := []cors.Rule{{AllowedMethod: []string{"GET"}, AllowedOrigin: []string{"https://example.com"}, MaxAgeSeconds: 600}}
	hasCORS := source.Provider == s3.ProviderCeph
	if hasCORS {
		r.NoError(from.SetBucketCors(ctx, fromBucket, cors.NewConfig(bucketCORS)))
	}

	t.Log("Starting the Worker and waiting for initial bucket replication")
	client := s.startWorker(source, destination)
	id := &pb.ReplicationID{
		User:        replicationUser,
		FromStorage: sourceStorage,
		FromBucket:  &fromBucket,
		ToStorage:   destinationStorage,
		ToBucket:    &toBucket,
	}
	_, err = client.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	initial, err := client.ListReplications(ctx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(initial.Replications, 1)

	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		current, err := client.ListReplications(ctx, &pb.ListReplicationsRequest{})
		check.NoError(err)
		check.Len(current.Replications, 1)
		check.True(current.Replications[0].IsInitDone)
	}, migrationTimeout, migrationPollInterval, "initial migration did not complete")

	t.Log("Comparing every version, its original ID, and the order of delete markers")
	expectSameHistories(t, tree, from, fromBucket, to, toBucket, preserveIDs)
	if hasCORS {
		copied, err := to.GetBucketCors(ctx, toBucket)
		r.NoError(err)
		r.NotNil(copied)
		r.Equal(bucketCORS, copied.CORSRules)
	}
}
