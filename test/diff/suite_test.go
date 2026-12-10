package checker2

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"hash/crc32"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	cadmin "github.com/ceph/go-ceph/rgw/admin"
	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/projects"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/roles"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/users"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/containers"
	"github.com/gophercloud/gophercloud/v2/pagination"
	"github.com/minio/madmin-go/v4"
	"github.com/minio/minio-go/v7"
	mcredentials "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/rs/xid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/api"
	"github.com/clyso/chorus/pkg/config"
	chorusctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/trace"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
	"github.com/clyso/chorus/test/gen"
)

const (
	CMinioTestStorageBackend    = "minio"
	CGoFakeS3TestStorageBackend = "gofakes3"
	CCephTestStorageBackend     = "ceph"
	CSwiftTestStorageBackend    = "swift"

	CKeystoneInstance = "keystone"
	CMinioInstance    = "minio"
	CGoFakeS3Instance = "gofakes3"
	CCephInstance     = "ceph"
	CSwiftInstance    = "swift"
	CRedisInstance    = "redis"

	CStorage1Key = "storage1"
	CStorage2Key = "storage2"
	CSyncUserKey = "syncuser"

	CKeystoneUrlTemplate = "http://%s:%d/v3"

	versionedBuckets   = true
	unversionedBuckets = false
	checkReady         = false
	fixReady           = true

	diffWait             = time.Minute
	diffPoll             = 100 * time.Millisecond
	smallReportPageSize  = 10
	mediumReportPageSize = 100
	largeReportPageSize  = 1000
	purgeResultCount     = 10_000
	purgeCursor          = "continuation"

	mixedVersionPrefix  = "mixed-history/"
	mixedOverwrittenKey = mixedVersionPrefix + "overwritten"
	mixedDeletedKey     = mixedVersionPrefix + "deleted"
)

type TestDependencies struct {
	RedisConfig    *config.Redis
	ObjStoreConfig *objstore.Config
	ObjStoreClient objstore.Common
	Filler         gen.ContentFiller
}

type FakeMetricsSvc struct{}

func (r *FakeMetricsSvc) Count(_ chorusctx.Flow, _ string, _ string) {}

func (r *FakeMetricsSvc) Upload(_ chorusctx.Flow, _ string, _ string, _ int) {}

func (r *FakeMetricsSvc) Download(_ chorusctx.Flow, _ string, _ string, _ int) {}

func setupEnvWithMinio(ctx context.Context, localTestEnv *env.TestEnvironment, tree *gen.Tree[*gen.GeneratedObject], credGen *gen.CredentialsGenerator) (*TestDependencies, error) {
	minioAccessConfig, err := localTestEnv.GetMinioAccessConfig(CMinioInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get minio env config: %w", err)
	}

	minioS3Endpoint := fmt.Sprintf("%s:%d", minioAccessConfig.Host.Local, minioAccessConfig.S3Port.Forwarded)
	minioAdminClient, err := madmin.NewWithOptions(minioS3Endpoint, &madmin.Options{
		Creds:  mcredentials.NewStaticV4(minioAccessConfig.User, minioAccessConfig.Password, ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create minio admin config: %w", err)
	}

	ec2Creds := credGen.GenerateEC2Credentials()
	err = minioAdminClient.AddUser(ctx, ec2Creds.Access, ec2Creds.Secret)
	if err != nil {
		return nil, fmt.Errorf("unable to add user: %w", err)
	}

	_, err = minioAdminClient.AttachPolicy(ctx, madmin.PolicyAssociationReq{
		Policies: []string{"readwrite"},
		User:     ec2Creds.Access,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to attach user policy: %w", err)
	}

	minioUserClient, err := minio.New(minioS3Endpoint, &minio.Options{
		Creds:  mcredentials.NewStaticV4(ec2Creds.Access, ec2Creds.Secret, ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create user client: %w", err)
	}

	storageUrl := fmt.Sprintf("http://%s", minioS3Endpoint)
	storageAddress := s3.StorageAddress{
		Address:  storageUrl,
		Provider: s3.ProviderMinIO,
	}
	syncUserCredentials := s3.CredentialsV4{
		AccessKeyID:     ec2Creds.Access,
		SecretAccessKey: ec2Creds.Secret,
	}
	s3Storages := map[string]s3.Storage{
		CStorage1Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]s3.CredentialsV4{
				CSyncUserKey: syncUserCredentials,
			},
		},
		CStorage2Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]s3.CredentialsV4{
				CSyncUserKey: syncUserCredentials,
			},
		},
	}

	redisAccessConfig, err := localTestEnv.GetRedisAccessConfig(CRedisInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get redis config: %w", err)
	}

	redisAddress := fmt.Sprintf("%s:%d", redisAccessConfig.Host.Local, redisAccessConfig.Port.Forwarded)
	redisConfig := &config.Redis{
		Addresses: []string{redisAddress},
		Password:  redisAccessConfig.Password,
	}

	objstoreConfig := app.WorkerS3Config(CStorage1Key, s3Storages)
	filler := gen.NewS3Filler(tree, minioUserClient)

	metricsSvc := &FakeMetricsSvc{}
	s3ClientSet, err := s3client.NewClient(ctx, metricsSvc, storageAddress, syncUserCredentials, "", "")
	if err != nil {
		return nil, fmt.Errorf("unable to create s3 client set: %w", err)
	}

	return &TestDependencies{
		ObjStoreConfig: &objstoreConfig,
		ObjStoreClient: objstore.WrapS3common(s3ClientSet),
		Filler:         filler,
		RedisConfig:    redisConfig,
	}, nil
}

func setupEnvWithGoFakeS3(ctx context.Context, localTestEnv *env.TestEnvironment, tree *gen.Tree[*gen.GeneratedObject], _ *gen.CredentialsGenerator) (*TestDependencies, error) {
	fakeAccessConfig, err := localTestEnv.GetGoFakeS3AccessConfig(CGoFakeS3Instance)
	if err != nil {
		return nil, fmt.Errorf("unable to get gofakes3 env config: %w", err)
	}

	syncUserCredentials := s3.CredentialsV4{
		AccessKeyID:     fakeAccessConfig.AccessToken,
		SecretAccessKey: fakeAccessConfig.SecretToken,
	}

	userClient, err := minio.New(fakeAccessConfig.Host, &minio.Options{
		Creds:  mcredentials.NewStaticV4(syncUserCredentials.AccessKeyID, syncUserCredentials.SecretAccessKey, ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create user client: %w", err)
	}

	storageAddress := s3.StorageAddress{
		Address:  fmt.Sprintf("http://%s", fakeAccessConfig.Host),
		Provider: s3.ProviderOther,
	}
	s3Storages := map[string]s3.Storage{
		CStorage1Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]s3.CredentialsV4{
				CSyncUserKey: syncUserCredentials,
			},
		},
		CStorage2Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]s3.CredentialsV4{
				CSyncUserKey: syncUserCredentials,
			},
		},
	}

	redisAccessConfig, err := localTestEnv.GetRedisAccessConfig(CRedisInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get redis config: %w", err)
	}

	redisAddress := fmt.Sprintf("%s:%d", redisAccessConfig.Host.Local, redisAccessConfig.Port.Forwarded)
	redisConfig := &config.Redis{
		Addresses: []string{redisAddress},
		Password:  redisAccessConfig.Password,
	}

	objstoreConfig := app.WorkerS3Config(CStorage1Key, s3Storages)

	metricsSvc := &FakeMetricsSvc{}
	s3ClientSet, err := s3client.NewClient(ctx, metricsSvc, storageAddress, syncUserCredentials, "", "")
	if err != nil {
		return nil, fmt.Errorf("unable to create s3 client set: %w", err)
	}

	return &TestDependencies{
		ObjStoreConfig: &objstoreConfig,
		ObjStoreClient: objstore.WrapS3common(s3ClientSet),
		Filler:         gen.NewS3Filler(tree, userClient, gen.WithUnsignedPayload()),
		RedisConfig:    redisConfig,
	}, nil
}

func setupEnvWithCeph(ctx context.Context, localTestEnv *env.TestEnvironment, tree *gen.Tree[*gen.GeneratedObject], credGen *gen.CredentialsGenerator) (*TestDependencies, error) {
	cephAccessConfig, err := localTestEnv.GetCephAccessConfig(CCephInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get ceph config: %w", err)
	}

	cephAdminEndpoint := fmt.Sprintf("http://%s:%d", cephAccessConfig.Host.Local, cephAccessConfig.Port.Forwarded)
	cephAdminClient, err := cadmin.New(cephAdminEndpoint, cephAccessConfig.SystemUser, cephAccessConfig.SystemPassword, nil)
	if err != nil {
		return nil, fmt.Errorf("unable to get ceph admin client: %w", err)
	}

	usernamePassword := credGen.GenerateUsernamePassword()
	ec2Creds := credGen.GenerateEC2Credentials()
	cephUser := cadmin.User{
		ID:          usernamePassword.Username,
		DisplayName: usernamePassword.Username,
		Keys: []cadmin.UserKeySpec{
			{
				AccessKey: ec2Creds.Access,
				SecretKey: ec2Creds.Secret,
			},
		},
	}
	createdCephUser, err := cephAdminClient.CreateUser(ctx, cephUser)
	if err != nil {
		return nil, fmt.Errorf("unable to create user: %w", err)
	}

	if len(createdCephUser.Keys) == 0 {
		return nil, fmt.Errorf("user %s has no keys", usernamePassword.Username)
	}

	createdCephUserAccessKey := createdCephUser.Keys[0].AccessKey
	createdCephUserSecretKey := createdCephUser.Keys[0].SecretKey

	minioS3Endpoint := fmt.Sprintf("%s:%d", cephAccessConfig.Host.Local, cephAccessConfig.Port.Forwarded)
	minioUserClient, err := minio.New(minioS3Endpoint, &minio.Options{
		Creds:  mcredentials.NewStaticV4(createdCephUserAccessKey, createdCephUserSecretKey, ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create user client: %w", err)
	}

	storageURL := fmt.Sprintf("http://%s", minioS3Endpoint)
	storageAddress := s3.StorageAddress{
		Address:  storageURL,
		Provider: s3.ProviderCeph,
	}
	syncUserCredentials := s3.CredentialsV4{
		AccessKeyID:     createdCephUserAccessKey,
		SecretAccessKey: createdCephUserSecretKey,
	}
	s3Storages := map[string]s3.Storage{
		CStorage1Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]s3.CredentialsV4{
				CSyncUserKey: syncUserCredentials,
			},
		},
		CStorage2Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]s3.CredentialsV4{
				CSyncUserKey: syncUserCredentials,
			},
		},
	}

	redisAccessConfig, err := localTestEnv.GetRedisAccessConfig(CRedisInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get redis config: %w", err)
	}

	redisAddress := fmt.Sprintf("%s:%d", redisAccessConfig.Host.Local, redisAccessConfig.Port.Forwarded)
	redisConfig := &config.Redis{
		Addresses: []string{redisAddress},
		Password:  redisAccessConfig.Password,
	}

	objstoreConfig := app.WorkerS3Config(CStorage1Key, s3Storages)
	filler := gen.NewS3Filler(tree, minioUserClient)

	metricsSvc := &FakeMetricsSvc{}
	s3ClientSet, err := s3client.NewClient(ctx, metricsSvc, storageAddress, syncUserCredentials, "", "")
	if err != nil {
		return nil, fmt.Errorf("unable to create s3 client set: %w", err)
	}

	return &TestDependencies{
		ObjStoreConfig: &objstoreConfig,
		ObjStoreClient: objstore.WrapS3common(s3ClientSet),
		Filler:         filler,
		RedisConfig:    redisConfig,
	}, nil
}

func setupEnvWithSwift(ctx context.Context, localTestEnv *env.TestEnvironment, tree *gen.Tree[*gen.GeneratedObject], credGen *gen.CredentialsGenerator) (*TestDependencies, error) {
	keystoneAccessConfig, err := localTestEnv.GetKeystoneAccessConfig(CKeystoneInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to create access config: %w", err)
	}
	swiftAccessConfig, err := localTestEnv.GetSwiftAccessConfig(CSwiftInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get swift config: %w", err)
	}

	keystoneUrl := fmt.Sprintf(CKeystoneUrlTemplate, keystoneAccessConfig.Host.Local, keystoneAccessConfig.ExternalPort.Forwarded)
	providerClient, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: keystoneUrl,
		Username:         keystoneAccessConfig.User,
		Password:         keystoneAccessConfig.Password,
		DomainName:       keystoneAccessConfig.DefaultDomain.Name,
		TenantName:       keystoneAccessConfig.TenantName,
		AllowReauth:      true,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to get admin client: %w", err)
	}

	identityClient, err := openstack.NewIdentityV3(providerClient, gophercloud.EndpointOpts{})
	if err != nil {
		return nil, fmt.Errorf("unable to get identity client: %w", err)
	}

	newProjectName := credGen.GenerateKeystoneName()
	newProject, err := projects.Create(ctx, identityClient, projects.CreateOpts{
		DomainID: keystoneAccessConfig.DefaultDomain.ID,
		Name:     newProjectName,
	}).Extract()
	if err != nil {
		return nil, fmt.Errorf("unable to create project: %w", err)
	}

	newUsernamePassword := credGen.GenerateUsernamePassword()
	newUser, err := users.Create(ctx, identityClient, users.CreateOpts{
		Name:     newUsernamePassword.Username,
		Password: newUsernamePassword.Password,
		DomainID: keystoneAccessConfig.DefaultDomain.ID,
	}).Extract()
	if err != nil {
		return nil, fmt.Errorf("unable to create user: %w", err)
	}

	if err = roles.Assign(ctx, identityClient, swiftAccessConfig.Keystone.OperatorRole.ID, roles.AssignOpts{
		UserID:    newUser.ID,
		ProjectID: newProject.ID,
	}).ExtractErr(); err != nil {
		return nil, fmt.Errorf("unable to assign role: %w", err)
	}

	storageAddress := swift.StorageAddress{
		StorageEndpointName: swiftAccessConfig.Keystone.EndpointName,
		StorageEndpointType: swiftAccessConfig.Keystone.ServiceType,
		AuthURL:             keystoneUrl,
	}

	storageCredentials := swift.Credentials{
		Username:   newUsernamePassword.Username,
		Password:   newUsernamePassword.Password,
		DomainName: keystoneAccessConfig.DefaultDomain.Name,
		TenantName: newProjectName,
	}

	swiftUserClient, err := swift.NewClient(ctx, storageAddress, storageCredentials)
	if err != nil {
		return nil, fmt.Errorf("unable to create swift client: %w", err)
	}

	paginator := containers.List(swiftUserClient, containers.ListOpts{})
	paginator.EachPage(ctx, func(ctx context.Context, p pagination.Page) (bool, error) {
		return false, nil
	})

	swiftStorages := map[string]swift.Storage{
		CStorage1Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]swift.Credentials{
				CSyncUserKey: storageCredentials,
			},
		},
		CStorage2Key: {
			StorageAddress: storageAddress,
			Credentials: map[string]swift.Credentials{
				CSyncUserKey: storageCredentials,
			},
		},
	}

	redisAccessConfig, err := localTestEnv.GetRedisAccessConfig(CRedisInstance)
	if err != nil {
		return nil, fmt.Errorf("unable to get redis config: %w", err)
	}

	redisAddress := fmt.Sprintf("%s:%d", redisAccessConfig.Host.Local, redisAccessConfig.Port.Forwarded)
	redisConfig := &config.Redis{
		Addresses: []string{redisAddress},
		Password:  redisAccessConfig.Password,
	}

	objstoreConfig := app.WorkerSwiftConfig(CStorage1Key, swiftStorages)
	filler := gen.NewSwiftFiller(tree, swiftUserClient)

	return &TestDependencies{
		ObjStoreConfig: &objstoreConfig,
		ObjStoreClient: objstore.WrapSwiftCommon(swiftUserClient),
		Filler:         filler,
		RedisConfig:    redisConfig,
	}, nil
}

func newWorkerConfig(objStoreConfig *objstore.Config, redisConfig *config.Redis, grpcPort int, httpPort int) *worker.Config {
	workerConf := &worker.Config{
		Common: config.Common{
			Features: &features.Config{
				ACL:        false,
				Tagging:    false,
				Versioning: true,
			},
			Log: &log.Config{
				Level: "warn",
			},
			Redis: redisConfig,
			Metrics: &metrics.Config{
				Enabled: false,
			},
			Trace: &trace.Config{
				Enabled: false,
			},
		},
		Concurrency: 10,
		Lock: &worker.Lock{
			Overlap: time.Second,
		},
		Worker:  &app.WorkerRetryConf,
		Storage: *objStoreConfig,
		Api: &api.Config{
			Enabled:  true,
			GrpcPort: grpcPort,
			HttpPort: httpPort,
		},
	}

	return workerConf
}

type diffSuite struct {
	suite.Suite
	backend         string
	seed            int64
	tree            *gen.Tree[*gen.GeneratedObject]
	rnd             *gen.Rnd
	picker          *gen.TreeRandomElementPicker[*gen.GeneratedObject]
	redisConfig     *config.Redis
	diffClient      pb.DiffClient
	storeClient     objstore.Common
	filler          gen.ContentFiller
	emptyPutOptions []objstore.PutObjectOption
}

var diffStorage = flag.String("diff.storage", CMinioTestStorageBackend, "comma-separated storage backends to test in order (minio, ceph, gofakes3, swift)")

func TestSuite(t *testing.T) {
	r := require.New(t)
	supported := []string{CMinioTestStorageBackend, CCephTestStorageBackend, CGoFakeS3TestStorageBackend, CSwiftTestStorageBackend}
	backends := strings.Split(*diffStorage, ",")
	for i, value := range backends {
		backend := strings.TrimSpace(value)
		r.Contains(supported, backend, "unknown diff storage backend %q", backend)
		r.NotContains(backends[:i], backend, "duplicate diff storage backend %q", backend)
		backends[i] = backend
	}

	seed, err := gen.TestSeed()
	r.NoError(err)
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			suite.Run(t, &diffSuite{backend: backend, seed: seed})
		})
	}
}

func (s *diffSuite) SetupSuite() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	components := map[string]env.ComponentCreationConfig{CRedisInstance: env.AsRedis()}
	var setup func(context.Context, *env.TestEnvironment, *gen.Tree[*gen.GeneratedObject], *gen.CredentialsGenerator) (*TestDependencies, error)
	switch s.backend {
	case CMinioTestStorageBackend:
		components[CMinioInstance] = env.AsMinio()
		setup = setupEnvWithMinio
	case CGoFakeS3TestStorageBackend:
		components[CGoFakeS3Instance] = env.AsGoFakeS3()
		// Unsigned uploads give gofakes3 a content length for empty objects.
		s.emptyPutOptions = []objstore.PutObjectOption{objstore.WithUnsignedPayload()}
		setup = setupEnvWithGoFakeS3
	case CCephTestStorageBackend:
		components[CCephInstance] = env.AsCeph()
		setup = setupEnvWithCeph
	case CSwiftTestStorageBackend:
		components[CKeystoneInstance] = env.AsKeystone()
		components[CSwiftInstance] = env.AsSwift(CKeystoneInstance)
		setup = setupEnvWithSwift
	}

	t.Logf("replay with -diff.storage=%s -seed=%d", s.backend, s.seed)
	rnd := gen.NewRnd(s.seed)
	objGen := gen.NewCommonObjectGenerator(gen.WithVersioned(), gen.WithVersionRange(2, 10))
	treeGen, err := gen.NewTreeGenerator(gen.WithObjectGenerator(objGen), gen.WithRnd[*gen.GeneratedObject](rnd), gen.WithForceTargetDepth[*gen.GeneratedObject]())
	r.NoError(err)
	s.tree, err = treeGen.Generate()
	r.NoError(err)

	// Stop the worker before terminating storage and Redis with a live context.
	fixtureCtx, cancelFixture := context.WithCancel(context.WithoutCancel(ctx))
	t.Cleanup(cancelFixture)
	fixture, err := env.NewTestEnvironment(fixtureCtx, components)
	r.NoError(err)
	t.Cleanup(func() { r.NoError(fixture.Terminate(fixtureCtx)) })
	testDependencies, err := setup(fixtureCtx, fixture, s.tree, gen.NewCredentialsGenerator(rnd))
	r.NoError(err)
	r.NoError(testDependencies.ObjStoreConfig.Validate())
	s.redisConfig = testDependencies.RedisConfig
	s.storeClient = testDependencies.ObjStoreClient
	s.filler = testDependencies.Filler

	grpcPort, err := env.RandomFreePort()
	r.NoError(err)
	httpPort, err := env.RandomFreePort()
	r.NoError(err)
	workerConf := newWorkerConfig(testDependencies.ObjStoreConfig, testDependencies.RedisConfig, grpcPort, httpPort)
	workerCtx, cancelWorker := context.WithCancel(fixtureCtx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- worker.Start(workerCtx, dom.AppInfo{Version: "test", App: "worker", AppID: xid.New().String()}, workerConf)
	}()
	t.Cleanup(func() {
		cancelWorker()
		if err := <-workerDone; util.IsServerError(err) {
			r.NoError(err)
		}
	})

	conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", grpcPort),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time: 10 * time.Second, Timeout: time.Second, PermitWithoutStream: true,
		}),
	)
	r.NoError(err)
	t.Cleanup(func() { r.NoError(conn.Close()) })
	s.diffClient = pb.NewDiffClient(conn)
	chorusClient := pb.NewChorusClient(conn)
	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		_, err := chorusClient.GetAppVersion(workerCtx, &emptypb.Empty{})
		r.NoError(err)
	}, diffWait, time.Second)
}

func (s *diffSuite) SetupTest() {
	// Give each method a reproducible fixture independent of test selection or order.
	s.rnd = gen.NewRnd(s.seed)
	s.picker = gen.NewTreeRandomElementPicker(s.tree, s.rnd)
}

func (s *diffSuite) createBuckets(versioned bool) []*pb.MigrateLocation {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	t.Logf("creating and filling source and destination buckets (versioned=%t)", versioned)
	bucketID := crc32.ChecksumIEEE([]byte(path.Base(t.Name())))
	locations := []*pb.MigrateLocation{
		{Storage: CStorage1Key, Bucket: fmt.Sprintf("diff-%08x-source", bucketID)},
		{Storage: CStorage2Key, Bucket: fmt.Sprintf("diff-%08x-target", bucketID)},
	}
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
		if versioned {
			r.NoError(s.storeClient.EnableBucketVersioning(ctx, location.Bucket))
			r.NoError(s.filler.FillBucket(ctx, location.Bucket))
		} else {
			r.NoError(s.filler.FillBucketWithLastVersions(ctx, location.Bucket))
		}
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), diffWait)
		defer cancel()
		_, err := s.diffClient.DeleteReport(cleanupCtx, &pb.DiffCheckRequest{Locations: locations})
		r.NoError(err)
	})
	return locations
}

func (s *diffSuite) waitForReport(locations []*pb.MigrateLocation, waitForFix bool) *pb.DiffCheck {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	var check *pb.DiffCheck
	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		report, err := s.diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
		r.NoError(err)
		r.True(report.GetCheck().GetReady(), "waiting for diff check")
		if waitForFix {
			r.True(report.Check.FixReady, "waiting for diff fix")
		}
		check = report.Check
	}, diffWait, diffPoll)
	return check
}

func (s *diffSuite) startCheck(locations []*pb.MigrateLocation, req *pb.StartDiffCheckRequest) *pb.DiffCheck {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	req.Locations = locations
	req.User = CSyncUserKey
	_, err := s.diffClient.Start(ctx, req)
	r.NoError(err)
	return s.waitForReport(locations, checkReady)
}

func (s *diffSuite) fixFromSource(locations []*pb.MigrateLocation) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	_, err := s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{Locations: locations, SourceIndex: 0})
	r.NoError(err)
	s.waitForReport(locations, fixReady)
}

func (s *diffSuite) recheck(locations []*pb.MigrateLocation) *pb.DiffCheck {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	_, err := s.diffClient.Restart(ctx, &pb.DiffCheckRequest{Locations: locations})
	r.NoError(err)
	return s.waitForReport(locations, checkReady)
}

func (s *diffSuite) reportEntries(locations []*pb.MigrateLocation, pageSize uint64) []*pb.DiffCheckReportEntry {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	request := &pb.GetDiffCheckReportEntriesRequest{Locations: locations, PageSize: pageSize}
	var entries []*pb.DiffCheckReportEntry
	for {
		page, err := s.diffClient.GetReportEntries(ctx, request)
		r.NoError(err)
		entries = append(entries, page.Entries...)
		if page.Cursor == 0 {
			return entries
		}
		request.Cursor = page.Cursor
	}
}

func (s *diffSuite) waitForObject(key string, want bool, buckets ...string) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		for _, bucket := range buckets {
			exists, err := s.storeClient.ObjectExists(ctx, bucket, key)
			r.NoError(err)
			r.Equal(want, exists, "existence of %s/%s", bucket, key)
		}
	}, diffWait, diffPoll)
}

func (s *diffSuite) waitForSizes(locations []*pb.MigrateLocation, key string, sourceSize, targetSize uint64) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		for i, want := range []uint64{sourceSize, targetSize} {
			bucket := locations[i].Bucket
			info, err := s.storeClient.ObjectInfo(ctx, bucket, key)
			r.NoError(err)
			r.Equal(want, info.Size, "size of %s/%s", bucket, key)
		}
	}, diffWait, diffPoll)
}

func (s *diffSuite) removeVersion(bucket, key string, versionIndex int) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	versionID := ""
	for info, err := range s.storeClient.ListObjects(ctx, bucket, objstore.WithPrefix(key), objstore.WithVersions()) {
		r.NoError(err)
		if info.Key != key {
			continue
		}
		if versionIndex == 0 {
			versionID = info.VersionID
			break
		}
		versionIndex--
	}
	r.NotEmpty(versionID)
	r.NoError(s.storeClient.RemoveObject(ctx, bucket, key, objstore.WithVersionID(versionID)))
	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		exists, err := s.storeClient.ObjectExists(ctx, bucket, key, objstore.WithVersionID(versionID))
		r.NoError(err)
		r.False(exists, "version %s of %s/%s still exists", versionID, bucket, key)
	}, diffWait, diffPoll)
}

func (s *diffSuite) requireVersionDeletion() {
	t := s.T()
	t.Helper()
	if s.backend == CGoFakeS3TestStorageBackend {
		t.Skip("gofakes3 ignores deletion of a single object version")
	}
}

func (s *diffSuite) requireErrorReason(err error, code codes.Code, reason string) {
	s.T().Helper()
	r := s.Require()
	st := status.Convert(err)
	r.Equal(code, st.Code())
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			r.Contains(info.Reason, reason)
			return
		}
	}
	r.Fail("missing ErrorInfo", "%v", err)
}

func (s *diffSuite) TestPurgeRejectsMalformedLocations() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	t.Log("purging reports with missing or incomplete locations")
	source := &pb.MigrateLocation{Storage: CStorage1Key, Bucket: "bucket"}
	for _, locations := range [][]*pb.MigrateLocation{
		{source},
		{source, nil},
		{source, {Storage: CStorage2Key}},
		{source, {Bucket: source.Bucket}},
	} {
		_, err := s.diffClient.DeleteReport(ctx, &pb.DiffCheckRequest{Locations: locations})
		r.Equal(codes.InvalidArgument, status.Code(err), "locations %v", locations)
	}
}

func (s *diffSuite) TestSavedCheckUntilRecheck() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("requesting a fix before the first check")
	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	_, err := s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{Locations: locations})
	s.requireErrorReason(err, codes.NotFound, "no saved diff report")

	t.Log("saving a check for identical buckets and verifying that it needs no fix")
	checkRequest := &pb.StartDiffCheckRequest{
		Locations: locations,
		User:      CSyncUserKey,
	}
	_, err = s.diffClient.Start(ctx, checkRequest)
	r.NoError(err)

	check := s.waitForReport(locations, checkReady)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	entries := s.reportEntries(locations, smallReportPageSize)
	r.Len(entries, 0)

	_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)

	t.Log("removing a destination object and retrying Start with the original and changed settings")
	removedKey := s.picker.RandomLeafValue().GetFullPath()
	err = s.storeClient.RemoveObject(ctx, locations[1].Bucket, removedKey)
	r.NoError(err)
	_, err = s.diffClient.Start(ctx, checkRequest)
	r.Equal(codes.AlreadyExists, status.Code(err))
	checkRequest.IgnoreEtags = true
	_, err = s.diffClient.Start(ctx, checkRequest)
	r.Equal(codes.AlreadyExists, status.Code(err))
	report, err := s.diffClient.GetReport(ctx, reportRequest)
	r.NoError(err)
	r.True(report.Check.Consistent)
	r.False(report.Check.IgnoreEtags)

	t.Log("rechecking the saved locations for the missing object")
	_, err = s.diffClient.Restart(ctx, reportRequest)
	r.NoError(err)
	r.False(s.waitForReport(locations, checkReady).Consistent)
	entries = s.reportEntries(locations, mediumReportPageSize)
	r.Len(entries, 1)
	r.Equal(removedKey, entries[0].Object)
	r.Len(entries[0].StorageEntries, 1)
	r.Equal(CStorage1Key, entries[0].StorageEntries[0].Storage)
}

func (s *diffSuite) TestUnversionedSourceVersionedDestination() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("overwriting and deleting objects with versioning enabled only at the destination")
	err := s.storeClient.EnableBucketVersioning(ctx, locations[1].Bucket)
	r.NoError(err)

	put := func(bucket, key, content string) {
		t.Helper()
		err := s.storeClient.PutObject(ctx, bucket, key, bytes.NewBufferString(content), uint64(len(content)))
		r.NoError(err)
	}
	for _, bucket := range []string{locations[0].Bucket, locations[1].Bucket} {
		put(bucket, mixedOverwrittenKey, "previous")
		put(bucket, mixedOverwrittenKey, "current")
		put(bucket, mixedDeletedKey, "removed")
		err := s.storeClient.RemoveObject(ctx, bucket, mixedDeletedKey)
		r.NoError(err)
	}

	t.Log("checking the destination retained both overwritten versions and the delete marker")
	var versions, markers []string
	for object, err := range s.storeClient.ListObjects(ctx, locations[1].Bucket, objstore.WithPrefix(mixedVersionPrefix), objstore.WithVersions()) {
		r.NoError(err)
		if object.IsDeleteMarker {
			markers = append(markers, object.Key)
		} else {
			versions = append(versions, object.Key)
		}
	}
	r.ElementsMatch([]string{mixedOverwrittenKey, mixedOverwrittenKey, mixedDeletedKey}, versions)
	r.ElementsMatch([]string{mixedDeletedKey}, markers)

	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	expectReport := func(consistent bool) {
		t.Helper()
		check := s.waitForReport(locations, checkReady)
		r.False(check.Versioned)
		r.Equal(consistent, check.Consistent)
	}

	t.Log("comparing current objects against the versioned destination")
	_, err = s.diffClient.Start(ctx, &pb.StartDiffCheckRequest{Locations: locations, User: CSyncUserKey})
	r.NoError(err)
	expectReport(true)
	r.Empty(s.reportEntries(locations, mediumReportPageSize))

	t.Log("removing the current source object and rechecking the destination-only entry")
	err = s.storeClient.RemoveObject(ctx, locations[0].Bucket, mixedOverwrittenKey)
	r.NoError(err)
	_, err = s.diffClient.Restart(ctx, reportRequest)
	r.NoError(err)
	expectReport(false)
	entries := s.reportEntries(locations, mediumReportPageSize)
	r.Len(entries, 1)
	r.Equal(mixedOverwrittenKey, entries[0].Object)
	r.Len(entries[0].StorageEntries, 1)
	r.Equal(CStorage2Key, entries[0].StorageEntries[0].Storage)
	r.Empty(entries[0].StorageEntries[0].VersionId)
}

func (s *diffSuite) TestUnversionedCompareSizes() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("writing equal-sized objects with different contents")
	joint := s.picker.RandomJointValue()
	jointPath := joint.GetFullPath()

	objectPath := jointPath + "filewithdiffetag"

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
	r.NoError(err)

	s.waitForObject(objectPath, true, locations[0].Bucket, locations[1].Bucket)

	t.Log("comparing object sizes with ETag checks disabled")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{IgnoreEtags: true})
	r.True(check.Consistent)
	r.True(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	r.Empty(s.reportEntries(locations, smallReportPageSize))

	t.Log("requesting a fix for a consistent report")
	_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)
}

func (s *diffSuite) TestUnversionedCompareNames() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("writing different-sized objects with the same name")
	joint := s.picker.RandomJointValue()
	jointPath := joint.GetFullPath()

	objectPath := jointPath + "filewithdiffetag"

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, bytes.NewReader([]byte{5, 6, 7, 8, 9}), 5)
	r.NoError(err)

	s.waitForObject(objectPath, true, locations[0].Bucket, locations[1].Bucket)

	t.Log("comparing object names with size and ETag checks disabled")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{IgnoreSizes: true})
	r.True(check.Consistent)
	r.True(check.IgnoreEtags)
	r.True(check.IgnoreSizes)
	r.False(check.Versioned)

	r.Empty(s.reportEntries(locations, smallReportPageSize))

	t.Log("requesting a fix for a consistent report")
	_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)
}

func (s *diffSuite) TestUnversionedMissingObject() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("removing an object from the destination")
	leaf := s.picker.RandomLeafValue()
	leafPath := leaf.GetFullPath()

	s.waitForObject(leafPath, true, locations[1].Bucket)

	err := s.storeClient.RemoveObject(ctx, locations[1].Bucket, leafPath)
	r.NoError(err)

	s.waitForObject(leafPath, false, locations[1].Bucket)

	t.Log("checking the report entries for the missing object")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.Len(entries, 1)

	for _, entry := range entries {
		r.Equal(leafPath, entry.Object)
		r.Len(entry.StorageEntries, 1)
		r.Equal(CStorage1Key, entry.StorageEntries[0].Storage)
		r.Empty(entry.StorageEntries[0].VersionId)
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(leafPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)
}

func (s *diffSuite) TestUnversionedMissingDirectory() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("removing a directory and its contents from the destination")
	jointSubtree := s.picker.RandomJointSubtree()
	subtreeObjects := slices.Collect(jointSubtree.WidthFirstValueIterator().Must())
	objectNamesToRemove := make([]string, 0, len(subtreeObjects))
	for _, subtreeObject := range subtreeObjects {
		objectNamesToRemove = append(objectNamesToRemove, subtreeObject.GetFullPath())
	}
	jointPath := objectNamesToRemove[0]
	slices.Reverse(objectNamesToRemove)

	s.waitForObject(jointPath, true, locations[1].Bucket)

	err := s.storeClient.RemoveObjectsSingleErr(ctx, locations[1].Bucket, objectNamesToRemove)
	r.NoError(err)

	s.waitForObject(jointPath, false, locations[1].Bucket)

	t.Log("checking the report entries for the missing subtree")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.Len(entries, len(objectNamesToRemove))

	for _, entry := range entries {
		r.True(strings.HasPrefix(entry.Object, jointPath), "%q must have prefix %q", entry.Object, jointPath)
		r.Len(entry.StorageEntries, 1)
		r.Equal(CStorage1Key, entry.StorageEntries[0].Storage)
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(jointPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)
}

func (s *diffSuite) TestUnversionedMissingEmptyDirectory() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("creating an empty directory marker only at the source")
	joint := s.picker.RandomJointValue()
	jointPath := joint.GetFullPath()

	emptyDirPath := jointPath + "emptydirectory/"

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, emptyDirPath, bytes.NewReader([]byte{}), 0, s.emptyPutOptions...)
	r.NoError(err)

	s.waitForObject(emptyDirPath, true, locations[0].Bucket)

	t.Log("checking the report for the missing directory marker")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.Len(entries, 1)

	for _, entry := range entries {
		r.Equal(emptyDirPath, entry.Object)
		r.Len(entry.StorageEntries, 1)
		r.Equal(CStorage1Key, entry.StorageEntries[0].Storage)
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(emptyDirPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)
}

func (s *diffSuite) TestUnversionedDifferentETags() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("writing equal-sized objects with different contents")
	joint := s.picker.RandomJointValue()
	jointPath := joint.GetFullPath()

	objectPath := jointPath + "filewithdiffetag"

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
	r.NoError(err)

	s.waitForObject(objectPath, true, locations[0].Bucket, locations[1].Bucket)

	t.Log("checking for two report entries for the changed object")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.Len(entries, 2)

	for _, entry := range entries {
		r.Equal(objectPath, entry.Object)
		r.NotEmpty(entry.StorageEntries)
		for _, storageEntry := range entry.StorageEntries {
			r.Contains([]string{CStorage1Key, CStorage2Key}, storageEntry.Storage)
			r.Empty(storageEntry.VersionId)
		}
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(objectPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)
}

func (s *diffSuite) TestVersionedPurgeLargeReport() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(versionedBuckets)

	t.Log("saving a consistent report for the versioned buckets")
	checkRequest := &pb.StartDiffCheckRequest{
		Locations: locations,
		User:      CSyncUserKey,
	}
	_, err := s.diffClient.Start(ctx, checkRequest)
	r.NoError(err)

	check := s.waitForReport(locations, checkReady)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	entries := s.reportEntries(locations, smallReportPageSize)
	r.Len(entries, 0)

	_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)

	t.Log("seeding a large completed report")
	configDB := util.NewRedis(s.redisConfig, s.redisConfig.ConfigDB)
	defer func() { r.NoError(configDB.Close()) }()

	source := entity.NewDiffLocation(locations[0].Storage, locations[0].Bucket)
	target := entity.NewDiffLocation(locations[1].Storage, locations[1].Bucket)
	id := entity.NewDiffID(source, target)

	sets := store.NewDiffSetStore(configDB)
	entry := entity.NewVersionedDiffSetEntry(source, "purge-version")
	storageCount := uint8(len(id.Locations))
	exec := sets.GroupExecutor()
	queued := sets.WithExecutor(exec)
	for i := range purgeResultCount {
		result := entity.NewVersionedNameDiffSetID(id, "purge:object/"+strconv.Itoa(i), 0)
		queued.AddOp(ctx, result, entry, storageCount)
	}
	r.NoError(exec.Exec(ctx))
	tokens, err := store.DiffIDToTokensConverter(id)
	r.NoError(err)
	keys, err := configDB.Keys(ctx, sets.MakeWildcardSelector(tokens...)).Result()
	r.NoError(err)
	r.Len(keys, purgeResultCount)

	cursors := store.NewDiffListStateStore(configDB)
	cursor := entity.NewDiffObjectID(id, source.Storage, source.Bucket, "purge/")
	r.NoError(cursors.Set(ctx, cursor, purgeCursor))
	// Historical listing cursors omit the bucket field.
	legacyCursor := "cc:listed:" + tokens[0] + ":" + source.Storage + ":purge/"
	r.NoError(configDB.Set(ctx, legacyCursor, purgeCursor, 0).Err())
	fix := entity.NewDiffFixID(id, target.Storage)
	copies := store.NewDiffFixCopySetStore(configDB)
	_, err = copies.Add(ctx, fix, entity.NewDiffFixCopyObject("copy", false))
	r.NoError(err)
	removes := store.NewDiffFixRemoveSetStore(configDB)
	_, err = removes.Add(ctx, fix, "remove")
	r.NoError(err)

	neighbor := entity.NewDiffID(source, entity.NewDiffLocation(target.Storage, source.Bucket))
	neighborObject := entity.NewVersionedNameDiffSetID(neighbor, "purge:"+tokens[0]+":object", 0)
	r.NoError(sets.Add(ctx, neighborObject, entry, storageCount))
	defer func() {
		_, err := sets.Drop(ctx, neighborObject)
		r.NoError(err)
	}()

	t.Log("purging the report and checking what remains")
	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	_, err = s.diffClient.DeleteReport(ctx, reportRequest)
	r.NoError(err)

	member, err := store.NewDiffIDStore(configDB).IsMember(ctx, struct{}{}, id)
	r.NoError(err)
	r.False(member)
	_, err = store.NewDiffSettingsStore(configDB).Get(ctx, id)
	r.ErrorIs(err, dom.ErrNotFound)
	hasResults, err := sets.HasIDs(ctx, tokens...)
	r.NoError(err)
	r.False(hasResults)
	_, err = cursors.Get(ctx, cursor)
	r.ErrorIs(err, dom.ErrNotFound)
	exists, err := configDB.Exists(ctx, legacyCursor).Result()
	r.NoError(err)
	r.Zero(exists)
	copyEntries, err := copies.Get(ctx, fix)
	r.NoError(err)
	r.Empty(copyEntries)
	removals, err := removes.Get(ctx, fix)
	r.NoError(err)
	r.Empty(removals)
	neighborEntries, err := sets.Get(ctx, neighborObject)
	r.NoError(err)
	r.Equal([]entity.DiffSetEntry{entry}, neighborEntries)

	t.Log("repeating the purge and starting another check for the same locations")
	_, err = s.diffClient.DeleteReport(ctx, reportRequest)
	r.NoError(err)
	_, err = s.diffClient.Start(ctx, checkRequest)
	r.NoError(err)
	s.waitForReport(locations, checkReady)
	r.Empty(s.reportEntries(locations, mediumReportPageSize))

	t.Log("seeding a report for an unconfigured storage alias alongside the active report")
	retired := entity.NewDiffLocation("retired-storage", source.Bucket)
	retiredID := entity.NewDiffID(source, retired)
	ids := store.NewDiffIDStore(configDB)
	_, err = ids.Add(ctx, struct{}{}, retiredID)
	r.NoError(err)
	settings := store.NewDiffSettingsStore(configDB)
	r.NoError(settings.Set(ctx, retiredID, entity.NewDiffSettings(CSyncUserKey, true, false, false)))
	retiredObject := entity.NewVersionedNameDiffSetID(retiredID, "retired-object", 0)
	r.NoError(sets.Add(ctx, retiredObject, entry, storageCount))
	survivingObject := entity.NewVersionedNameDiffSetID(id, "surviving-object", 0)
	r.NoError(sets.Add(ctx, survivingObject, entry, storageCount))

	t.Log("purging the report for the unconfigured alias and checking that the active report survives")
	retiredReport := &pb.DiffCheckRequest{Locations: []*pb.MigrateLocation{
		locations[0], {Storage: retired.Storage, Bucket: retired.Bucket},
	}}
	_, err = s.diffClient.GetReport(ctx, retiredReport)
	s.requireErrorReason(err, codes.NotFound, fmt.Sprintf("storage %q not found in config", retired.Storage))
	_, err = s.diffClient.DeleteReport(ctx, retiredReport)
	r.NoError(err)
	member, err = ids.IsMember(ctx, struct{}{}, retiredID)
	r.NoError(err)
	r.False(member)
	_, err = settings.Get(ctx, retiredID)
	r.ErrorIs(err, dom.ErrNotFound)
	retiredEntries, err := sets.Get(ctx, retiredObject)
	r.NoError(err)
	r.Empty(retiredEntries)

	member, err = ids.IsMember(ctx, struct{}{}, id)
	r.NoError(err)
	r.True(member)
	s.waitForReport(locations, checkReady)
	survivingEntries := s.reportEntries(locations, mediumReportPageSize)
	r.Len(survivingEntries, 1)
	r.Equal(survivingObject.Object, survivingEntries[0].Object)
	r.Len(survivingEntries[0].StorageEntries, 1)
	r.Equal(source.Storage, survivingEntries[0].StorageEntries[0].Storage)
	r.Equal(entry.VersionID, survivingEntries[0].StorageEntries[0].VersionId)
}

func (s *diffSuite) TestVersionedCompareSizes() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(versionedBuckets)

	t.Log("writing equal-sized objects with different contents")
	leaf := s.picker.RandomLeafValue()
	objectPath := leaf.GetFullPath()

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
	r.NoError(err)

	s.waitForSizes(locations, objectPath, 4, 4)

	t.Log("comparing object sizes with ETag checks disabled")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{IgnoreEtags: true})
	r.True(check.Consistent)
	r.True(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	r.Empty(s.reportEntries(locations, smallReportPageSize))

	t.Log("requesting a fix for a consistent report")
	_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)
}

func (s *diffSuite) TestVersionedCompareNames() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(versionedBuckets)

	t.Log("writing different-sized objects with the same name")
	leaf := s.picker.RandomLeafValue()
	objectPath := leaf.GetFullPath()

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, bytes.NewReader([]byte{5, 6, 7, 8, 9}), 5)
	r.NoError(err)

	s.waitForSizes(locations, objectPath, 4, 5)

	t.Log("comparing object names with size and ETag checks disabled")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{IgnoreSizes: true})
	r.True(check.Consistent)
	r.True(check.IgnoreEtags)
	r.True(check.IgnoreSizes)
	r.True(check.Versioned)

	r.Empty(s.reportEntries(locations, smallReportPageSize))

	t.Log("requesting a fix for a consistent report")
	_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)
}

func (s *diffSuite) TestVersionedCompareLatestOnly() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()
	locations := s.createBuckets(versionedBuckets)

	t.Log("removing an older destination version while keeping both current objects")
	leaf := s.picker.RandomLeafValue()
	leafPath := leaf.GetFullPath()
	versionCount := leaf.GetVersionCount()
	r.GreaterOrEqual(versionCount, uint64(2))
	versionIdx := s.rnd.IntInRange(1, int(versionCount)-1)

	s.removeVersion(locations[1].Bucket, leafPath, versionIdx)

	t.Log("comparing only the latest versions and checking the report is empty")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{CheckOnlyLastVersions: true})
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.False(check.Versioned)

	r.Empty(s.reportEntries(locations, smallReportPageSize))

	t.Log("requesting a fix for a consistent report")
	_, err := s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
		Locations:   locations,
		SourceIndex: 0,
	})
	r.Error(err)
}

func (s *diffSuite) TestVersionedMissingObject() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()
	locations := s.createBuckets(versionedBuckets)

	t.Log("removing an object from the destination")
	leaf := s.picker.RandomLeafValue()
	leafPath := leaf.GetFullPath()

	err := s.storeClient.RemoveObject(ctx, locations[1].Bucket, leafPath)
	r.NoError(err)

	s.waitForObject(leafPath, false, locations[1].Bucket)

	t.Log("checking the report entries for the missing object")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)

	var expectedDiffCount int
	if s.backend == CSwiftTestStorageBackend {
		expectedDiffCount = int(leaf.GetVersionCount()) * 2
	} else {
		expectedDiffCount = int(leaf.GetVersionCount())
	}
	r.Len(entries, expectedDiffCount)

	for _, entry := range entries {
		r.Equal(leafPath, entry.Object)
		r.Len(entry.StorageEntries, 1)
		r.Equal(CStorage1Key, entry.StorageEntries[0].Storage)
		r.NotEmpty(entry.StorageEntries[0].VersionId)
	}

	if s.backend == CSwiftTestStorageBackend {
		t.Log("verified the report, skipping repair because Swift versioned bucket migration is unsupported")
		return
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(leafPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)
}

func (s *diffSuite) TestVersionedMissingDirectory() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()
	locations := s.createBuckets(versionedBuckets)

	t.Log("removing a directory and its contents from the destination")
	jointSubtree := s.picker.RandomJointSubtree()
	subtreeObjects := slices.Collect(jointSubtree.WidthFirstValueIterator().Must())
	objectNamesToRemove := make([]string, 0, len(subtreeObjects))
	for _, subtreeObject := range subtreeObjects {
		objectNamesToRemove = append(objectNamesToRemove, subtreeObject.GetFullPath())
	}
	jointPath := objectNamesToRemove[0]
	slices.Reverse(objectNamesToRemove)

	err := s.storeClient.RemoveObjectsSingleErr(ctx, locations[1].Bucket, objectNamesToRemove)
	r.NoError(err)

	s.waitForObject(jointPath, false, locations[1].Bucket)

	t.Log("checking the report entries for the missing subtree")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)

	var expectedDiffCount int
	for value := range jointSubtree.WidthFirstValueIterator().Must() {
		if s.backend == CSwiftTestStorageBackend && value.GetNodeType() == gen.CLeafTreeNodeType {
			expectedDiffCount += int(value.GetVersionCount()) * 2
		} else {
			expectedDiffCount += int(value.GetVersionCount())
		}
	}

	r.Len(entries, expectedDiffCount)

	for _, entry := range entries {
		r.True(strings.HasPrefix(entry.Object, jointPath), "%q must have prefix %q", entry.Object, jointPath)
		r.Len(entry.StorageEntries, 1)
		r.Equal(CStorage1Key, entry.StorageEntries[0].Storage)
	}

	if s.backend == CSwiftTestStorageBackend {
		t.Log("verified the report, skipping repair because Swift versioned bucket migration is unsupported")
		return
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(jointPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)
}

func (s *diffSuite) TestVersionedMissingEmptyDirectory() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(versionedBuckets)

	t.Log("creating an empty directory marker only at the source")
	joint := s.picker.RandomJointValue()
	jointPath := joint.GetFullPath()

	emptyDirPath := jointPath + "emptydirectory/"

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, emptyDirPath, bytes.NewReader([]byte{}), 0, s.emptyPutOptions...)
	r.NoError(err)

	s.waitForObject(emptyDirPath, true, locations[0].Bucket)

	t.Log("checking the report for the missing directory marker")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.Len(entries, 1)

	for _, entry := range entries {
		r.Equal(emptyDirPath, entry.Object)
		r.Len(entry.StorageEntries, 1)
		r.Equal(CStorage1Key, entry.StorageEntries[0].Storage)
	}

	if s.backend == CSwiftTestStorageBackend {
		t.Log("verified the report, skipping repair because Swift versioned bucket migration is unsupported")
		return
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(emptyDirPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)
}

func (s *diffSuite) TestVersionedDifferentETags() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()
	locations := s.createBuckets(versionedBuckets)

	t.Log("writing equal-sized objects with different contents")
	joint := s.picker.RandomJointValue()
	jointPath := joint.GetFullPath()

	objectPath := jointPath + "filewithdiffetag"

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
	r.NoError(err)

	s.waitForObject(objectPath, true, locations[0].Bucket, locations[1].Bucket)

	t.Log("checking for two report entries for the changed object")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.Len(entries, 2)

	for _, entry := range entries {
		r.Equal(objectPath, entry.Object)
		r.NotEmpty(entry.StorageEntries)
		for _, storageEntry := range entry.StorageEntries {
			r.Contains([]string{CStorage1Key, CStorage2Key}, storageEntry.Storage)
			r.NotEmpty(storageEntry.VersionId)
		}
	}

	if s.backend == CSwiftTestStorageBackend {
		t.Log("verified the report, skipping repair because Swift versioned bucket migration is unsupported")
		return
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(objectPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)
}

func (s *diffSuite) TestVersionedDifferentVersionCounts() {
	t := s.T()
	r := s.Require()

	s.requireVersionDeletion()
	locations := s.createBuckets(versionedBuckets)

	t.Log("removing one version of a destination object")
	leaf := s.picker.RandomLeafValue()
	leafPath := leaf.GetFullPath()
	versionCount := leaf.GetVersionCount()
	r.Positive(versionCount)
	versionIdx := s.rnd.IntInRange(0, int(versionCount)-1)

	s.removeVersion(locations[1].Bucket, leafPath, versionIdx)

	t.Log("checking the report for the difference in version history")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)

	entries := s.reportEntries(locations, largeReportPageSize)

	var expectedDiffCount int
	if s.backend == CSwiftTestStorageBackend {
		// deleting object version marked as latest in swift means marking whole object version set as deleted.
		if versionIdx != 0 {
			expectedDiffCount = (int(versionCount)*2-versionIdx)*2 - 1
		} else {
			expectedDiffCount = int(versionCount) * 2
		}
	} else {
		expectedDiffCount = (int(versionCount)-versionIdx)*2 - 1
	}
	r.Len(entries, expectedDiffCount)

	for _, entry := range entries {
		r.Equal(leafPath, entry.Object)
		r.NotEmpty(entry.StorageEntries)
		for _, storageEntry := range entry.StorageEntries {
			r.Contains([]string{CStorage1Key, CStorage2Key}, storageEntry.Storage)
			r.NotEmpty(storageEntry.VersionId)
		}
	}

	if s.backend == CSwiftTestStorageBackend {
		t.Log("verified the report, skipping repair because Swift versioned bucket migration is unsupported")
		return
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(leafPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check = s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)
}

func (s *diffSuite) TestVersionedObjectNamePrefix() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(versionedBuckets)

	t.Log("omitting a destination version for one of two keys with a common prefix")
	objectPath := "name-prefix/a"
	for _, name := range []string{objectPath, objectPath + "-b"} {
		for _, bucket := range []string{locations[0].Bucket, locations[1].Bucket} {
			for i := range 2 {
				// bucket2 misses the latest version of the object
				if bucket == locations[1].Bucket && name == objectPath && i == 1 {
					continue
				}
				content := []byte(fmt.Sprintf("%s %d", name, i))
				err := s.storeClient.PutObject(ctx, bucket, name, bytes.NewReader(content), uint64(len(content)))
				r.NoError(err)
			}
		}
	}

	t.Log("checking that only the key missing a version appears in the report")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)

	entries := s.reportEntries(locations, largeReportPageSize)
	r.NotEmpty(entries)
	for _, entry := range entries {
		r.Equal(objectPath, entry.Object)
	}
}
