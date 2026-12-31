package checker2

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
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
	"github.com/hibiken/asynq"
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
	"google.golang.org/protobuf/proto"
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
	"github.com/clyso/chorus/pkg/tasks"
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
	CStorage3Key = "storage3"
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

	sourceOnlyKey          = "source-only"
	sourceOnlyContents     = "a"
	notesKey               = "notes.txt"
	notesContents          = "needed on each target"
	sharedKey              = "same"
	sharedContents         = "agrees"
	photoKey               = "photo.jpg"
	backupContents         = "only in backup"
	mirrorContents         = "written after the check"
	olderContents          = "old"
	currentContents        = "current"
	colonObjectKey         = "sample:1"
	neighborBucketSuffix   = "-neighbor"
	missingSettingsReason  = "diff settings are missing"
	missingQueueReason     = "diff check queue is missing"
	noSavedReportReason    = "no saved diff report"
	diffSourceBucketFormat = "diff-%08x-source"
	diffTargetBucketFormat = "diff-%08x-target"

	redisDefaultUser = "default"
	redisDenySet     = "-set"
	redisAllowSet    = "+set"
	redisListValue   = "wrong-type"

	differentETagKey   = "filewithdiffetag"
	etagSourceContents = "\x01\x02\x03\x04"
	etagTargetContents = "\x05\x06\x07\x08"
	etagSourceSize     = uint64(len(etagSourceContents))
	etagTargetSize     = uint64(len(etagTargetContents))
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
				SSE:        dom.SSEModeNone,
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

	storages := testDependencies.ObjStoreConfig.Storages
	storages[CStorage3Key] = storages[CStorage2Key]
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

func (s *diffSuite) testLocations() []*pb.MigrateLocation {
	bucketID := crc32.ChecksumIEEE([]byte(path.Base(s.T().Name())))
	return []*pb.MigrateLocation{
		{Storage: CStorage1Key, Bucket: fmt.Sprintf(diffSourceBucketFormat, bucketID)},
		{Storage: CStorage2Key, Bucket: fmt.Sprintf(diffTargetBucketFormat, bucketID)},
	}
}

func (s *diffSuite) createEmptyVersionedBuckets() []*pb.MigrateLocation {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	s.purgeOnCleanup(locations)
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
		r.NoError(s.storeClient.EnableBucketVersioning(ctx, location.Bucket))
	}
	return locations
}

func (s *diffSuite) createBuckets(versioned bool) []*pb.MigrateLocation {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	t.Logf("creating and filling source and destination buckets (versioned=%t)", versioned)
	locations := s.testLocations()
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
		if versioned {
			r.NoError(s.storeClient.EnableBucketVersioning(ctx, location.Bucket))
			r.NoError(s.filler.FillBucket(ctx, location.Bucket))
		} else {
			r.NoError(s.filler.FillBucketWithLastVersions(ctx, location.Bucket))
		}
	}
	s.purgeOnCleanup(locations)
	return locations
}

func (s *diffSuite) purgeOnCleanup(locations []*pb.MigrateLocation) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), diffWait)
		defer cancel()
		_, err := s.diffClient.DeleteReport(cleanupCtx, &pb.DiffCheckRequest{Locations: locations})
		r.NoError(err)
	})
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

func (s *diffSuite) requireOnlyDifference(locations []*pb.MigrateLocation, key string, want *pb.MigrateLocation) {
	t := s.T()
	t.Helper()
	r := s.Require()

	entries := s.reportEntries(locations, smallReportPageSize)
	r.Len(entries, 1)
	r.Equal(key, entries[0].Object)
	r.Len(entries[0].StorageEntries, 1)
	r.Equal(want.Storage, entries[0].StorageEntries[0].Storage)
	r.Equal(want.Bucket, entries[0].StorageEntries[0].Bucket)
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

func (s *diffSuite) requireObjectContents(bucket, key, want string) {
	s.T().Helper()
	s.requireVersionContents(bucket, key, "", want)
}

func (s *diffSuite) requireVersionContents(bucket, key, versionID, want string) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	body, err := s.storeClient.GetObject(ctx, bucket, key, objstore.WithVersionID(versionID))
	r.NoError(err, "getting %s/%s", bucket, key)
	if closer, ok := body.(io.Closer); ok {
		defer func() { r.NoError(closer.Close()) }()
	}

	data, err := io.ReadAll(body)
	r.NoError(err, "reading %s/%s", bucket, key)
	r.Equal(want, string(data), "contents of %s/%s", bucket, key)
}

func (s *diffSuite) waitForSizes(locations []*pb.MigrateLocation, key string, sourceSize, targetSize uint64) [2]*objstore.CommonObjectInfo {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	var observed [2]*objstore.CommonObjectInfo
	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		for i, want := range []uint64{sourceSize, targetSize} {
			bucket := locations[i].Bucket
			info, err := s.storeClient.ObjectInfo(ctx, bucket, key)
			r.NoError(err)
			r.Equal(want, info.Size, "size of %s/%s", bucket, key)
			observed[i] = info
		}
	}, diffWait, diffPoll)
	return observed
}

func (s *diffSuite) checkDifferentETags(locations []*pb.MigrateLocation, key string, versioned bool) {
	t := s.T()
	t.Helper()
	r := s.Require()

	type row struct {
		location  entity.DiffLocation
		etag      string
		versionID string
	}
	observed := s.waitForSizes(locations, key, etagSourceSize, etagSourceSize)
	var expected []row
	for i, location := range locations {
		info := observed[i]
		r.NotEmpty(info.Etag, "ETag of %s/%s", location.Bucket, key)
		want := row{location: entity.NewDiffLocation(location.Storage, location.Bucket), etag: info.Etag}
		if versioned {
			r.NotEmpty(info.VersionID, "version of %s/%s", location.Bucket, key)
			want.versionID = info.VersionID
		}
		expected = append(expected, want)
	}
	r.NotEqual(observed[0].Etag, observed[1].Etag)

	t.Log("comparing the report rows with the metadata from each bucket")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.Equal(versioned, check.Versioned)

	var actual []row
	for _, entry := range s.reportEntries(locations, largeReportPageSize) {
		r.Equal(key, entry.Object)
		r.Len(entry.StorageEntries, 1)
		member := entry.StorageEntries[0]
		actual = append(actual, row{
			location:  entity.NewDiffLocation(member.Storage, member.Bucket),
			etag:      entry.Etag,
			versionID: member.VersionId,
		})
	}
	r.ElementsMatch(expected, actual)
}

func (s *diffSuite) objectVersionIDs(bucket, key string) []string {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	var ids []string
	for info, err := range s.storeClient.ObjectVersions(ctx, bucket, key) {
		r.NoError(err, "listing versions of %s/%s", bucket, key)
		ids = append(ids, info.VersionID)
	}
	return ids
}

func (s *diffSuite) requireMissingVersionReport(locations []*pb.MigrateLocation, objects ...*gen.GeneratedObject) {
	t := s.T()
	t.Helper()
	r := s.Require()

	reported := make(map[string][]entity.DiffSetEntry)
	for _, entry := range s.reportEntries(locations, largeReportPageSize) {
		r.Len(entry.StorageEntries, 1)
		member := entry.StorageEntries[0]
		location := entity.NewDiffLocation(member.Storage, member.Bucket)
		reported[entry.Object] = append(reported[entry.Object], entity.NewVersionedDiffSetEntry(location, member.VersionId))
	}
	r.Len(reported, len(objects))

	source := entity.NewDiffLocation(locations[0].Storage, locations[0].Bucket)
	target := entity.NewDiffLocation(locations[1].Storage, locations[1].Bucket)
	for _, object := range objects {
		key := object.GetFullPath()
		leaf := object.GetNodeType() == gen.CLeafTreeNodeType
		sourceCount := int(object.GetVersionCount())
		if s.backend == CSwiftTestStorageBackend {
			sourceCount *= 2
		}

		sourceIDs := s.objectVersionIDs(source.Bucket, key)
		r.Len(sourceIDs, sourceCount, "source versions of %s", key)
		targetIDs := s.objectVersionIDs(target.Bucket, key)
		if !leaf && len(sourceIDs) > 1 {
			// The empty directory versions between the delete marker and the oldest version still match.
			r.Len(targetIDs, len(sourceIDs)+1, "destination versions of %s", key)
			sourceIDs = sourceIDs[:1]
			targetIDs = []string{
				targetIDs[0],
				targetIDs[len(targetIDs)-1],
			}
		}

		expected := make([]entity.DiffSetEntry, 0, len(sourceIDs)+len(targetIDs))
		for _, id := range sourceIDs {
			if leaf {
				r.NotEmpty(id, "source version of %s", key)
			}
			expected = append(expected, entity.NewVersionedDiffSetEntry(source, id))
		}
		for _, id := range targetIDs {
			expected = append(expected, entity.NewVersionedDiffSetEntry(target, id))
		}
		r.ElementsMatch(expected, reported[key], "reported versions of %s", key)
	}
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

func (s *diffSuite) TestUnregisteredDiffReport() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	t.Log("reading and rechecking locations without a registered comparison")
	request := &pb.DiffCheckRequest{Locations: s.testLocations()}
	_, err := s.diffClient.GetReport(ctx, request)
	s.requireErrorReason(err, codes.NotFound, noSavedReportReason)
	_, err = s.diffClient.Restart(ctx, request)
	s.requireErrorReason(err, codes.NotFound, noSavedReportReason)
	list, err := s.diffClient.List(ctx, &emptypb.Empty{})
	r.NoError(err)
	r.Empty(list.Checks)
}

func testDiffID(locations []*pb.MigrateLocation) entity.DiffID {
	members := make([]entity.DiffLocation, len(locations))
	for i, location := range locations {
		members[i] = entity.NewDiffLocation(location.Storage, location.Bucket)
	}
	return entity.NewDiffID(members...)
}

func (s *diffSuite) TestStartWithRejectedSettingsWrite() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	s.purgeOnCleanup(locations)
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
	}

	configDB := util.NewRedis(s.redisConfig, s.redisConfig.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	id := testDiffID(locations)
	request := &pb.StartDiffCheckRequest{Locations: locations, User: CSyncUserKey, CheckOnlyLastVersions: true}

	t.Log("rejecting the settings write during Start")
	r.NoError(configDB.ACLSetUser(ctx, redisDefaultUser, redisDenySet).Err())
	_, startErr := s.diffClient.Start(ctx, request)
	r.NoError(configDB.ACLSetUser(ctx, redisDefaultUser, redisAllowSet).Err())
	r.Equal(codes.Internal, status.Code(startErr))

	t.Log("checking that neither record was saved")
	registered, err := store.NewDiffIDStore(configDB).IsMember(ctx, struct{}{}, id)
	r.NoError(err)
	r.False(registered, "a rejected settings write left a registered diff ID")
	_, err = store.NewDiffSettingsStore(configDB).Get(ctx, id)
	r.ErrorIs(err, dom.ErrNotFound)

	t.Log("starting the same comparison after restoring Redis permissions")
	check := s.startCheck(locations, request)
	r.True(check.Consistent)
}

func (s *diffSuite) TestStartRejectsOrphanedDiffQueue() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	s.purgeOnCleanup(locations)
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
	}
	id := testDiffID(locations)
	queue := tasks.DiffQueue(id)
	inspector := asynq.NewInspector(util.NewRedisAsynq(s.redisConfig, s.redisConfig.QueueDB))
	t.Cleanup(func() { r.NoError(inspector.Close()) })
	r.NoError(inspector.PauseQueue(queue))

	t.Log("starting a check with its queue paused")
	req := &pb.StartDiffCheckRequest{Locations: locations, User: CSyncUserKey, CheckOnlyLastVersions: true}
	_, err := s.diffClient.Start(ctx, req)
	r.NoError(err)
	previous, err := inspector.ListPendingTasks(queue)
	r.NoError(err)
	r.Len(previous, 1)

	t.Log("checking the list status while the root task is pending")
	list, err := s.diffClient.List(ctx, &emptypb.Empty{})
	r.NoError(err)
	pendingCheck := &pb.DiffCheck{Locations: locations, Queued: 1}
	r.True(slices.ContainsFunc(list.Checks, func(check *pb.DiffCheck) bool { return proto.Equal(pendingCheck, check) }),
		"pending check missing from list %v", list.Checks)

	t.Log("removing the registration while the root task is pending")
	configDB := util.NewRedis(s.redisConfig, s.redisConfig.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	ids := store.NewDiffIDStore(configDB)
	settings := store.NewDiffSettingsStore(configDB)
	_, err = ids.Remove(ctx, struct{}{}, id)
	r.NoError(err)
	_, err = settings.Drop(ctx, id)
	r.NoError(err)

	req.IgnoreSizes = true
	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	requireStartRejected := func() {
		t.Helper()
		_, err := s.diffClient.Start(ctx, req)
		r.Equal(codes.Internal, status.Code(err))
		registered, err := ids.IsMember(ctx, struct{}{}, id)
		r.NoError(err)
		r.False(registered)
		_, err = settings.Get(ctx, id)
		r.ErrorIs(err, dom.ErrNotFound)
		_, err = s.diffClient.GetReport(ctx, reportRequest)
		r.Equal(codes.NotFound, status.Code(err))
	}

	t.Log("rejecting new settings while the old root is pending")
	requireStartRejected()
	pending, err := inspector.ListPendingTasks(queue)
	r.NoError(err)
	r.Len(pending, 1)
	r.Equal(previous[0].Payload, pending[0].Payload)

	t.Log("letting the original root and both list tasks finish before retrying Start")
	expectedTaskCount := 1 + len(locations)
	r.NoError(inspector.UnpauseQueue(queue))
	r.EventuallyWithT(func(c *assert.CollectT) {
		r := require.New(c)
		info, err := inspector.GetQueueInfo(queue)
		r.NoError(err)
		r.Equal(expectedTaskCount, info.ProcessedTotal)
		r.Zero(info.Size)
	}, diffWait, diffPoll)
	requireStartRejected()
	info, err := inspector.GetQueueInfo(queue)
	r.NoError(err)
	r.Equal(expectedTaskCount, info.ProcessedTotal)
	r.Zero(info.Size)

	t.Log("purging the orphan queue and starting a fresh check with new settings")
	_, err = s.diffClient.DeleteReport(ctx, reportRequest)
	r.NoError(err)
	_, err = inspector.GetQueueInfo(queue)
	r.ErrorIs(err, asynq.ErrQueueNotFound)

	check := s.startCheck(locations, req)
	r.True(check.Consistent)
	r.True(check.IgnoreSizes)
}

func (s *diffSuite) TestDiffSettingsReadError() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	t.Log("registering a comparison with a Redis list at its settings key")
	locations := s.testLocations()
	s.purgeOnCleanup(locations)
	id := testDiffID(locations)
	configDB := util.NewRedis(s.redisConfig, s.redisConfig.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	_, err := store.NewDiffIDStore(configDB).Add(ctx, struct{}{}, id)
	r.NoError(err)
	key, err := store.NewDiffSettingsStore(configDB).MakeKey(id)
	r.NoError(err)
	r.NoError(configDB.RPush(ctx, key, redisListValue).Err())

	t.Log("checking that List, report and recheck propagate the read failure")
	_, err = s.diffClient.List(ctx, &emptypb.Empty{})
	r.Equal(codes.Internal, status.Code(err))
	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	_, err = s.diffClient.GetReport(ctx, reportRequest)
	r.Equal(codes.Internal, status.Code(err))
	_, err = s.diffClient.Restart(ctx, reportRequest)
	r.Equal(codes.Internal, status.Code(err))
}

func (s *diffSuite) TestRegisteredDiffMissingSettings() {
	s.checkIncompleteRegistration(nil, missingSettingsReason)
}

func (s *diffSuite) TestRegisteredDiffMissingCheckQueue() {
	settings := entity.NewDiffSettings(CSyncUserKey, false, false, false)
	s.checkIncompleteRegistration(&settings, missingQueueReason)
}

func (s *diffSuite) listWithNeighbor(header *pb.DiffCheck, row *pb.DiffCheckReportEntry) *pb.ListDiffChecksResponse {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	report, err := s.diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: header.Locations})
	r.NoError(err)
	r.True(proto.Equal(header, report.Check), "neighbor header changed: %v", report.Check)
	current := s.reportEntries(header.Locations, smallReportPageSize)
	r.Len(current, 1)
	r.True(proto.Equal(row, current[0]), "neighbor row changed: %v", current[0])

	list, err := s.diffClient.List(ctx, &emptypb.Empty{})
	r.NoError(err)
	r.True(slices.ContainsFunc(list.Checks, func(check *pb.DiffCheck) bool { return proto.Equal(header, check) }),
		"neighbor %v missing from list %v", header, list)
	return list
}

func (s *diffSuite) checkIncompleteRegistration(saved *entity.DiffSettings, reason string) {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	t.Log("creating a healthy neighboring report sharing the source bucket")
	locations := s.testLocations()
	neighbor := []*pb.MigrateLocation{locations[0], {Storage: CStorage2Key, Bucket: locations[1].Bucket + neighborBucketSuffix}}
	s.purgeOnCleanup(locations)
	s.purgeOnCleanup(neighbor)
	for _, bucket := range []string{locations[0].Bucket, locations[1].Bucket, neighbor[1].Bucket} {
		r.NoError(s.storeClient.CreateBucket(ctx, bucket))
	}
	r.NoError(s.storeClient.PutObject(ctx, locations[0].Bucket, sourceOnlyKey, strings.NewReader(sourceOnlyContents), uint64(len(sourceOnlyContents))))
	healthy := s.startCheck(neighbor, &pb.StartDiffCheckRequest{CheckOnlyLastVersions: true})
	r.False(healthy.Consistent)
	r.False(healthy.FixReady)
	r.Zero(healthy.FixQueued)
	r.Zero(healthy.FixCompleted)
	rows := s.reportEntries(neighbor, smallReportPageSize)
	r.Len(rows, 1)
	r.Equal(sourceOnlyKey, rows[0].Object)

	t.Logf("seeding a registered comparison for which %s", reason)
	configDB := util.NewRedis(s.redisConfig, s.redisConfig.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })
	id := testDiffID(locations)
	ids := store.NewDiffIDStore(configDB)
	_, err := ids.Add(ctx, struct{}{}, id)
	r.NoError(err)
	settings := store.NewDiffSettingsStore(configDB)
	if saved != nil {
		r.NoError(settings.Set(ctx, id, *saved))
	}
	list := s.listWithNeighbor(healthy, rows[0])
	r.Len(list.Checks, 2)
	want := &pb.DiffCheck{Locations: locations}
	r.True(slices.ContainsFunc(list.Checks, func(check *pb.DiffCheck) bool { return proto.Equal(want, check) }),
		"unavailable registration missing from list %v", list.Checks)

	t.Log("reading and rechecking the registration, then retrying Start with original and changed options")
	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	_, err = s.diffClient.GetReport(ctx, reportRequest)
	s.requireErrorReason(err, codes.NotFound, reason)
	_, err = s.diffClient.Restart(ctx, reportRequest)
	s.requireErrorReason(err, codes.NotFound, reason)
	checkRequest := &pb.StartDiffCheckRequest{Locations: locations, User: CSyncUserKey, CheckOnlyLastVersions: true}
	_, err = s.diffClient.Start(ctx, checkRequest)
	r.Equal(codes.AlreadyExists, status.Code(err))
	checkRequest.IgnoreSizes = true
	_, err = s.diffClient.Start(ctx, checkRequest)
	r.Equal(codes.AlreadyExists, status.Code(err))
	registered, err := ids.IsMember(ctx, struct{}{}, id)
	r.NoError(err)
	r.True(registered)
	stored, err := settings.Get(ctx, id)
	if saved == nil {
		r.ErrorIs(err, dom.ErrNotFound)
	} else {
		r.NoError(err)
		r.Equal(*saved, stored)
	}
	inspector := asynq.NewInspector(util.NewRedisAsynq(s.redisConfig, s.redisConfig.QueueDB))
	t.Cleanup(func() { r.NoError(inspector.Close()) })
	_, err = inspector.GetQueueInfo(tasks.DiffQueue(id))
	r.ErrorIs(err, asynq.ErrQueueNotFound)
	_, err = inspector.GetQueueInfo(tasks.DiffFixQueue(testDiffID(neighbor)))
	r.ErrorIs(err, asynq.ErrQueueNotFound)

	t.Log("purging only the unavailable registration")
	_, err = s.diffClient.DeleteReport(ctx, reportRequest)
	r.NoError(err)
	list = s.listWithNeighbor(healthy, rows[0])
	r.Len(list.Checks, 1)
	_, err = s.diffClient.GetReport(ctx, reportRequest)
	s.requireErrorReason(err, codes.NotFound, noSavedReportReason)

	t.Log("starting a fresh comparison with the changed options and checking its source-only row")
	fresh := s.startCheck(locations, checkRequest)
	r.True(fresh.IgnoreSizes)
	r.True(fresh.IgnoreEtags)
	r.False(fresh.Versioned)
	r.False(fresh.Consistent)
	freshRows := s.reportEntries(locations, smallReportPageSize)
	r.Len(freshRows, 1)
	wantRow := &pb.DiffCheckReportEntry{Object: sourceOnlyKey, StorageEntries: []*pb.DiffCheckStorageEntry{
		{Storage: locations[0].Storage, Bucket: locations[0].Bucket},
	}}
	r.True(proto.Equal(wantRow, freshRows[0]), "fresh report row: %v", freshRows[0])
	list = s.listWithNeighbor(healthy, rows[0])
	r.Len(list.Checks, 2)
	r.True(slices.ContainsFunc(list.Checks, func(check *pb.DiffCheck) bool { return proto.Equal(fresh, check) }))
}

func (s *diffSuite) TestSavedCheckUntilRecheck() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.createBuckets(unversionedBuckets)

	t.Log("requesting a fix before the first check")
	reportRequest := &pb.DiffCheckRequest{Locations: locations}
	_, err := s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{Locations: locations})
	s.requireErrorReason(err, codes.NotFound, noSavedReportReason)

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

func (s *diffSuite) TestRepairMultipleDestinations() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	locations = append(locations, &pb.MigrateLocation{
		Storage: CStorage3Key,
		Bucket:  locations[1].Bucket + neighborBucketSuffix,
	})
	s.purgeOnCleanup(locations)
	source := locations[0]

	t.Log("writing an object missing from both destinations")
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
	}

	contents := strings.NewReader(notesContents)
	r.NoError(s.storeClient.PutObject(ctx, source.Bucket, notesKey, contents, uint64(contents.Len())))
	s.waitForObject(notesKey, true, source.Bucket)
	s.waitForObject(notesKey, false, locations[1].Bucket, locations[2].Bucket)

	t.Log("checking the source is the only location in the report entry")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.Versioned)

	entries := s.reportEntries(locations, smallReportPageSize)
	r.Len(entries, 1)
	r.Equal(notesKey, entries[0].Object)
	r.Len(entries[0].StorageEntries, 1)
	r.Equal(source.Storage, entries[0].StorageEntries[0].Storage)
	r.Equal(source.Bucket, entries[0].StorageEntries[0].Bucket)

	t.Log("repairing both destinations and checking the contents of each copy")
	s.fixFromSource(locations)

	for _, target := range locations[1:] {
		s.waitForObject(notesKey, true, target.Bucket)
		body, err := s.storeClient.GetObject(ctx, target.Bucket, notesKey)
		r.NoError(err, "getting %s/%s", target.Bucket, notesKey)

		data, err := io.ReadAll(body)
		if closer, ok := body.(io.Closer); ok {
			r.NoError(closer.Close(), "closing %s/%s", target.Bucket, notesKey)
		}
		r.NoError(err, "reading %s/%s", target.Bucket, notesKey)
		r.Equal(notesContents, string(data), "contents of %s/%s", target.Bucket, notesKey)
	}

	t.Log("rechecking all three buckets for consistency")
	r.True(s.recheck(locations).Consistent)
}

func (s *diffSuite) TestRepairBucketsOnSameStorage() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	source := locations[0]
	target := locations[1]
	target.Storage = source.Storage
	s.purgeOnCleanup(locations)

	t.Log("writing identical data to both buckets and an extra object to the destination")
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
		contents := strings.NewReader(sharedContents)
		r.NoError(s.storeClient.PutObject(ctx, location.Bucket, sharedKey, contents, uint64(contents.Len())))
	}
	s.waitForObject(sharedKey, true, source.Bucket, target.Bucket)

	notes := strings.NewReader(notesContents)
	r.NoError(s.storeClient.PutObject(ctx, target.Bucket, notesKey, notes, uint64(notes.Len())))
	s.waitForObject(notesKey, true, target.Bucket)

	t.Log("checking the report names only the destination bucket")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.Versioned)
	s.requireOnlyDifference(locations, notesKey, target)

	t.Log("removing the extra object and preserving both copies of the shared object")
	s.fixFromSource(locations)
	s.waitForObject(notesKey, false, source.Bucket, target.Bucket)
	s.requireObjectContents(source.Bucket, sharedKey, sharedContents)
	s.requireObjectContents(target.Bucket, sharedKey, sharedContents)
	r.True(s.recheck(locations).Consistent)
}

func (s *diffSuite) TestRepairDestinationsOnSameStorage() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	source := locations[0]
	source.Storage = CStorage3Key

	backup := locations[1]
	mirror := &pb.MigrateLocation{
		Storage: backup.Storage,
		Bucket:  backup.Bucket + neighborBucketSuffix,
	}
	locations = append(locations, mirror)
	s.purgeOnCleanup(locations)

	t.Log("saving a comparison with an extra object only in the backup bucket")
	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
	}

	photo := strings.NewReader(backupContents)
	r.NoError(s.storeClient.PutObject(ctx, backup.Bucket, photoKey, photo, uint64(photo.Len())))
	s.waitForObject(photoKey, true, backup.Bucket)
	s.waitForObject(photoKey, false, source.Bucket, mirror.Bucket)

	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)
	r.False(check.Versioned)
	s.requireOnlyDifference(locations, photoKey, backup)

	t.Log("writing a different object with the same name to the mirror after the check")
	newPhoto := strings.NewReader(mirrorContents)
	r.NoError(s.storeClient.PutObject(ctx, mirror.Bucket, photoKey, newPhoto, uint64(newPhoto.Len())))
	s.waitForObject(photoKey, true, mirror.Bucket)

	t.Log("repairing the saved difference without deleting the mirror object")
	s.fixFromSource(locations)
	s.waitForObject(photoKey, false, source.Bucket, backup.Bucket)
	s.requireObjectContents(mirror.Bucket, photoKey, mirrorContents)

	t.Log("checking that only the mirror now differs from the source")
	r.False(s.recheck(locations).Consistent)
	s.requireOnlyDifference(locations, photoKey, mirror)
}

func (s *diffSuite) TestRepairObjectWithColon() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	locations := s.testLocations()
	source := locations[0]
	target := locations[1]
	s.purgeOnCleanup(locations)

	// A numeric suffix can be mistaken for a version index when reading the report.
	t.Log("writing a source-only object with a colon in its name")
	r.NoError(s.storeClient.CreateBucket(ctx, source.Bucket))
	r.NoError(s.storeClient.CreateBucket(ctx, target.Bucket))

	contents := strings.NewReader(sourceOnlyContents)
	r.NoError(s.storeClient.PutObject(ctx, source.Bucket, colonObjectKey, contents, uint64(contents.Len())))
	s.waitForObject(colonObjectKey, true, source.Bucket)

	t.Log("checking the exact object name and location in the saved report")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.False(check.Consistent)

	entries := s.reportEntries(locations, smallReportPageSize)
	r.Len(entries, 1)
	r.Equal(colonObjectKey, entries[0].Object)

	r.Len(entries[0].StorageEntries, 1)
	r.Equal(source.Storage, entries[0].StorageEntries[0].Storage)
	r.Equal(source.Bucket, entries[0].StorageEntries[0].Bucket)

	t.Log("repairing the missing object and reading its contents from the destination")
	s.fixFromSource(locations)
	s.waitForObject(colonObjectKey, true, target.Bucket)

	body, err := s.storeClient.GetObject(ctx, target.Bucket, colonObjectKey)
	r.NoError(err)
	if closer, ok := body.(io.Closer); ok {
		defer func() { r.NoError(closer.Close()) }()
	}

	data, err := io.ReadAll(body)
	r.NoError(err)
	r.Equal(sourceOnlyContents, string(data))

	t.Log("rechecking the repaired buckets for consistency")
	r.True(s.recheck(locations).Consistent)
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

	objectPath := jointPath + differentETagKey

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, strings.NewReader(etagSourceContents), etagSourceSize)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, strings.NewReader(etagTargetContents), etagTargetSize)
	r.NoError(err)

	s.checkDifferentETags(locations, objectPath, unversionedBuckets)

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(objectPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check := s.recheck(locations)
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
	legacyCursor := cursors.RedisCommonStore.MakeKey(tokens[0], source.Storage, cursor.Prefix)
	r.NoError(configDB.Set(ctx, legacyCursor, purgeCursor, 0).Err())

	fix := entity.NewDiffFixID(id, target)
	copies := store.NewDiffFixCopySetStore(configDB)
	_, err = copies.Add(ctx, fix, entity.NewDiffFixCopyObject("copy", false))
	r.NoError(err)

	removes := store.NewDiffFixRemoveSetStore(configDB)
	_, err = removes.Add(ctx, fix, "remove")
	r.NoError(err)

	legacyRemovals := removes.RedisCommonStore.MakeKey(tokens[0], target.Storage)
	r.NoError(configDB.SAdd(ctx, legacyRemovals, notesKey).Err())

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
	exists, err = configDB.Exists(ctx, legacyRemovals).Result()
	r.NoError(err)
	r.Zero(exists)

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

func (s *diffSuite) TestVersionedDeleteMarker() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()

	locations := s.createEmptyVersionedBuckets()
	source := locations[0].Bucket
	target := locations[1].Bucket

	t.Log("hiding the source photo behind a delete marker")
	photo := strings.NewReader(currentContents)
	r.NoError(s.storeClient.PutObject(ctx, source, photoKey, photo, uint64(photo.Len())))
	r.NoError(s.storeClient.RemoveObject(ctx, source, photoKey))
	s.waitForObject(photoKey, false, source, target)

	sourceVersions := s.requireDeletedPhoto(source)

	t.Log("checking the latest versions agree when both current objects are missing")
	latest := s.startCheck(locations, &pb.StartDiffCheckRequest{CheckOnlyLastVersions: true})
	r.False(latest.Versioned)
	r.True(latest.Consistent)
	_, err := s.diffClient.DeleteReport(ctx, &pb.DiffCheckRequest{Locations: locations})
	r.NoError(err)

	t.Log("checking the full report includes both source versions even though neither bucket has a visible photo")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.True(check.Versioned)
	r.False(check.Consistent)

	entries := s.reportEntries(locations, smallReportPageSize)
	r.Len(entries, len(sourceVersions))
	reported := make([]string, len(sourceVersions))
	for _, entry := range entries {
		r.Equal(photoKey, entry.Object)
		r.Len(entry.StorageEntries, 1)
		r.Equal(locations[0].Storage, entry.StorageEntries[0].Storage)
		r.Equal(source, entry.StorageEntries[0].Bucket)
		r.Less(entry.VersionIdx, uint64(len(sourceVersions)))
		if entry.VersionIdx == 0 {
			r.Empty(entry.Etag, "the report omits the delete marker's ETag")
		}
		reported[entry.VersionIdx] = entry.StorageEntries[0].VersionId
	}
	r.Equal(sourceVersions, reported)

	t.Log("putting the same photo in the destination")
	backup := strings.NewReader(currentContents)
	r.NoError(s.storeClient.PutObject(ctx, target, photoKey, backup, uint64(backup.Len())))
	s.waitForObject(photoKey, true, target)

	if s.backend == CSwiftTestStorageBackend {
		t.Log("comparing a delete marker and an empty upload with the same Swift ETag")
		r.NoError(s.storeClient.PutObject(ctx, target, photoKey, strings.NewReader(""), 0))
		s.requireObjectContents(target, photoKey, "")
		empty, err := s.storeClient.ObjectInfo(ctx, target, photoKey)
		r.NoError(err)
		r.NotEmpty(empty.Etag)

		r.False(s.recheck(locations).Consistent)
		entries := s.reportEntries(locations, smallReportPageSize)
		r.Len(entries, 2)
		etags := make(map[entity.DiffLocation]string)
		for _, entry := range entries {
			r.Zero(entry.VersionIdx)
			r.Equal(photoKey, entry.Object)
			r.Len(entry.StorageEntries, 1)
			member := entry.StorageEntries[0]
			etags[entity.NewDiffLocation(member.Storage, member.Bucket)] = entry.Etag
		}
		r.Equal(map[entity.DiffLocation]string{
			entity.NewDiffLocation(locations[0].Storage, source): "",
			entity.NewDiffLocation(locations[1].Storage, target): empty.Etag,
		}, etags)
		return
	}

	t.Log("repairing the visible backup from the deleted source")
	r.False(s.recheck(locations).Consistent)
	s.fixFromSource(locations)

	t.Log("checking the destination has a delete marker and the recoverable photo")
	s.waitForObject(photoKey, false, source, target)
	r.Equal(sourceVersions, s.objectVersionIDs(source, photoKey))
	s.requireDeletedPhoto(target)

	r.True(s.recheck(locations).Consistent)
}

func (s *diffSuite) requireDeletedPhoto(bucket string) []string {
	t := s.T()
	t.Helper()
	r := s.Require()
	ctx := t.Context()

	var versions []objstore.CommonObjectInfo
	for version, err := range s.storeClient.ObjectVersions(ctx, bucket, photoKey) {
		r.NoError(err)
		versions = append(versions, version)
	}
	r.Len(versions, 2)
	r.True(versions[0].IsLatest)
	r.True(versions[0].IsDeleteMarker)
	if s.backend == CSwiftTestStorageBackend {
		r.NotEmpty(versions[0].Etag, "the Swift listing includes the delete marker's ETag")
	}
	r.False(versions[1].IsLatest)
	r.False(versions[1].IsDeleteMarker)
	s.requireVersionContents(bucket, photoKey, versions[1].VersionID, currentContents)

	return []string{
		versions[0].VersionID,
		versions[1].VersionID,
	}
}

func (s *diffSuite) TestSwiftHistoryWithoutCurrentVersion() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	if s.backend != CSwiftTestStorageBackend {
		t.Skip("only Swift leaves older versions without a current version after deletion by ID")
	}

	locations := s.createEmptyVersionedBuckets()
	source := entity.NewDiffLocation(locations[0].Storage, locations[0].Bucket)
	target := entity.NewDiffLocation(locations[1].Storage, locations[1].Bucket)

	t.Log("deleting the current Swift version by ID and reading the retained photo")
	for _, content := range []string{
		olderContents,
		currentContents,
	} {
		photo := strings.NewReader(content)
		r.NoError(s.storeClient.PutObject(ctx, source.Bucket, photoKey, photo, uint64(photo.Len())))
	}
	versions := s.objectVersionIDs(source.Bucket, photoKey)
	r.Len(versions, 2)
	s.removeVersion(source.Bucket, photoKey, 0)
	s.waitForObject(photoKey, false, source.Bucket, target.Bucket)
	r.Equal(versions[1:], s.objectVersionIDs(source.Bucket, photoKey))
	s.requireVersionContents(source.Bucket, photoKey, versions[1], olderContents)

	t.Log("checking the current objects agree when neither photo is visible")
	latest := s.startCheck(locations, &pb.StartDiffCheckRequest{CheckOnlyLastVersions: true})
	r.False(latest.Versioned)
	r.True(latest.Consistent)
	_, err := s.diffClient.DeleteReport(ctx, &pb.DiffCheckRequest{Locations: locations})
	r.NoError(err)

	requireReport := func(want map[uint64]entity.DiffSetEntry) {
		t.Helper()
		entries := s.reportEntries(locations, smallReportPageSize)
		r.Len(entries, len(want))
		reported := make(map[uint64]entity.DiffSetEntry)
		for _, entry := range entries {
			r.Equal(photoKey, entry.Object)
			r.Len(entry.StorageEntries, 1)
			member := entry.StorageEntries[0]
			location := entity.NewDiffLocation(member.Storage, member.Bucket)
			reported[entry.VersionIdx] = entity.NewVersionedDiffSetEntry(location, member.VersionId)
		}
		r.Equal(want, reported)
	}

	t.Log("checking the retained photo is reported as an older version")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.True(check.Versioned)
	r.False(check.Consistent)
	retained := entity.NewVersionedDiffSetEntry(source, versions[1])
	requireReport(map[uint64]entity.DiffSetEntry{1: retained})

	t.Log("comparing the retained photo with a readable copy of the same bytes")
	photo := strings.NewReader(olderContents)
	r.NoError(s.storeClient.PutObject(ctx, target.Bucket, photoKey, photo, uint64(photo.Len())))
	s.requireObjectContents(target.Bucket, photoKey, olderContents)
	targetVersions := s.objectVersionIDs(target.Bucket, photoKey)
	r.Len(targetVersions, 1)
	r.False(s.recheck(locations).Consistent)
	requireReport(map[uint64]entity.DiffSetEntry{
		0: entity.NewVersionedDiffSetEntry(target, targetVersions[0]),
		1: retained,
	})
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

	s.requireMissingVersionReport(locations, leaf)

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

	s.requireMissingVersionReport(locations, subtreeObjects...)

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

	objectPath := jointPath + differentETagKey

	err := s.storeClient.PutObject(ctx, locations[0].Bucket, objectPath, strings.NewReader(etagSourceContents), etagSourceSize)
	r.NoError(err)
	err = s.storeClient.PutObject(ctx, locations[1].Bucket, objectPath, strings.NewReader(etagTargetContents), etagTargetSize)
	r.NoError(err)

	s.checkDifferentETags(locations, objectPath, versionedBuckets)

	if s.backend == CSwiftTestStorageBackend {
		t.Log("rejecting versioned Swift repair before any work is queued")
		source := locations[0].Bucket
		target := locations[1].Bucket
		sourceVersions := s.objectVersionIDs(source, objectPath)
		targetVersions := s.objectVersionIDs(target, objectPath)
		r.NotEmpty(sourceVersions)
		r.NotEmpty(targetVersions)

		_, err = s.diffClient.Fix(ctx, &pb.StartDiffFixRequest{
			Locations:   locations,
			SourceIndex: 0,
		})
		s.requireErrorReason(err, codes.Unimplemented, "versioned Swift")

		check := s.waitForReport(locations, checkReady)
		r.True(check.Versioned)
		r.False(check.FixReady)
		r.Zero(check.FixQueued)
		r.Equal(sourceVersions, s.objectVersionIDs(source, objectPath))
		r.Equal(targetVersions, s.objectVersionIDs(target, objectPath))
		s.requireObjectContents(source, objectPath, etagSourceContents)
		s.requireObjectContents(target, objectPath, etagTargetContents)
		return
	}

	t.Log("repairing the destination from the source")
	s.fixFromSource(locations)

	s.waitForObject(objectPath, true, locations[1].Bucket)

	t.Log("rechecking the repaired buckets for consistency")
	check := s.recheck(locations)
	r.True(check.Consistent)
	r.False(check.IgnoreEtags)
	r.False(check.IgnoreSizes)
	r.True(check.Versioned)
}

func (s *diffSuite) TestVersionedExtraDestinationVersion() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()
	if s.backend == CSwiftTestStorageBackend {
		t.Skip("versioned Swift repair is unsupported")
	}

	locations := s.createEmptyVersionedBuckets()
	source := locations[0].Bucket
	target := locations[1].Bucket

	t.Log("writing two versions of both destination objects and only the current photo to the source")
	for _, key := range []string{
		photoKey,
		notesKey,
	} {
		older := strings.NewReader(olderContents)
		r.NoError(s.storeClient.PutObject(ctx, target, key, older, uint64(older.Len())))
		current := strings.NewReader(currentContents)
		r.NoError(s.storeClient.PutObject(ctx, target, key, current, uint64(current.Len())))
	}

	current := strings.NewReader(currentContents)
	r.NoError(s.storeClient.PutObject(ctx, source, photoKey, current, uint64(current.Len())))

	sourceVersions := s.objectVersionIDs(source, photoKey)
	r.Len(sourceVersions, 1)

	t.Log("checking the report omits the matching current photo but includes both versions of the notes")
	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.True(check.Versioned)
	r.False(check.Consistent)

	indexes := make(map[string][]uint64)
	for _, entry := range s.reportEntries(locations, smallReportPageSize) {
		r.Len(entry.StorageEntries, 1)
		r.Equal(locations[1].Storage, entry.StorageEntries[0].Storage)
		r.Equal(target, entry.StorageEntries[0].Bucket)
		indexes[entry.Object] = append(indexes[entry.Object], entry.VersionIdx)
	}
	r.Len(indexes, 2)
	r.Equal([]uint64{1}, indexes[photoKey])
	r.ElementsMatch([]uint64{
		0,
		1,
	}, indexes[notesKey])

	t.Log("repairing the photo history and removing the destination-only notes")
	s.fixFromSource(locations)

	s.requireObjectContents(source, photoKey, currentContents)
	s.requireObjectContents(target, photoKey, currentContents)
	r.Equal(sourceVersions, s.objectVersionIDs(source, photoKey))
	r.Len(s.objectVersionIDs(target, photoKey), 1)
	r.Empty(s.objectVersionIDs(target, notesKey))

	r.True(s.recheck(locations).Consistent)
}

func (s *diffSuite) TestVersionedRepairPreservesMatchingHistory() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	s.requireVersionDeletion()
	if s.backend == CSwiftTestStorageBackend {
		t.Skip("versioned Swift repair is unsupported")
	}

	locations := s.testLocations()
	locations = append(locations, &pb.MigrateLocation{
		Storage: CStorage3Key,
		Bucket:  locations[1].Bucket + neighborBucketSuffix,
	})
	s.purgeOnCleanup(locations)

	for _, location := range locations {
		r.NoError(s.storeClient.CreateBucket(ctx, location.Bucket))
		r.NoError(s.storeClient.EnableBucketVersioning(ctx, location.Bucket))
	}

	source := locations[0].Bucket
	backup := locations[1].Bucket
	mirror := locations[2].Bucket
	put := func(bucket, key, content string) {
		t.Helper()
		r.NoError(s.storeClient.PutObject(ctx, bucket, key, strings.NewReader(content), uint64(len(content))))
	}

	t.Log("writing matching photos to the source and backup and a different photo to the mirror")
	put(source, photoKey, currentContents)
	put(backup, photoKey, currentContents)
	put(mirror, photoKey, olderContents)

	sourceVersions := s.objectVersionIDs(source, photoKey)
	r.Len(sourceVersions, 1)
	r.NotEmpty(sourceVersions[0])

	backupVersions := s.objectVersionIDs(backup, photoKey)
	r.Len(backupVersions, 1)
	r.NotEmpty(backupVersions[0])
	r.NotEqual(sourceVersions[0], backupVersions[0])

	t.Log("writing matching current notes with an extra older version in the backup")
	put(source, notesKey, notesContents)
	put(backup, notesKey, olderContents)
	put(backup, notesKey, notesContents)
	r.Len(s.objectVersionIDs(backup, notesKey), 2)

	check := s.startCheck(locations, &pb.StartDiffCheckRequest{})
	r.True(check.Versioned)
	r.False(check.Consistent)

	t.Log("repairing the mirror and the backup notes while keeping the original backup photo")
	s.fixFromSource(locations)

	r.Equal(backupVersions, s.objectVersionIDs(backup, photoKey), "backup photo version IDs")
	s.requireVersionContents(backup, photoKey, backupVersions[0], currentContents)
	r.Len(s.objectVersionIDs(mirror, photoKey), 1)
	s.requireObjectContents(mirror, photoKey, currentContents)

	for _, target := range locations[1:] {
		r.Len(s.objectVersionIDs(target.Bucket, notesKey), 1, "notes versions in %s", target.Bucket)
		s.requireObjectContents(target.Bucket, notesKey, notesContents)
	}

	r.True(s.recheck(locations).Consistent)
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

	if s.backend == CSwiftTestStorageBackend && versionIdx == 0 {
		t.Log("checking only the current source version differs when the older Swift versions match")
		r.Len(entries, 1)
		r.Equal(leafPath, entries[0].Object)
		r.Zero(entries[0].VersionIdx)
		r.Len(entries[0].StorageEntries, 1)
		member := entries[0].StorageEntries[0]
		r.Equal(locations[0].Storage, member.Storage)
		r.Equal(locations[0].Bucket, member.Bucket)
		sourceIDs := s.objectVersionIDs(locations[0].Bucket, leafPath)
		r.NotEmpty(sourceIDs)
		r.Equal(sourceIDs[0], member.VersionId)
		return
	}

	if s.backend == CSwiftTestStorageBackend {
		versionCount *= 2
	}
	r.Len(entries, (int(versionCount)-versionIdx)*2-1)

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
