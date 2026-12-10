package checker2

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strconv"

	"testing"
	"time"

	cadmin "github.com/ceph/go-ceph/rgw/admin"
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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/rs/xid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/types/known/emptypb"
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

	purgeResultCount = 10_000
	purgePageSize    = 100
	purgeCursor      = "continuation"
)

var (
	testRnd        *gen.Rnd
	testTree       *gen.Tree[*gen.GeneratedObject]
	testTreePicker *gen.TreeRandomElementPicker[*gen.GeneratedObject]
	testCredGen    *gen.CredentialsGenerator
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

func TestSuite(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Diff Suite")
}

func setupEnvWithMinio(ctx context.Context, tree *gen.Tree[*gen.GeneratedObject], credGen *gen.CredentialsGenerator) (*TestDependencies, error) {
	localTestEnv, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		CMinioInstance: env.AsMinio(),
		CRedisInstance: env.AsRedis(),
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create test environment: %w", err)
	}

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

func setupEnvWithGoFakeS3(ctx context.Context, tree *gen.Tree[*gen.GeneratedObject], _ *gen.CredentialsGenerator) (*TestDependencies, error) {
	localTestEnv, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		CGoFakeS3Instance: env.AsGoFakeS3(),
		CRedisInstance:    env.AsRedis(),
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create test environment: %w", err)
	}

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

func setupEnvWithCeph(ctx context.Context, tree *gen.Tree[*gen.GeneratedObject], credGen *gen.CredentialsGenerator) (*TestDependencies, error) {
	localTestEnv, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		CCephInstance:  env.AsCeph(),
		CRedisInstance: env.AsRedis(),
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create test environment: %w", err)
	}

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

func setupEnvWithSwift(ctx context.Context, tree *gen.Tree[*gen.GeneratedObject], credGen *gen.CredentialsGenerator) (*TestDependencies, error) {
	localTestEnv, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		CKeystoneInstance: env.AsKeystone(),
		CSwiftInstance:    env.AsSwift(CKeystoneInstance),
		CRedisInstance:    env.AsRedis(),
	})
	if err != nil {
		return nil, fmt.Errorf("unable to create environment: %w", err)
	}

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

var _ = BeforeSuite(func() {
	orderSeed := GinkgoRandomSeed()
	seed, err := gen.TestSeedWithDefault(orderSeed)
	Expect(err).NotTo(HaveOccurred())
	if seed != orderSeed {
		AddReportEntry("Fixture seed", fmt.Sprintf("-seed=%d", seed))
	}

	rnd := gen.NewRnd(seed)
	objGen := gen.NewCommonObjectGenerator(
		gen.WithVersioned(),
		gen.WithVersionRange(2, 10),
	)
	genOpts := []gen.TreeGeneratorOption[*gen.GeneratedObject]{
		gen.WithObjectGenerator(objGen),
		gen.WithRnd[*gen.GeneratedObject](rnd),
		gen.WithForceTargetDepth[*gen.GeneratedObject](),
	}
	treeGen, err := gen.NewTreeGenerator(genOpts...)
	Expect(err).NotTo(HaveOccurred())

	tree, err := treeGen.Generate()
	Expect(err).NotTo(HaveOccurred())

	picker := gen.NewTreeRandomElementPicker(tree, rnd)

	credGen := gen.NewCredentialsGenerator(rnd)

	testRnd = rnd
	testTree = tree
	testTreePicker = picker
	testCredGen = credGen
})

var _ = Describe("Diff scenarious", Ordered, func() {
	testStorageBackends := []string{
		CMinioTestStorageBackend,
		// CGoFakeS3TestStorageBackend,
		// CCephTestStorageBackend,
		// CSwiftTestStorageBackend,
	}

	for _, testStorageBackend := range testStorageBackends {
		var emptyObjectPutOptions []objstore.PutObjectOption
		var ctx context.Context
		var cancelFunc context.CancelFunc
		var diffClient pb.DiffClient
		var chorusClient pb.ChorusClient
		var redisConfig *config.Redis
		var storeClient objstore.Common
		var contentFiller gen.ContentFiller

		BeforeAll(func() {
			ctx, cancelFunc = context.WithCancel(context.Background())

			var testDependencies *TestDependencies
			var err error
			switch testStorageBackend {
			case CMinioTestStorageBackend:
				testDependencies, err = setupEnvWithMinio(ctx, testTree, testCredGen)
			case CGoFakeS3TestStorageBackend:
				// gofakes3 reqires explicit content length definition,
				// which is omitted by S3 client if 0.
				// Unsigned put helps to overcome the issue
				emptyObjectPutOptions = append(emptyObjectPutOptions, objstore.WithUnsignedPayload())
				testDependencies, err = setupEnvWithGoFakeS3(ctx, testTree, testCredGen)
			case CCephTestStorageBackend:
				testDependencies, err = setupEnvWithCeph(ctx, testTree, testCredGen)
			case CSwiftTestStorageBackend:
				testDependencies, err = setupEnvWithSwift(ctx, testTree, testCredGen)
			default:
				Fail(fmt.Sprintf("unrecognized storage type %s", testStorageBackend))
			}
			Expect(err).NotTo(HaveOccurred())
			Expect(testDependencies).NotTo(BeNil())
			redisConfig = testDependencies.RedisConfig
			storeClient = testDependencies.ObjStoreClient
			contentFiller = testDependencies.Filler

			grpcPort, err := env.RandomFreePort()
			Expect(err).NotTo(HaveOccurred())
			httpPort, err := env.RandomFreePort()
			Expect(err).NotTo(HaveOccurred())

			err = testDependencies.ObjStoreConfig.Validate()
			Expect(err).NotTo(HaveOccurred())

			workerConf := newWorkerConfig(testDependencies.ObjStoreConfig, testDependencies.RedisConfig, grpcPort, httpPort)

			grpcAddr := fmt.Sprintf("%s:%d", "localhost", grpcPort)

			app := dom.AppInfo{
				Version: "test",
				App:     "worker",
				AppID:   xid.New().String(),
			}

			go func() {
				defer GinkgoRecover()
				// AfterAll stops this worker by cancelling ctx, and Start then reports the
				// server closing. Asserting on that would fail whichever spec happens to
				// be running when the goroutine unwinds.
				startErr := worker.Start(ctx, app, workerConf)
				if ctx.Err() != nil {
					return
				}
				Expect(startErr).NotTo(HaveOccurred())
			}()

			grpcConn, err := grpc.NewClient(grpcAddr,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithKeepaliveParams(keepalive.ClientParameters{
					Time:                10 * time.Second,
					Timeout:             time.Second,
					PermitWithoutStream: true,
				}),
			)
			Expect(err).NotTo(HaveOccurred())
			diffClient = pb.NewDiffClient(grpcConn)
			chorusClient = pb.NewChorusClient(grpcConn)

			Eventually(func(g Gomega) {
				_, err := chorusClient.GetAppVersion(ctx, &emptypb.Empty{})
				g.Expect(err).NotTo(HaveOccurred())
			}, 1*time.Minute, time.Second).Should(Succeed())
		})

		AfterAll(func() {
			cancelFunc()
		})

		Context(fmt.Sprintf("For %s unversioned buckets", testStorageBackend), func() {
			var bucket1Name string
			var bucket2Name string
			var locations []*pb.MigrateLocation

			BeforeEach(func() {
				bucket1Name = testCredGen.GenerateBucketName()
				err := storeClient.CreateBucket(ctx, bucket1Name)
				Expect(err).NotTo(HaveOccurred())

				bucket2Name = testCredGen.GenerateBucketName()
				err = storeClient.CreateBucket(ctx, bucket2Name)
				Expect(err).NotTo(HaveOccurred())

				err = contentFiller.FillBucketWithLastVersions(ctx, bucket1Name)
				Expect(err).NotTo(HaveOccurred())
				err = contentFiller.FillBucketWithLastVersions(ctx, bucket2Name)
				Expect(err).NotTo(HaveOccurred())

				locations = []*pb.MigrateLocation{
					{
						Storage: CStorage1Key,
						Bucket:  bucket1Name,
					},
					{
						Storage: CStorage2Key,
						Bucket:  bucket2Name,
					},
				}
			})

			AfterEach(func() {
				_, err := diffClient.DeleteReport(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			It("Should succeed", func() {
				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err := diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())
			})

			It("Should succeed, check only sizes", func() {
				joint := testTreePicker.RandomJointValue()
				jointPath := joint.GetFullPath()

				objectPath := jointPath + "filewithdiffetag"

				err := storeClient.PutObject(ctx, bucket1Name, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.PutObject(ctx, bucket2Name, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket1Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
					exists, err = storeClient.ObjectExists(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations:   locations,
					User:        CSyncUserKey,
					IgnoreEtags: true,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())
			})

			It("Should succeed, check only list", func() {
				joint := testTreePicker.RandomJointValue()
				jointPath := joint.GetFullPath()

				objectPath := jointPath + "filewithdiffetag"

				err := storeClient.PutObject(ctx, bucket1Name, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.PutObject(ctx, bucket2Name, objectPath, bytes.NewReader([]byte{5, 6, 7, 8, 9}), 5)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket1Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
					exists, err = storeClient.ObjectExists(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations:   locations,
					User:        CSyncUserKey,
					IgnoreSizes: true,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeTrue())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())
			})

			It("Should fail, no object", func() {
				leaf := testTreePicker.RandomLeafValue()
				leafPath := leaf.GetFullPath()

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				err := storeClient.RemoveObject(ctx, bucket2Name, leafPath)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeFalse())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				Expect(entries).To(HaveLen(1))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(leafPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(Equal(CStorage1Key))
						Expect(storageEntry.VersionId).To(BeEmpty())
					}
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())
			})

			It("Should fail, no directory", func() {
				jointSubtree := testTreePicker.RandomJointSubtree()
				subtreeObjects := slices.Collect(jointSubtree.WidthFirstValueIterator().Must())
				objectNamesToRemove := make([]string, 0, len(subtreeObjects))
				for _, subtreeObject := range subtreeObjects {
					objectNamesToRemove = append(objectNamesToRemove, subtreeObject.GetFullPath())
				}
				jointPath := objectNamesToRemove[0]
				slices.Reverse(objectNamesToRemove)

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, jointPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				err := storeClient.RemoveObjectsSingleErr(ctx, bucket2Name, objectNamesToRemove)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, jointPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeFalse())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				var elementCount uint64
				for range jointSubtree.WidthFirstValueIterator().Must() {
					elementCount += 1
				}

				Expect(entries).To(HaveLen(int(elementCount)))

				for _, entry := range entries {
					Expect(entry.Object).To(HavePrefix(jointPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(Equal(CStorage1Key))
					}
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, jointPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())
			})

			It("Should fail, no empty dir", func() {
				joint := testTreePicker.RandomJointValue()
				jointPath := joint.GetFullPath()

				emptyDirPath := jointPath + "emptydirectory/"

				err := storeClient.PutObject(ctx, bucket1Name, emptyDirPath, bytes.NewReader([]byte{}), 0, emptyObjectPutOptions...)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket1Name, emptyDirPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				Expect(entries).To(HaveLen(1))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(emptyDirPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(Equal(CStorage1Key))
					}
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, emptyDirPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())
			})

			It("Should fail, wrong etag", func() {
				joint := testTreePicker.RandomJointValue()
				jointPath := joint.GetFullPath()

				objectPath := jointPath + "filewithdiffetag"

				err := storeClient.PutObject(ctx, bucket1Name, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.PutObject(ctx, bucket2Name, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket1Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
					exists, err = storeClient.ObjectExists(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				Expect(entries).To(HaveLen(2))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(objectPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(BeElementOf(CStorage1Key, CStorage2Key))
						Expect(storageEntry.VersionId).To(BeEmpty())
					}
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())
			})
		})

		Context(fmt.Sprintf("For %s versioned buckets", testStorageBackend), func() {
			var bucket1Name string
			var bucket2Name string
			var locations []*pb.MigrateLocation

			// gofakes3 reports success for a version-scoped delete and keeps the object.
			// Removing the destination version is the first step of every versioned fix.
			requiresVersionDelete := func() {
				if testStorageBackend == CGoFakeS3TestStorageBackend {
					Skip("gofakes3 ignores deletion of a single object version")
				}
			}

			BeforeEach(func() {
				bucket1Name = testCredGen.GenerateBucketName()
				err := storeClient.CreateBucket(ctx, bucket1Name)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.EnableBucketVersioning(ctx, bucket1Name)
				Expect(err).NotTo(HaveOccurred())

				bucket2Name = testCredGen.GenerateBucketName()
				err = storeClient.CreateBucket(ctx, bucket2Name)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.EnableBucketVersioning(ctx, bucket2Name)
				Expect(err).NotTo(HaveOccurred())

				err = contentFiller.FillBucket(ctx, bucket1Name)
				Expect(err).NotTo(HaveOccurred())
				err = contentFiller.FillBucket(ctx, bucket2Name)
				Expect(err).NotTo(HaveOccurred())

				locations = []*pb.MigrateLocation{
					{
						Storage: CStorage1Key,
						Bucket:  bucket1Name,
					},
					{
						Storage: CStorage2Key,
						Bucket:  bucket2Name,
					},
				}
			})

			AfterEach(func() {
				_, err := diffClient.DeleteReport(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			It("Should succeed and purge a large report", func() {
				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err := diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())

				By("seeding a large completed report")
				configDB := util.NewRedis(redisConfig, redisConfig.ConfigDB)
				defer func() { Expect(configDB.Close()).To(Succeed()) }()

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
				Expect(exec.Exec(ctx)).To(Succeed())
				tokens, err := store.DiffIDToTokensConverter(id)
				Expect(err).NotTo(HaveOccurred())
				keys, err := configDB.Keys(ctx, sets.MakeWildcardSelector(tokens...)).Result()
				Expect(err).NotTo(HaveOccurred())
				Expect(keys).To(HaveLen(purgeResultCount))

				cursors := store.NewDiffListStateStore(configDB)
				cursor := entity.NewDiffObjectID(id, source.Storage, source.Bucket, "purge/")
				Expect(cursors.Set(ctx, cursor, purgeCursor)).To(Succeed())
				// Historical listing cursors omit the bucket field.
				legacyCursor := "cc:listed:" + tokens[0] + ":" + source.Storage + ":purge/"
				Expect(configDB.Set(ctx, legacyCursor, purgeCursor, 0).Err()).To(Succeed())
				fix := entity.NewDiffFixID(id, target.Storage)
				copies := store.NewDiffFixCopySetStore(configDB)
				_, err = copies.Add(ctx, fix, entity.NewDiffFixCopyObject("copy", false))
				Expect(err).NotTo(HaveOccurred())
				removes := store.NewDiffFixRemoveSetStore(configDB)
				_, err = removes.Add(ctx, fix, "remove")
				Expect(err).NotTo(HaveOccurred())

				neighbor := entity.NewDiffID(source, entity.NewDiffLocation(target.Storage, source.Bucket))
				neighborObject := entity.NewVersionedNameDiffSetID(neighbor, "purge:"+tokens[0]+":object", 0)
				Expect(sets.Add(ctx, neighborObject, entry, storageCount)).To(Succeed())
				defer func() {
					_, err := sets.Drop(ctx, neighborObject)
					Expect(err).NotTo(HaveOccurred())
				}()

				By("purging the report and checking what remains")
				reportRequest := &pb.DiffCheckRequest{Locations: locations}
				_, err = diffClient.DeleteReport(ctx, reportRequest)
				Expect(err).NotTo(HaveOccurred())

				member, err := store.NewDiffIDStore(configDB).IsMember(ctx, struct{}{}, id)
				Expect(err).NotTo(HaveOccurred())
				Expect(member).To(BeFalse())
				_, err = store.NewDiffSettingsStore(configDB).Get(ctx, id)
				Expect(err).To(MatchError(dom.ErrNotFound))
				hasResults, err := sets.HasIDs(ctx, tokens...)
				Expect(err).NotTo(HaveOccurred())
				Expect(hasResults).To(BeFalse())
				_, err = cursors.Get(ctx, cursor)
				Expect(err).To(MatchError(dom.ErrNotFound))
				exists, err := configDB.Exists(ctx, legacyCursor).Result()
				Expect(err).NotTo(HaveOccurred())
				Expect(exists).To(BeZero())
				copyEntries, err := copies.Get(ctx, fix)
				Expect(err).NotTo(HaveOccurred())
				Expect(copyEntries).To(BeEmpty())
				removals, err := removes.Get(ctx, fix)
				Expect(err).NotTo(HaveOccurred())
				Expect(removals).To(BeEmpty())
				neighborEntries, err := sets.Get(ctx, neighborObject)
				Expect(err).NotTo(HaveOccurred())
				Expect(neighborEntries).To(Equal([]entity.DiffSetEntry{entry}))

				By("repeating the purge and starting another check for the same locations")
				_, err = diffClient.DeleteReport(ctx, reportRequest)
				Expect(err).NotTo(HaveOccurred())
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())
				Eventually(func(g Gomega) {
					report, err := diffClient.GetReport(ctx, reportRequest)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(report.GetCheck().GetReady()).To(BeTrue())
				}, time.Minute, 100*time.Millisecond).Should(Succeed())
				page, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  purgePageSize,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(page.Entries).To(BeEmpty())
			})

			It("Should succeed, check only sizes", func() {
				leaf := testTreePicker.RandomLeafValue()
				objectPath := leaf.GetFullPath()

				err := storeClient.PutObject(ctx, bucket1Name, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.PutObject(ctx, bucket2Name, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					stat1, err := storeClient.ObjectInfo(ctx, bucket1Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(stat1.Size).To(BeNumerically("==", 4))
					stat2, err := storeClient.ObjectInfo(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(stat2.Size).To(BeNumerically("==", 4))
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations:   locations,
					User:        CSyncUserKey,
					IgnoreEtags: true,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())
			})

			It("Should succeed, check only list", func() {
				leaf := testTreePicker.RandomLeafValue()
				objectPath := leaf.GetFullPath()

				err := storeClient.PutObject(ctx, bucket1Name, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.PutObject(ctx, bucket2Name, objectPath, bytes.NewReader([]byte{5, 6, 7, 8, 9}), 5)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					stat1, err := storeClient.ObjectInfo(ctx, bucket1Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(stat1.Size).To(BeNumerically("==", 4))
					stat2, err := storeClient.ObjectInfo(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(stat2.Size).To(BeNumerically("==", 5))
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations:   locations,
					User:        CSyncUserKey,
					IgnoreSizes: true,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeTrue())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())
			})

			It("Should succeed, check only last version", func() {
				requiresVersionDelete()

				leaf := testTreePicker.RandomLeafValue()
				leafPath := leaf.GetFullPath()
				versionCount := leaf.GetVersionCount()
				Expect(versionCount).To(BeNumerically(">", 0))
				versionIdx := testRnd.IntInRange(1, int(versionCount)-1)

				objectIter := storeClient.ListObjects(ctx, bucket2Name, objstore.WithPrefix(leafPath), objstore.WithVersions())

				versionId := ""
				currentVersionIdx := 0
				for objectInfo, err := range objectIter {
					Expect(err).NotTo(HaveOccurred())

					if currentVersionIdx == versionIdx {
						versionId = objectInfo.VersionID
						break
					}

					currentVersionIdx++
				}
				Expect(versionId).NotTo(BeEmpty())

				err := storeClient.RemoveObject(ctx, bucket2Name, leafPath, objstore.WithVersionID(versionId))
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath, objstore.WithVersionID(versionId))
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeFalse())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations:             locations,
					User:                  CSyncUserKey,
					CheckOnlyLastVersions: true,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeFalse())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  10,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).To(HaveLen(0))

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).To(HaveOccurred())
			})

			It("Should fail, no object", func() {
				requiresVersionDelete()

				leaf := testTreePicker.RandomLeafValue()
				leafPath := leaf.GetFullPath()

				err := storeClient.RemoveObject(ctx, bucket2Name, leafPath)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeFalse())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				var expectedDiffCount int
				if testStorageBackend == CSwiftTestStorageBackend {
					expectedDiffCount = int(leaf.GetVersionCount()) * 2
				} else {
					expectedDiffCount = int(leaf.GetVersionCount())
				}
				Expect(entries).To(HaveLen(expectedDiffCount))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(leafPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(Equal(CStorage1Key))
						Expect(storageEntry.VersionId).NotTo(BeEmpty())
					}
				}

				// Swift versioned bucket migration is not supported
				if testStorageBackend == CSwiftTestStorageBackend {
					return
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())
			})

			It("Should fail, no directory", func() {
				requiresVersionDelete()

				jointSubtree := testTreePicker.RandomJointSubtree()
				subtreeObjects := slices.Collect(jointSubtree.WidthFirstValueIterator().Must())
				objectNamesToRemove := make([]string, 0, len(subtreeObjects))
				for _, subtreeObject := range subtreeObjects {
					objectNamesToRemove = append(objectNamesToRemove, subtreeObject.GetFullPath())
				}
				jointPath := objectNamesToRemove[0]
				slices.Reverse(objectNamesToRemove)

				err := storeClient.RemoveObjectsSingleErr(ctx, bucket2Name, objectNamesToRemove)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, jointPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeFalse())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				var expectedDiffCount int
				for value := range jointSubtree.WidthFirstValueIterator().Must() {
					if testStorageBackend == CSwiftTestStorageBackend && value.GetNodeType() == gen.CLeafTreeNodeType {
						expectedDiffCount += int(value.GetVersionCount()) * 2
					} else {
						expectedDiffCount += int(value.GetVersionCount())
					}
				}

				Expect(entries).To(HaveLen(expectedDiffCount))

				for _, entry := range entries {
					Expect(entry.Object).To(HavePrefix(jointPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(Equal(CStorage1Key))
					}
				}

				// Swift versioned bucket migration is not supported
				if testStorageBackend == CSwiftTestStorageBackend {
					return
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, jointPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())
			})

			It("Should fail, no empty dir", func() {
				joint := testTreePicker.RandomJointValue()
				jointPath := joint.GetFullPath()

				emptyDirPath := jointPath + "emptydirectory/"

				err := storeClient.PutObject(ctx, bucket1Name, emptyDirPath, bytes.NewReader([]byte{}), 0, emptyObjectPutOptions...)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket1Name, emptyDirPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				Expect(entries).To(HaveLen(1))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(emptyDirPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(Equal(CStorage1Key))
					}
				}

				// Swift versioned bucket migration is not supported
				if testStorageBackend == CSwiftTestStorageBackend {
					return
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, emptyDirPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())
			})

			It("Should fail, wrong etag", func() {
				requiresVersionDelete()

				joint := testTreePicker.RandomJointValue()
				jointPath := joint.GetFullPath()

				objectPath := jointPath + "filewithdiffetag"

				err := storeClient.PutObject(ctx, bucket1Name, objectPath, bytes.NewReader([]byte{1, 2, 3, 4}), 4)
				Expect(err).NotTo(HaveOccurred())
				err = storeClient.PutObject(ctx, bucket2Name, objectPath, bytes.NewReader([]byte{5, 6, 7, 8}), 4)
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket1Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
					exists, err = storeClient.ObjectExists(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				Expect(entries).To(HaveLen(2))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(objectPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(BeElementOf(CStorage1Key, CStorage2Key))
						Expect(storageEntry.VersionId).NotTo(BeEmpty())
					}
				}

				// Swift versioned bucket migration is not supported
				if testStorageBackend == CSwiftTestStorageBackend {
					return
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, objectPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())
			})

			It("Should fail, wrong version count", func() {
				requiresVersionDelete()

				leaf := testTreePicker.RandomLeafValue()
				leafPath := leaf.GetFullPath()
				versionCount := leaf.GetVersionCount()
				Expect(versionCount).To(BeNumerically(">", 0))
				versionIdx := testRnd.IntInRange(0, int(versionCount)-1)

				objectIter := storeClient.ListObjects(ctx, bucket2Name, objstore.WithPrefix(leafPath), objstore.WithVersions())

				versionId := ""
				currentVersionIdx := 0
				for objectInfo, err := range objectIter {
					Expect(err).NotTo(HaveOccurred())

					if currentVersionIdx == versionIdx {
						versionId = objectInfo.VersionID
						break
					}

					currentVersionIdx++
				}
				Expect(versionId).NotTo(BeEmpty())

				err := storeClient.RemoveObject(ctx, bucket2Name, leafPath, objstore.WithVersionID(versionId))
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath, objstore.WithVersionID(versionId))
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeFalse())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				checkRequest := &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				}
				_, err = diffClient.Start(ctx, checkRequest)
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())

				var entries []*pb.DiffCheckReportEntry
				var cursor uint64
				for {
					checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
						Locations: locations,
						PageSize:  1000,
						Cursor:    cursor,
					})
					Expect(err).NotTo(HaveOccurred())

					entries = append(entries, checkEntries.Entries...)

					if checkEntries.Cursor == 0 {
						break
					}

					cursor = checkEntries.Cursor
				}

				var expectedDiffCount int
				if testStorageBackend == CSwiftTestStorageBackend {
					// deleting object version marked as latest in swift means marking whole object version set as deleted.
					if versionIdx != 0 {
						expectedDiffCount = (int(versionCount)*2-versionIdx)*2 - 1
					} else {
						expectedDiffCount = int(versionCount) * 2
					}
				} else {
					expectedDiffCount = (int(versionCount)-versionIdx)*2 - 1
				}
				Expect(entries).To(HaveLen(expectedDiffCount))

				for _, entry := range entries {
					Expect(entry.Object).To(Equal(leafPath))
					for _, storageEntry := range entry.StorageEntries {
						Expect(storageEntry.Storage).To(BeElementOf(CStorage1Key, CStorage2Key))
						Expect(storageEntry.VersionId).NotTo(BeEmpty())
					}
				}

				// Swift versioned bucket migration is not supported
				if testStorageBackend == CSwiftTestStorageBackend {
					return
				}

				_, err = diffClient.Fix(ctx, &pb.StartDiffFixRequest{
					Locations:   locations,
					SourceIndex: 0,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
					g.Expect(getCheckResponse.Check.FixReady).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Eventually(func(g Gomega) {
					exists, err := storeClient.ObjectExists(ctx, bucket2Name, leafPath)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(exists).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				_, err = diffClient.Restart(ctx, &pb.DiffCheckRequest{
					Locations: locations,
				})
				Expect(err).NotTo(HaveOccurred())

				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())

				Expect(getCheckResponse.Check.Consistent).To(BeTrue())
				Expect(getCheckResponse.Check.IgnoreEtags).To(BeFalse())
				Expect(getCheckResponse.Check.IgnoreSizes).To(BeFalse())
				Expect(getCheckResponse.Check.Versioned).To(BeTrue())
			})

			It("Should fail, object name is the start of another object name", func() {
				objectPath := "name-prefix/a"
				for _, name := range []string{objectPath, objectPath + "-b"} {
					for _, bucket := range []string{bucket1Name, bucket2Name} {
						for i := range 2 {
							// bucket2 misses the latest version of the object
							if bucket == bucket2Name && name == objectPath && i == 1 {
								continue
							}
							content := []byte(fmt.Sprintf("%s %d", name, i))
							err := storeClient.PutObject(ctx, bucket, name, bytes.NewReader(content), uint64(len(content)))
							Expect(err).NotTo(HaveOccurred())
						}
					}
				}

				_, err := diffClient.Start(ctx, &pb.StartDiffCheckRequest{
					Locations: locations,
					User:      CSyncUserKey,
				})
				Expect(err).NotTo(HaveOccurred())

				var getCheckResponse *pb.GetDiffCheckReportResponse
				Eventually(func(g Gomega) {
					getCheckResponse, err = diffClient.GetReport(ctx, &pb.DiffCheckRequest{Locations: locations})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getCheckResponse).NotTo(BeNil())
					g.Expect(getCheckResponse.Check).NotTo(BeNil())
					g.Expect(getCheckResponse.Check.Ready).To(BeTrue())
				}, 1*time.Minute, time.Millisecond*100).Should(Succeed())
				Expect(getCheckResponse.Check.Consistent).To(BeFalse())

				checkEntries, err := diffClient.GetReportEntries(ctx, &pb.GetDiffCheckReportEntriesRequest{
					Locations: locations,
					PageSize:  1000,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(checkEntries.Entries).NotTo(BeEmpty())
				for _, entry := range checkEntries.Entries {
					Expect(entry.Object).To(Equal(objectPath))
				}
			})
		})
	}
})
