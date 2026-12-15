package env

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack"
	kcredentials "github.com/gophercloud/gophercloud/v2/openstack/identity/v3/credentials"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/projects"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/roles"
	"github.com/gophercloud/gophercloud/v2/openstack/identity/v3/users"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/containers"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/objects"
	"github.com/minio/madmin-go/v4"
	"github.com/minio/minio-go/v7"
	mcredentials "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/suite"

	"github.com/clyso/chorus/pkg/vault"
)

const (
	vaultExampleKey      = "example"
	vaultExamplePolicy   = "example-reader-writer"
	vaultCreateOnly      = 0
	redisTestTTL         = time.Minute
	vaultTestComponent   = "vault"
	openBaoTestComponent = "openbao"

	binaryContentType = "application/octet-stream"

	minioReadWritePolicy = "readwrite"
	minioTestUsername    = "miniotest"
	minioTestPassword    = "miniotest"
	s3TestBucketName     = "test"
	s3TestObjectName     = "test.txt"

	keystoneTestProjectName    = "demo"
	keystoneTestUsername       = "demo"
	keystoneTestPassword       = "demo"
	keystoneTestEC2AccessToken = "a7f1e798b7c2417cba4a02de97dc3cdc"
	keystoneTestEC2SecretToken = "18f4f6761ada4e3795fa5273c30349b9"
	keystoneEC2CredentialsType = "ec2"

	swiftTestContainerName = "test"
	swiftTestObjectName    = "test.txt"

	keystoneTestComponentKey  = "keystone"
	redisTestComponentKey     = "redis"
	minioTestComponentKey     = "minio"
	swiftTestComponentKey     = "swift"
	cephTestComponentKey      = "ceph"
	garageTestComponentKey    = "garage"
	seaweedFSTestComponentKey = "seaweedfs"

	redisTestKey   = "redistestkey"
	redisTestValue = "redistestval"
)

type keystoneEC2Credentials struct {
	Access string `json:"access"`
	Secret string `json:"secret"`
}

type exampleSecret struct {
	Value string `json:"value"`
}

type environmentSuite struct {
	suite.Suite
	env *TestEnvironment
}

func TestEnv(t *testing.T) {
	t.Skip("Example of provisioning and using test containers")
	suite.Run(t, new(environmentSuite))
}

func (s *environmentSuite) SetupSuite() {
	t := s.T()
	r := s.Require()

	t.Log("Starting the storage services and credential providers")
	environmentCtx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	t.Cleanup(cancel)

	componentConfig := map[string]ComponentCreationConfig{
		vaultTestComponent:        AsVault(WithDisabledSTDOutLog(), WithDisabledSTDErrLog()),
		openBaoTestComponent:      AsOpenBao(WithDisabledSTDOutLog(), WithDisabledSTDErrLog()),
		minioTestComponentKey:     AsMinio(WithDisabledSTDErrLog(), WithDisabledSTDOutLog()),
		keystoneTestComponentKey:  AsKeystone(),
		redisTestComponentKey:     AsRedis(WithDisabledSTDOutLog()),
		swiftTestComponentKey:     AsSwift(keystoneTestComponentKey),
		cephTestComponentKey:      AsCeph(WithKeystone(keystoneTestComponentKey)),
		garageTestComponentKey:    AsGarage(),
		seaweedFSTestComponentKey: AsSeaweedFS(),
	}

	testEnv, err := NewTestEnvironment(environmentCtx, componentConfig)
	r.NoError(err)

	s.env = testEnv
	t.Cleanup(func() {
		t.Log("Stopping the test environment")
		r.NoError(testEnv.Terminate(environmentCtx))
	})

	s.createMinioUser()
	s.createKeystoneUser()
}

// Use admin access only for provisioning. The upload runs under the new account.
func (s *environmentSuite) createMinioUser() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	t.Log("Creating a MinIO user with read and write access")
	minioAccessConfig, err := s.env.GetMinioAccessConfig(minioTestComponentKey)
	r.NoError(err)

	minioS3Endpoint := minioAccessConfig.Host.LocalAddress(minioAccessConfig.S3Port)
	adminClient, err := madmin.NewWithOptions(minioS3Endpoint, &madmin.Options{
		Creds:  mcredentials.NewStaticV4(minioAccessConfig.User, minioAccessConfig.Password, ""),
		Secure: false,
	})
	r.NoError(err)

	err = adminClient.AddUser(ctx, minioTestUsername, minioTestPassword)
	r.NoError(err)

	_, err = adminClient.AttachPolicy(ctx, madmin.PolicyAssociationReq{
		Policies: []string{minioReadWritePolicy},
		User:     minioTestUsername,
	})
	r.NoError(err)
}

// One Keystone identity must work for both Swift requests and Ceph's S3 API.
func (s *environmentSuite) createKeystoneUser() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	t.Log("Granting the Keystone user access to Swift and Ceph")
	keystoneAccessConfig, err := s.env.GetKeystoneAccessConfig(keystoneTestComponentKey)
	r.NoError(err)

	swiftAccessConfig, err := s.env.GetSwiftAccessConfig(swiftTestComponentKey)
	r.NoError(err)

	cephAccessConfig, err := s.env.GetCephAccessConfig(cephTestComponentKey)
	r.NoError(err)

	providerClient, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: keystoneIdentityEndpoint(keystoneAccessConfig.Host.Local, keystoneAccessConfig.ExternalPort.Forwarded),
		Username:         keystoneAccessConfig.User,
		Password:         keystoneAccessConfig.Password,
		DomainName:       keystoneAccessConfig.DefaultDomain.Name,
		TenantName:       keystoneAccessConfig.TenantName,
	})
	r.NoError(err)

	identityClient, err := openstack.NewIdentityV3(providerClient, gophercloud.EndpointOpts{})
	r.NoError(err)

	newProject, err := projects.Create(ctx, identityClient, projects.CreateOpts{
		DomainID: keystoneAccessConfig.DefaultDomain.ID,
		Name:     keystoneTestProjectName,
	}).Extract()
	r.NoError(err)

	newUser, err := users.Create(ctx, identityClient, users.CreateOpts{
		Name:     keystoneTestUsername,
		Password: keystoneTestPassword,
		DomainID: keystoneAccessConfig.DefaultDomain.ID,
	}).Extract()
	r.NoError(err)

	err = roles.Assign(ctx, identityClient, swiftAccessConfig.Keystone.OperatorRole.ID, roles.AssignOpts{
		UserID:    newUser.ID,
		ProjectID: newProject.ID,
	}).ExtractErr()
	r.NoError(err)

	err = roles.Assign(ctx, identityClient, cephAccessConfig.Keystone.OperatorRole.ID, roles.AssignOpts{
		UserID:    newUser.ID,
		ProjectID: newProject.ID,
	}).ExtractErr()
	r.NoError(err)

	ec2Creds := keystoneEC2Credentials{
		Access: keystoneTestEC2AccessToken,
		Secret: keystoneTestEC2SecretToken,
	}

	serializedEC2Creds, err := json.Marshal(ec2Creds)
	r.NoError(err)

	_, err = kcredentials.Create(ctx, identityClient, kcredentials.CreateOpts{
		ProjectID: newProject.ID,
		UserID:    newUser.ID,
		Type:      keystoneEC2CredentialsType,
		Blob:      string(serializedEC2Creds),
	}).Extract()
	r.NoError(err)
}

func (s *environmentSuite) TestMinioUpload() {
	r := s.Require()
	cfg, err := s.env.GetMinioAccessConfig(minioTestComponentKey)
	r.NoError(err)

	endpoint := cfg.Host.LocalAddress(cfg.S3Port)
	s.uploadS3(endpoint, minioTestUsername, minioTestPassword, "")
}

// Ceph exposes both APIs for the same project. Exercise the EC2 key and the Keystone login separately.
func (s *environmentSuite) TestCephWithKeystone() {
	r := s.Require()
	cfg, err := s.env.GetCephAccessConfig(cephTestComponentKey)
	r.NoError(err)

	endpoint := cfg.Host.LocalAddress(cfg.Port)
	s.uploadS3(endpoint, keystoneTestEC2AccessToken, keystoneTestEC2SecretToken, "")
	s.uploadSwift(CKeystoneCephEndpointName)
}

func (s *environmentSuite) TestSwiftWithKeystone() {
	s.uploadSwift(CKeystoneSwiftEndpointName)
}

func (s *environmentSuite) TestGarageUpload() {
	r := s.Require()
	cfg, err := s.env.GetGarageAccessConfig(garageTestComponentKey)
	r.NoError(err)

	endpoint := cfg.Host.LocalAddress(cfg.S3Port)
	s.uploadS3(endpoint, cfg.AccessToken, cfg.SecretToken, cfg.Region)
}

func (s *environmentSuite) TestSeaweedFSUpload() {
	r := s.Require()
	cfg, err := s.env.GetSeaweedFSAccessConfig(seaweedFSTestComponentKey)
	r.NoError(err)

	endpoint := cfg.Host.LocalAddress(cfg.S3Port)
	s.uploadS3(endpoint, cfg.AccessToken, cfg.SecretToken, "")
}

func (s *environmentSuite) uploadS3(endpoint, user, password, region string) {
	s.T().Helper()
	r := s.Require()
	ctx := s.T().Context()

	client, err := minio.New(endpoint, &minio.Options{
		Creds:  mcredentials.NewStaticV4(user, password, ""),
		Region: region,
		Secure: false,
	})
	r.NoError(err)

	s.T().Logf("Creating an S3 bucket and uploading an object through %s", endpoint)
	r.NoError(client.MakeBucket(ctx, s3TestBucketName, minio.MakeBucketOptions{}))

	data := strings.NewReader(proxyServerConf)
	_, err = client.PutObject(ctx, s3TestBucketName, s3TestObjectName, data, data.Size(), minio.PutObjectOptions{})
	r.NoError(err)

	s.T().Log("Reading the object through the same S3 account")
	object, err := client.GetObject(ctx, s3TestBucketName, s3TestObjectName, minio.GetObjectOptions{})
	r.NoError(err)
	s.T().Cleanup(func() { r.NoError(object.Close()) })

	content, err := io.ReadAll(object)
	r.NoError(err)
	r.Equal(proxyServerConf, string(content))
}

func (s *environmentSuite) uploadSwift(endpointName string) {
	s.T().Helper()
	r := s.Require()
	ctx := s.T().Context()

	cfg, err := s.env.GetKeystoneAccessConfig(keystoneTestComponentKey)
	r.NoError(err)

	provider, err := openstack.AuthenticatedClient(ctx, gophercloud.AuthOptions{
		IdentityEndpoint: keystoneIdentityEndpoint(cfg.Host.Local, cfg.ExternalPort.Forwarded),
		Username:         keystoneTestUsername,
		Password:         keystoneTestPassword,
		TenantName:       keystoneTestProjectName,
		DomainName:       cfg.DefaultDomain.Name,
	})
	r.NoError(err)

	client, err := openstack.NewObjectStorageV1(provider, gophercloud.EndpointOpts{
		Type:         CKeystoneObjectStoreServiceType,
		Name:         endpointName,
		Availability: gophercloud.AvailabilityPublic,
	})
	r.NoError(err)

	s.T().Logf("Creating a Swift container and uploading an object through %s", endpointName)
	_, err = containers.Create(ctx, client, swiftTestContainerName, containers.CreateOpts{}).Extract()
	r.NoError(err)

	data := strings.NewReader(proxyServerConf)
	_, err = objects.Create(ctx, client, swiftTestContainerName, swiftTestObjectName, objects.CreateOpts{
		Content:       data,
		ContentLength: data.Size(),
		ContentType:   binaryContentType,
	}).Extract()
	r.NoError(err)

	s.T().Log("Reading the object with the Keystone user's credentials")
	download := objects.Download(ctx, client, swiftTestContainerName, swiftTestObjectName, objects.DownloadOpts{})
	content, err := download.ExtractContent()
	r.NoError(err)
	r.Equal(proxyServerConf, string(content))
}

func (s *environmentSuite) TestRedis() {
	r := s.Require()
	ctx := s.T().Context()

	cfg, err := s.env.GetRedisAccessConfig(redisTestComponentKey)
	r.NoError(err)

	client := redis.NewClient(&redis.Options{
		Addr:     cfg.Host.LocalAddress(cfg.Port),
		Password: cfg.Password,
	})
	s.T().Cleanup(func() { r.NoError(client.Close()) })

	s.T().Log("Writing and reading a Redis key using the provisioned password")
	r.NoError(client.Set(ctx, redisTestKey, redisTestValue, redisTestTTL).Err())
	value, err := client.Get(ctx, redisTestKey).Result()
	r.NoError(err)
	r.Equal(redisTestValue, value)
}

// Use the bootstrap token only to grant access to one key. The read and
// write use the same token-file client as a Chorus credential provider.
func (s *environmentSuite) TestVaultKV() {
	for _, name := range []string{
		vaultTestComponent,
		openBaoTestComponent,
	} {
		s.Run(name, func() {
			t := s.T()
			r := s.Require()
			ctx := t.Context()

			t.Log("Granting a new token permission to create and read one key")
			cfg, err := s.env.GetVaultAccessConfig(name)
			r.NoError(err)
			r.NotEmpty(cfg.CAPEM)

			admin, err := cfg.Client(cfg.RootToken)
			r.NoError(err)

			policy := VaultPolicy{Name: vaultExamplePolicy}
			policy.Grant(path.Join(CVaultMount, "data", vaultExampleKey), "create", "read")
			token, err := policy.CreateToken(ctx, admin)
			r.NoError(err)

			// Only Chorus needs host files. The server reads its own copies inside the container.
			dir := t.TempDir()
			caFile := filepath.Join(dir, CVaultCAFile)
			tokenFile := filepath.Join(dir, "token")
			r.NoError(os.WriteFile(caFile, cfg.CAPEM, CVaultFileMode))
			r.NoError(os.WriteFile(tokenFile, []byte(token), CVaultFileMode))

			client, err := vault.NewKVClient(cfg.Address(), caFile, tokenFile, CVaultRequestTimeout)
			r.NoError(err)

			t.Log("Creating the first version without overwriting an existing key")
			want := exampleSecret{Value: "example"}
			data, err := json.Marshal(want)
			r.NoError(err)

			version, err := client.Write(ctx, CVaultMount, vaultExampleKey, data, vaultCreateOnly)
			r.NoError(err)
			r.Equal(int64(1), version)

			t.Log("Reading the stored value and checking the version")
			current, data, err := client.Read(ctx, CVaultMount, vaultExampleKey)
			r.NoError(err)
			r.Equal(version, current)

			var got exampleSecret
			r.NoError(json.Unmarshal(data, &got))
			r.Equal(want, got)
		})
	}
}
