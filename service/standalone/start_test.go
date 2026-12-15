/*
 * Copyright © 2023 Clyso GmbH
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

package standalone

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const (
	defaultShutdownTimeout   = 5 * time.Second
	demoStorageCount         = 2
	standaloneRequestTimeout = 5 * time.Second
	proxyPollInterval        = 100 * time.Millisecond
	credentialDirectoryMode  = 0o700
	credentialFileMode       = 0o600
	swiftProjectID           = "1234abcd"
	testShutdownTimeout      = 500 * time.Millisecond
	serviceStopTimeout       = 5 * time.Second
	serviceStartTimeout      = 5 * time.Second
	startupPollInterval      = 10 * time.Millisecond
)

const (
	sharedProviderYAML = `credentialProviders:
  shared:
    type: redis
    disableEncryption: true
storage:
  main: source
  storages:
    source: &source
      type: S3
      address: source.example.test
      provider: Other
      credentialProvider: shared
proxy:
  storage:
    main: source
    storages:
      source: *source
  auth:
    useStorage: source
`

	mixedProvidersYAML = `credentialProviders:
  managed:
    type: redis
    masterPassword: synthetic-test-password
storage: &storages
  main: source
  storages:
    source:
      type: S3
      provider: Other
      credentialProvider: managed
    follower:
      type: S3
      provider: Other
      credentials:
        member:
          accessKeyID: test-access
          secretAccessKey: test-secret
proxy:
  storage: *storages
  auth:
    useStorage: source
`

	noProxyYAML = `proxy:
  enabled: false
api:
  enabled: true
storage:
  storages:
    one:
      type: S3
      credentials:
        user1:
          accessKeyID: testKey1
          secretAccessKey: testSecretKey1
      provider: Other
`

	workerOnlyYAML = `credentialProviders:
  managed:
    type: filesystem
    directory: /run/chorus/credentials
storage:
  main: source
  storages:
    source:
      type: S3
      provider: Other
      credentialProvider: managed
proxy:
  enabled: false
`

	swiftStorageYAML = `credentialProviders:
  managed:
    type: filesystem
    directory: /run/chorus/credentials
storage:
  main: archive
  storages:
    archive:
      type: SWIFT
      credentialProvider: managed
      authURL: http://identity.example.test
      storageEndpointName: archive
proxy:
  auth: null
  storage:
    main: archive
    storages:
      archive:
        type: SWIFT
        storageURL: http://swift.example.test
`
)

const (
	standaloneSource   = "source"
	standaloneFollower = "follower"
	sharedProvider     = "shared"
	archiveStorage     = "archive"
)

type swiftCredentialFile struct {
	Username   string `json:"username"`
	Password   string `json:"password"`
	DomainName string `json:"domainName"`
	TenantName string `json:"tenantName"`
}

func TestStandaloneCredentialProviders(t *testing.T) {
	r := require.New(t)

	t.Log("bind both services to the same root provider")
	conf, err := GetConfig(config.Reader(strings.NewReader(sharedProviderYAML), "standalone credentials"))
	r.NoError(err)
	r.NoError(conf.Validate())

	t.Log("check the startup copies preserve the root registry without sharing mutable settings")
	workerConfig, proxyConfig, err := conf.serviceConfigs()
	r.NoError(err)
	r.NotNil(proxyConfig)
	r.NoError(workerConfig.Validate())
	r.NoError(proxyConfig.Validate())

	r.Equal(sharedProvider, proxyConfig.Storage.Storages[standaloneSource].CredentialProvider)
	r.NotSame(workerConfig.Redis, proxyConfig.Redis)
	r.Equal(workerConfig.Redis.GetAddresses(), proxyConfig.Redis.GetAddresses())
	r.NotNil(proxyConfig.CredentialProviders[sharedProvider].Redis)
	proxyConfig.CredentialProviders[sharedProvider].Redis.DisableEncryption = false
	r.True(workerConfig.CredentialProviders[sharedProvider].Redis.DisableEncryption)
	r.True(conf.CredentialProviders[sharedProvider].Redis.DisableEncryption)

	t.Log("reject an unknown provider on the embedded Proxy even when the Worker is valid")
	storage := conf.Proxy.Storage.Storages[standaloneSource]
	storage.CredentialProvider = "missing"
	conf.Proxy.Storage.Storages[standaloneSource] = storage
	r.ErrorContains(conf.Validate(), "missing")
}

func TestStandaloneStart(t *testing.T) {
	t.Run("default config", func(t *testing.T) {
		r := require.New(t)

		t.Log("start the standalone services with the two default S3 storages")
		conf, err := GetConfig()
		r.NoError(err)
		r.False(conf.Storage.DisableProxy)
		r.Equal(defaultShutdownTimeout, conf.ShutdownTimeout)
		r.Len(conf.Storage.Storages, demoStorageCount)

		api := startStandalone(t, conf)
		t.Log("the bundled demo still accepts additional users in embedded Redis")
		r.NoError(addStandaloneUser(t, api, conf.Storage.Main))
	})

	t.Run("without proxy and main storage", func(t *testing.T) {
		r := require.New(t)

		t.Log("start a Worker with inline credentials and no main storage")
		conf, err := GetConfig(config.Reader(strings.NewReader(noProxyYAML), "standalone without proxy"))
		r.NoError(err)
		r.True(conf.Storage.DisableProxy)
		r.Empty(conf.Storage.Main)
		r.Equal(defaultShutdownTimeout, conf.ShutdownTimeout)
		r.Len(conf.Storage.Storages, 1)

		startStandalone(t, conf)
	})
}

func TestStandaloneMixedCredentialProviders(t *testing.T) {
	r := require.New(t)

	t.Log("start an encrypted Redis provider and an inline storage on the embedded services")
	conf, err := GetConfig(config.Reader(strings.NewReader(mixedProvidersYAML), "standalone mixed credentials"))
	r.NoError(err)
	api := startStandalone(t, conf)

	t.Log("the named provider stays read-only and the inline storage has no Redis overlay")
	err = addStandaloneUser(t, api, standaloneSource)
	r.Equal(codes.PermissionDenied, status.Code(err))

	err = addStandaloneUser(t, api, standaloneFollower)
	r.Equal(codes.InvalidArgument, status.Code(err))
}

func TestStandaloneWorkerOnly(t *testing.T) {
	r := require.New(t)

	t.Log("start a Worker with a read-only directory and no Proxy storage settings")
	t.Setenv("CFG_CREDENTIALPROVIDERS_MANAGED_DIRECTORY", t.TempDir())
	conf, err := GetConfig(config.Reader(strings.NewReader(workerOnlyYAML), "standalone Worker"))
	r.NoError(err)
	r.True(conf.Storage.DisableProxy)
	api := startStandalone(t, conf)

	err = addStandaloneUser(t, api, standaloneSource)
	r.Equal(codes.PermissionDenied, status.Code(err))
}

func TestStandaloneSwiftCredentials(t *testing.T) {
	r := require.New(t)

	t.Log("prefill the Worker's Swift account by Keystone project ID")
	pair := swiftCredentialFile{
		Username:   "swift-user",
		Password:   "synthetic",
		DomainName: "region",
		TenantName: archiveStorage,
	}
	record, err := json.Marshal(pair)
	r.NoError(err)

	directory := t.TempDir()
	storage := filepath.Join(directory, string(dom.Swift), archiveStorage)
	r.NoError(os.MkdirAll(storage, credentialDirectoryMode))
	r.NoError(os.WriteFile(filepath.Join(storage, swiftProjectID), record, credentialFileMode))
	t.Setenv("CFG_CREDENTIALPROVIDERS_MANAGED_DIRECTORY", directory)

	t.Log("start a Swift-only Proxy with no S3 authentication settings")
	conf, err := GetConfig(config.Reader(strings.NewReader(swiftStorageYAML), "standalone Swift"))
	r.NoError(err)
	r.Nil(conf.Proxy.Auth)
	api := startStandalone(t, conf)

	ctx, cancel := context.WithTimeout(t.Context(), standaloneRequestTimeout)
	defer cancel()

	storages, err := api.GetStorages(ctx, &emptypb.Empty{})
	r.NoError(err)
	r.Equal(1, len(storages.Storages))

	users := storages.Storages[0].Credentials
	r.Equal(1, len(users))
	r.Equal(swiftProjectID, users[0].Alias)
	r.Equal(pair.Username, users[0].AccessKey)
	r.True(users[0].SecretKey == "", "the management API exposed a Swift password")

	t.Log("wait for the Proxy to subscribe and verify it exports no Worker credentials")
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		response, err := api.GetProxyCredentials(ctx, &emptypb.Empty{})
		check.NoError(err)
		check.Equal(conf.Proxy.Address, response.Address)
		check.Zero(len(response.Credentials))
	}, standaloneRequestTimeout, proxyPollInterval)
}

func addStandaloneUser(t *testing.T, client pb.ChorusClient, storage string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), standaloneRequestTimeout)
	defer cancel()

	_, err := client.SetUserCredentials(ctx, &pb.SetUserCredentialsRequest{
		Storage: storage,
		User:    "additional",
		S3Cred: &pb.S3Credential{
			AccessKey: "added-key",
			SecretKey: "added-secret",
		},
	})
	return err
}

func startStandalone(t *testing.T, conf *Config) pb.ChorusClient {
	t.Helper()
	r := require.New(t)

	expectedStorages := len(conf.Storage.Storages)
	conf.ShutdownTimeout = testShutdownTimeout
	r.Empty(conf.Redis.Addresses, "standalone tests require an isolated embedded Redis")

	var ports app.ServicePorts
	conf.Api.GrpcPort, _ = ports.Reserve(t, 0)
	conf.Api.HttpPort, _ = ports.Reserve(t, 0)
	conf.UIPort, _ = ports.Reserve(t, 0)
	if conf.Proxy.Enabled {
		conf.Proxy.Port, _ = ports.Reserve(t, 0)
		conf.Proxy.Address = httpLocalhost(conf.Proxy.Port)
	}

	hasFakeS3 := false
	for _, storage := range conf.Storage.Storages {
		if storage.S3 != nil {
			port, _ := ports.Reserve(t, 0)
			storage.S3.Address = net.JoinHostPort("", strconv.Itoa(port))
			hasFakeS3 = true
		}
	}

	// Start the real embedded Redis while all service ports are held. It
	// must stay alive through shutdown and use the same demo settings as Start.
	redisSvc, err := conf.startEmbeddedRedis(hasFakeS3)
	r.NoError(err)
	t.Cleanup(redisSvc.Close)

	conn, err := grpc.NewClient(localhost(conf.Api.GrpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	r.NoError(err)
	t.Cleanup(func() { r.NoError(conn.Close()) })

	ctx, cancel := context.WithCancel(t.Context())
	info := dom.AppInfo{Commit: rand.Text()}
	stopped := make(chan error, 1)

	ports.Release(t)
	go func() {
		defer cancel()
		stopped <- Start(ctx, info, conf)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stopped:
			if util.IsServerError(err) {
				t.Errorf("standalone failed: %v", err)
			}
		case <-time.After(serviceStopTimeout):
			t.Error("standalone did not shut down")
		}
	})

	t.Log("verify the identity of this test's server before allowing management writes")
	apiClient := pb.NewChorusClient(conn)
	ready, stop := context.WithTimeout(ctx, serviceStartTimeout)
	defer stop()

	version, err := apiClient.GetAppVersion(ready, &emptypb.Empty{}, grpc.WaitForReady(true))
	r.NoError(err)
	r.Equal(info.Commit, version.Commit, "the management port belongs to another instance")

	t.Log("wait for the management API to return all configured storages")
	r.Eventually(func() bool {
		res, err := apiClient.GetStorages(ready, &emptypb.Empty{})
		return err == nil && len(res.Storages) == expectedStorages
	}, serviceStartTimeout, startupPollInterval, "standalone did not expose all configured storages")
	return apiClient
}
