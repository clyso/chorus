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

package credentials_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/api"
	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/proxy/auth"
	"github.com/clyso/chorus/service/worker"
)

const (
	privateFileMode    = 0o600
	mainStorage        = "main"
	followerStorage    = "follower"
	archiveProvider    = "archiveVault"
	redisProvider      = "managedRedis"
	providerPassword   = "named-encryption-key"
	redisPasswordEnv   = "CFG_CREDENTIALPROVIDERS_MANAGEDREDIS_MASTERPASSWORD"
	caVariable         = "CFG_CREDENTIALPROVIDERS_ARCHIVEVAULT_CAFILE"
	workerCAFile       = "/run/chorus/worker-ca.pem"
	proxyCAFile        = "/run/chorus/proxy-ca.pem"
	composeUser        = "user1"
	composeMainKey     = "fakeKey"
	composeFollowerKey = "fakeKey2"
	composeInline      = "../../docker-compose/s3-credentials.yaml"
	composeWorker      = "../../docker-compose/worker-conf.yaml"
	composeProxy       = "../../docker-compose/proxy-conf.yaml"
)

// These layers exercise explicit YAML nulls. Marshaling a zero value with
// omitempty would omit the key and preserve the previous setting.
const (
	clearCredentialsYAML = `credentialProviders:
  archiveVault:
    caFile: /etc/chorus/vault-ca.pem
storage:
  storages:
    main:
      credentials: null
    follower:
      credentials: null
`
	declareCAYAML = `credentialProviders:
  archiveVault:
    caFile: null
`
	clearProviderYAML = `storage:
  storages:
    main:
      credentialProvider: null
    follower:
      credentials: null
`
)

// Only override the settings the scenario owns. The service loaders supply their defaults.
type serviceOverrides struct {
	CredentialProviders objstore.CredentialProviders `yaml:"credentialProviders"`
	Auth                *auth.Config                 `yaml:"auth,omitempty"`
	Log                 log.Config                   `yaml:"log,omitempty"`
	API                 *api.Config                  `yaml:"api,omitempty"`
	Storage             objstore.Config              `yaml:"storage"`
}

func (settings serviceOverrides) yamlSource(t *testing.T) config.Opt {
	t.Helper()
	r := require.New(t)

	raw, err := yaml.Marshal(settings)
	r.NoError(err)

	return config.Reader(bytes.NewReader(raw), t.Name())
}

func providerConfig() serviceOverrides {
	return serviceOverrides{
		CredentialProviders: objstore.CredentialProviders{
			archiveProvider: {
				Type: objstore.CredentialProviderVault,
				Mode: objstore.CredentialReadOnly,
				Vault: &objstore.VaultCredentialConfig{
					Address:    "https://vault.example.test:8200",
					Mount:      "chorus-kv",
					PathPrefix: "credentials",
					TokenFile:  "/run/chorus/vault/token",
				},
			},
			redisProvider: {
				Type: objstore.CredentialProviderRedis,
				Mode: objstore.CredentialReadWrite,
				// Declare the field for CFG_ and make it obvious if the override is lost.
				Redis: &objstore.RedisCredentialConfig{MasterPassword: "unset"},
			},
		},
		Storage: objstore.Config{
			Main: mainStorage,
			Storages: map[string]objstore.Storage{
				mainStorage: providerStorage(archiveProvider, s3.StorageAddress{
					Address:  "main.example.test",
					Provider: s3.ProviderOther,
					IsSecure: true,
				}),
				followerStorage: providerStorage(redisProvider, s3.StorageAddress{
					Address:  "follower.example.test",
					Provider: s3.ProviderOther,
					IsSecure: true,
				}),
			},
		},
	}
}

func providerStorage(profile string, address s3.StorageAddress) objstore.Storage {
	return objstore.Storage{
		CommonConfig: objstore.CommonConfig{
			Type:               dom.S3,
			CredentialProvider: profile,
		},
		S3: &s3.Storage{StorageAddress: address},
	}
}

func TestComposeCredentials(t *testing.T) {
	t.Run("Worker", func(t *testing.T) {
		r := require.New(t)
		t.Log("load the Worker with the Compose inline credentials")
		base := config.Path(composeWorker)
		inline, err := worker.GetConfig(base, config.Path(composeInline))
		r.NoError(err)
		r.NoError(inline.Validate())
		requireInlineCredentials(t, inline.Redis, inline.Storage)

		t.Log("switch the same Worker to a named provider per storage")
		t.Setenv(redisPasswordEnv, providerPassword)
		named, err := worker.GetConfig(base, providerConfig().yamlSource(t))
		r.NoError(err)
		r.NoError(named.Validate())
		requireNamedCredentials(t, named.Storage, named.CredentialProviders)
	})

	t.Run("Proxy", func(t *testing.T) {
		r := require.New(t)
		t.Log("load the Proxy and its effective S3 credentials")
		base := config.Path(composeProxy)
		inline, err := proxy.GetConfig(base, config.Path(composeInline))
		r.NoError(err)
		r.NoError(inline.Validate())

		storage, err := proxy.ProxyToCredsConf(inline.Storage)
		r.NoError(err)
		requireInlineCredentials(t, inline.Redis, storage)

		t.Log("switch the Proxy to the same named providers and retain its authentication storage")
		t.Setenv(redisPasswordEnv, providerPassword)
		named, err := proxy.GetConfig(base, providerConfig().yamlSource(t))
		r.NoError(err)
		r.NoError(named.Validate())
		r.Equal(mainStorage, named.Auth.UseStorage)

		storage, err = proxy.ProxyToCredsConf(named.Storage)
		r.NoError(err)
		requireNamedCredentials(t, storage, named.CredentialProviders)
	})
}

func requireInlineCredentials(t *testing.T, redis *config.Redis, storage objstore.Config) {
	t.Helper()
	r := require.New(t)

	r.Equal([]string{"redis:6379"}, redis.GetAddresses())
	r.Equal(mainStorage, storage.Main)
	main := storage.Storages[mainStorage].S3
	r.NotNil(main)
	r.True(main.Credentials[composeUser].AccessKeyID == composeMainKey, "main must retain its inline access key")

	follower := storage.Storages[followerStorage].S3
	r.NotNil(follower)
	r.True(follower.Credentials[composeUser].AccessKeyID == composeFollowerKey, "follower must retain its inline access key")
}

func requireNamedCredentials(t *testing.T, storage objstore.Config, providers objstore.CredentialProviders) {
	t.Helper()
	r := require.New(t)

	r.Equal(mainStorage, storage.Main)
	r.False(storage.DynamicCredentials.Enabled)

	t.Log("Check the endpoint and read-only Vault provider for main")
	main := storage.Storages[mainStorage]
	r.Equal(archiveProvider, main.CredentialProvider)
	r.NotNil(main.S3)
	r.Equal("https://main.example.test", main.S3.Address)
	r.True(main.S3.IsSecure)

	vault := providers[archiveProvider]
	r.Equal(objstore.CredentialReadOnly, vault.Mode)
	r.NotNil(vault.Vault)
	r.Equal("https://vault.example.test:8200", vault.Vault.Address)
	r.Equal("chorus-kv", vault.Vault.Mount)
	r.Equal("credentials", vault.Vault.PathPrefix)
	r.Equal("/run/chorus/vault/token", vault.Vault.TokenFile)

	t.Log("Check the endpoint and writable Redis provider for follower")
	follower := storage.Storages[followerStorage]
	r.Equal(redisProvider, follower.CredentialProvider)
	r.NotNil(follower.S3)
	r.Equal("https://follower.example.test", follower.S3.Address)
	r.True(follower.S3.IsSecure)

	redis := providers[redisProvider]
	r.Equal(objstore.CredentialReadWrite, redis.Mode)
	r.NotNil(redis.Redis)
	r.False(redis.Redis.DisableEncryption)
	r.True(redis.Redis.MasterPassword == providerPassword, "the environment must supply the named Redis password")
}

// A later override must clear inherited credentials when it binds the storage to a provider.
func TestNamedCredentialProviders(t *testing.T) {
	r := require.New(t)

	t.Log("Merge named providers over inline credentials and check for a provider conflict")
	t.Setenv(redisPasswordEnv, providerPassword)
	base := config.Path(composeInline)

	conf, err := worker.GetConfig(base, providerConfig().yamlSource(t))
	r.NoError(err)
	r.ErrorContains(conf.Validate(), "inline credentials conflict")

	t.Log("Clear both inherited credential maps and override the Vault CA file")
	conf, err = worker.GetConfig(
		base,
		providerConfig().yamlSource(t),
		config.Reader(strings.NewReader(clearCredentialsYAML), "clear inherited credentials"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	r.Zero(len(conf.Storage.Storages[mainStorage].S3.Credentials), "clear inline credentials on main")
	r.Zero(len(conf.Storage.Storages[followerStorage].S3.Credentials), "clear inline credentials on follower")

	t.Log("Verify the Vault override and the separation between named and legacy Redis passwords")
	r.Equal(archiveProvider, conf.Storage.Storages[mainStorage].CredentialProvider)
	vault := conf.CredentialProviders[archiveProvider]
	r.Equal(objstore.CredentialProviderVault, vault.Type)
	r.NotNil(vault.Vault)
	r.Equal("/etc/chorus/vault-ca.pem", vault.Vault.CAFile)
	r.Equal("credentials", vault.Vault.PathPrefix)

	r.Equal(redisProvider, conf.Storage.Storages[followerStorage].CredentialProvider)
	redis := conf.CredentialProviders[redisProvider]
	r.Equal(objstore.CredentialProviderRedis, redis.Type)
	r.Equal(objstore.CredentialReadWrite, redis.Mode)
	r.NotNil(redis.Redis)
	r.True(redis.Redis.MasterPassword == providerPassword, "the environment must supply the named Redis password")
	r.True(conf.Storage.DynamicCredentials.MasterPassword == "", "the legacy Redis password must stay empty")

	t.Log("Override the inherited CA path while keeping the other Vault settings")
	t.Setenv(caVariable, workerCAFile)

	conf, err = worker.GetConfig(
		base,
		providerConfig().yamlSource(t),
		config.Reader(strings.NewReader(clearCredentialsYAML), "clear inherited credentials"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	profile := conf.CredentialProviders[archiveProvider]
	r.NotNil(profile.Vault)
	r.Equal(workerCAFile, profile.Vault.CAFile)
	r.Equal("credentials", profile.Vault.PathPrefix)
}

func TestClearCredentialProviderBinding(t *testing.T) {
	r := require.New(t)
	t.Setenv(redisPasswordEnv, providerPassword)

	t.Log("remove a named binding while keeping the profile and the inherited inline credentials")
	conf, err := worker.GetConfig(
		config.Path(composeInline),
		providerConfig().yamlSource(t),
		config.Reader(strings.NewReader(clearProviderYAML), "clear the main storage binding"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	main := conf.Storage.Storages[mainStorage]
	r.Empty(main.CredentialProvider)
	r.Equal(objstore.CredentialProviderVault, conf.CredentialProviders[archiveProvider].Type)
	r.True(main.S3.Credentials[composeUser].AccessKeyID == composeMainKey, "clearing the binding must restore inline selection")
	r.Equal(redisProvider, conf.Storage.Storages[followerStorage].CredentialProvider)
}

func TestVaultCAFileOverride(t *testing.T) {
	r := require.New(t)
	t.Setenv(redisPasswordEnv, providerPassword)
	t.Setenv(caVariable, proxyCAFile)

	t.Log("Reject the environment override while the provider omits caFile")
	base := config.Path(composeProxy)
	_, err := proxy.GetConfig(base, providerConfig().yamlSource(t))
	r.ErrorContains(err, caVariable)

	t.Log("Declare the key with null and check the CA path used by the Proxy credential service")
	conf, err := proxy.GetConfig(
		base,
		providerConfig().yamlSource(t),
		config.Reader(strings.NewReader(declareCAYAML), "declare the Vault CA path"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	storage, err := proxy.ProxyToCredsConf(conf.Storage)
	r.NoError(err)

	r.Equal(archiveProvider, storage.Storages[mainStorage].CredentialProvider)
	profile := conf.CredentialProviders[archiveProvider]
	r.NotNil(profile.Vault)
	r.Equal(proxyCAFile, profile.Vault.CAFile)
	r.Equal("credentials", profile.Vault.PathPrefix)
}
