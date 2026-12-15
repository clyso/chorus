/*
 * Copyright © 2024 Clyso GmbH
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

package proxy

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/proxy/auth"
)

const (
	proxyMainStorage     = "main"
	proxySourceStorage   = "source"
	proxySwiftStorage    = "swift"
	proxyArchiveProvider = "archiveVault"
	workerOnlyProvider   = "workerOnly"
	readerAlias          = "reader"
	helmLegacyPassword   = "encryption-key!!"
)

const (
	inlineProxyYAML = `storage:
  main: source
  storages:
    source:
      type: S3
      provider: Other
      address: source.example.test
      credentials:
        legacy:
          accessKeyID: old-id
          secretAccessKey: synthetic
auth:
  custom:
    reader:
      accessKeyID: ingress-id
      secretAccessKey: synthetic
`

	vaultOverrideYAML = `credentialProviders:
  archiveVault:
    type: vault
    address: https://vault.example.test:8200
    tokenFile: ""
    requestTimeout: 4s
    pollInterval: 2s
    maxStale: 9s
    mount: chorus-kv
    pathPrefix: credentials
storage:
  storages:
    source:
      credentialProvider: archiveVault
      credentials: {}
`

	clearInlineYAML = `storage:
  storages:
    source:
      credentials: null
`

	// Include the empty keys so the configuration loader can apply environment overrides.
	incompleteRedisYAML = `credentialProviders:
  workerOnly:
    type: redis
    masterPassword: ""
`

	incompleteVaultYAML = `credentialProviders:
  workerOnly:
    type: vault
    address: https://vault.example.test
    mount: chorus-kv
    pathPrefix: credentials
    tokenFile: ""
`

	swiftStorageYAML = `storage:
  main: swift
  storages:
    source:
      type: S3
      provider: Other
      address: source.example.test
      credentials:
        reader:
          accessKeyID: reader-id
          secretAccessKey: synthetic
    swift:
      type: SWIFT
      storageURL: http://swift.example.test
      credentialProvider: workerOnly
auth:
  useStorage: source
`

	bindS3YAML = `storage:
  storages:
    source:
      credentialProvider: workerOnly
      credentials: null
`

	helmStoragesYAML = `storage:
  main: s3
  dynamicCredentials:
    enabled: true
    disableEncryption: false
    pollInterval: 3s
  storages:
    s3:
      type: S3
      provider: Ceph
      address: s3.example.com
auth:
  useStorage: s3`

	helmCredentialsYAML = `storage:
  storages:
    s3:
      credentials:
        user1:
          accessKeyID: key
          secretAccessKey: secret
`
)

const (
	proxyVaultRequestTimeout = 4 * time.Second
	proxyVaultPollInterval   = 2 * time.Second
	proxyVaultMaxStale       = 9 * time.Second
)

func TestVaultProxyConfig(t *testing.T) {
	r := require.New(t)

	t.Log("Bind Vault through an override and check that an empty map leaves the inline credentials in conflict")
	tokenFile := filepath.Join(t.TempDir(), "vault-token")
	t.Setenv("CFG_CREDENTIALPROVIDERS_ARCHIVEVAULT_TOKENFILE", tokenFile)

	conf, err := GetConfig(
		config.Reader(strings.NewReader(inlineProxyYAML), "base storage"),
		config.Reader(strings.NewReader(vaultOverrideYAML), "Vault provider"),
	)
	r.NoError(err)
	r.ErrorContains(conf.Validate(), "inline credentials conflict")

	t.Log("Use null to clear the inherited credentials, then convert the validated Proxy settings")
	conf, err = GetConfig(
		config.Reader(strings.NewReader(inlineProxyYAML), "base storage"),
		config.Reader(strings.NewReader(vaultOverrideYAML), "Vault provider"),
		config.Reader(strings.NewReader(clearInlineYAML), "clear inline credentials"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	converted, err := ProxyToCredsConf(conf.Storage)
	r.NoError(err)
	r.Equal(proxyArchiveProvider, converted.Storages[proxySourceStorage].CredentialProvider)
	r.Zero(len(converted.Storages[proxySourceStorage].S3.Credentials), "inherited credentials must be cleared")

	profile := conf.CredentialProviders[proxyArchiveProvider]
	r.Equal(objstore.CredentialProviderVault, profile.Type)
	r.Equal(&objstore.VaultCredentialConfig{
		Address:        "https://vault.example.test:8200",
		TokenFile:      tokenFile,
		RequestTimeout: proxyVaultRequestTimeout,
		Mount:          "chorus-kv",
		PathPrefix:     "credentials",
		CredentialCacheConfig: objstore.CredentialCacheConfig{
			PollInterval: proxyVaultPollInterval,
			MaxStale:     proxyVaultMaxStale,
		},
	}, profile.Vault)

	t.Log("Check that the default read-only mode rejects writes before contacting Vault")
	creds, err := objstore.NewCredsSvcWithProviders(t.Context(), &converted, conf.CredentialProviders, nil)
	r.NoError(err)

	err = creds.SetS3Credentials(t.Context(), proxySourceStorage, readerAlias, s3.CredentialsV4{
		AccessKeyID:     "reader-id",
		SecretAccessKey: "synthetic",
	})
	r.ErrorIs(err, dom.ErrCredentialsReadOnly)
}

type swiftCredentialProviderCase struct {
	name         string
	providerYAML string
	wantType     objstore.CredentialProviderType
	s3Error      string
	envKey       string
	envValue     string
}

func TestProxySwiftCredentialProviders(t *testing.T) {
	for _, tt := range []swiftCredentialProviderCase{
		{
			name:         "redisWithoutMasterPassword",
			providerYAML: incompleteRedisYAML,
			wantType:     objstore.CredentialProviderRedis,
			s3Error:      "masterPassword is required",
			envKey:       "CFG_CREDENTIALPROVIDERS_WORKERONLY_MASTERPASSWORD",
			envValue:     "named-redis-master-password",
		},
		{
			name:         "vaultWithoutToken",
			providerYAML: incompleteVaultYAML,
			wantType:     objstore.CredentialProviderVault,
			s3Error:      "Vault tokenFile is required",
			envKey:       "CFG_CREDENTIALPROVIDERS_WORKERONLY_TOKENFILE",
			envValue:     "/run/chorus/vault-token",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Bind the incomplete provider only to Swift and validate S3 authentication independently")
			conf, err := GetConfig(
				config.Reader(strings.NewReader(swiftStorageYAML), "storage configuration"),
				config.Reader(strings.NewReader(tt.providerYAML), t.Name()),
			)
			r.NoError(err)
			r.NoError(conf.Validate())

			err = ValidateAuth(conf.Storage, &auth.Config{
				Custom: map[string]s3.CredentialsV4{
					readerAlias: {
						AccessKeyID:     "ingress-id",
						SecretAccessKey: "synthetic",
					},
				},
			})
			r.ErrorContains(err, `auth custom credentials unknown user "reader"`)

			t.Log("Confirm Proxy omits Swift from credential lookup and still finds the inline S3 user")
			converted, err := ProxyToCredsConf(conf.Storage)
			r.NoError(err)
			_, hasSwift := converted.Storages[proxySwiftStorage]
			r.False(hasSwift, "the Proxy credential service only handles S3")

			service, err := objstore.NewCredsSvcWithProviders(t.Context(), &converted, conf.CredentialProviders, nil)
			r.NoError(err)

			user, _, err := service.FindS3Credentials(proxySourceStorage, "reader-id")
			r.NoError(err)
			r.Equal(readerAlias, user)

			t.Log("Check that the Swift endpoint is still required for forwarding")
			conf.Storage.Storages[proxySwiftStorage].Swift.StorageURL = ""
			r.ErrorContains(conf.Validate(), "empty StorageURL")

			t.Log("Bind the same provider to S3 and require its missing setting")
			conf, err = GetConfig(
				config.Reader(strings.NewReader(swiftStorageYAML), "storage configuration"),
				config.Reader(strings.NewReader(tt.providerYAML), t.Name()),
				config.Reader(strings.NewReader(bindS3YAML), "bind S3 to the named provider"),
			)
			r.NoError(err)

			err = conf.Validate()
			r.ErrorContains(err, tt.s3Error)
			r.ErrorContains(err, workerOnlyProvider)
			r.ErrorContains(err, proxySourceStorage)

			t.Log("Supply the required setting through the environment and revalidate")
			t.Setenv(tt.envKey, tt.envValue)

			conf, err = GetConfig(
				config.Reader(strings.NewReader(swiftStorageYAML), "storage configuration"),
				config.Reader(strings.NewReader(tt.providerYAML), t.Name()),
				config.Reader(strings.NewReader(bindS3YAML), "bind S3 to the named provider"),
			)
			r.NoError(err)
			r.NoError(conf.Validate())

			converted, err = ProxyToCredsConf(conf.Storage)
			r.NoError(err)
			r.Equal(workerOnlyProvider, converted.Storages[proxySourceStorage].CredentialProvider)

			profile := conf.CredentialProviders[workerOnlyProvider]
			r.Equal(tt.wantType, profile.Type)
			switch tt.wantType {
			case objstore.CredentialProviderRedis:
				r.NotNil(profile.Redis)
				r.True(profile.Redis.MasterPassword == tt.envValue, "the named Redis password override was lost")
			case objstore.CredentialProviderVault:
				r.NotNil(profile.Vault)
				r.Equal(tt.envValue, profile.Vault.TokenFile)
			}
		})
	}
}

type customCredentialAliasCase struct {
	name        string
	alias       string
	provider    string
	legacyRedis bool
	noProviders bool
	inlineUser  bool
	wantErr     bool
}

// Named providers may discover a custom Proxy user's storage credentials after startup.
func TestValidateAuthCustomCredentials(t *testing.T) {
	for _, tt := range []customCredentialAliasCase{
		{
			name:       "legacyKnownUser",
			alias:      readerAlias,
			inlineUser: true,
		},
		{
			name:        "legacyUnknownUser",
			alias:       readerAlias,
			noProviders: true,
			wantErr:     true,
		},
		{
			name:        "legacyRedisUnknownUser",
			alias:       readerAlias,
			legacyRedis: true,
			wantErr:     true,
		},
		{
			name:    "unboundRequiresKnownUserWithNamedProviders",
			alias:   readerAlias,
			wantErr: true,
		},
		{
			name:     "explicitRedisDefersAliasLookup",
			alias:    readerAlias,
			provider: "managedRedis",
		},
		{
			name:     "explicitVaultDefersAliasLookup",
			alias:    readerAlias,
			provider: proxyArchiveProvider,
		},
		{
			name:     "explicitVaultRejectsEmptyAlias",
			alias:    "",
			provider: proxyArchiveProvider,
			wantErr:  true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Prepare the main storage and a custom Proxy identity")
			storage := &s3.Storage{
				StorageAddress: s3.StorageAddress{
					Address:  "main.example.test",
					Provider: s3.ProviderOther,
				},
			}
			if tt.inlineUser {
				storage.Credentials = map[string]s3.CredentialsV4{
					tt.alias: {
						AccessKeyID:     "backend-id",
						SecretAccessKey: "synthetic",
					},
				}
			}

			storages := Storages{
				Main: proxyMainStorage,
				Storages: map[string]Storage{
					proxyMainStorage: {
						S3: storage,
						CommonConfig: objstore.CommonConfig{
							Type:               dom.S3,
							CredentialProvider: tt.provider,
						},
					},
				},
				DynamicCredentials: objstore.DynamicCredentialsConfig{
					Enabled:           tt.legacyRedis,
					DisableEncryption: true,
					PollInterval:      time.Second,
				},
			}

			conf, err := GetConfig()
			r.NoError(err)
			conf.Storage = storages
			if !tt.noProviders {
				conf.CredentialProviders = objstore.CredentialProviders{
					"managedRedis": {
						Type:  objstore.CredentialProviderRedis,
						Redis: &objstore.RedisCredentialConfig{DisableEncryption: true},
					},
					proxyArchiveProvider: {
						Type: objstore.CredentialProviderVault,
						Vault: &objstore.VaultCredentialConfig{
							Address:   "https://vault.example.test",
							Mount:     "chorus-kv",
							TokenFile: "/run/chorus/vault-token",
						},
					},
				}
			}

			t.Log("Check whether the alias must exist at startup or can be discovered by a named provider")
			conf.Auth = &auth.Config{
				Custom: map[string]s3.CredentialsV4{
					tt.alias: {
						AccessKeyID:     "ingress-id",
						SecretAccessKey: "synthetic",
					},
				},
			}

			err = conf.Validate()
			if tt.wantErr {
				r.ErrorContains(err, "auth custom credentials unknown user")
				return
			}

			r.NoError(err)
		})
	}
}

func TestGetConfigDefaults(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig()
	r.NoError(err)
	r.False(conf.Storage.DisableProxy)
}

func TestConfig_Validate_DisableProxy(t *testing.T) {
	r := require.New(t)
	t.Setenv("CFG_STORAGE_DISABLEPROXY", "true")

	conf, err := GetConfig(config.Reader(strings.NewReader(inlineProxyYAML), "inline storage"))
	r.NoError(err)
	r.True(conf.Storage.DisableProxy)

	err = conf.Validate()
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.ErrorContains(err, "storage.disableProxy")
}

// TestHelmEnvOverrides tests env vars from deploy/chorus/templates/proxy/deployment-proxy.yaml
func TestHelmEnvOverrides(t *testing.T) {
	t.Run("CFG_REDIS_PASSWORD", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_REDIS_PASSWORD", "secret-from-helm")
		conf, err := GetConfig(config.Reader(strings.NewReader(helmStoragesYAML), "test"))
		r.NoError(err)
		r.Equal("secret-from-helm", conf.Redis.Password)
	})

	t.Run("CFG_REDIS_SENTINEL_MASTERNAME", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_REDIS_SENTINEL_MASTERNAME", "mymaster")
		conf, err := GetConfig(config.Reader(strings.NewReader(helmStoragesYAML), "test"))
		r.NoError(err)
		r.Equal("mymaster", conf.Redis.Sentinel.MasterName)
	})

	t.Run("CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD", func(t *testing.T) {
		r := require.New(t)

		t.Log("Merge the Helm credential secret with legacy dynamic credentials and an environment override")
		t.Setenv("CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD", helmLegacyPassword)

		conf, err := GetConfig(
			config.Reader(strings.NewReader(helmStoragesYAML), "Helm storage config"),
			config.Reader(strings.NewReader(helmCredentialsYAML), "Helm credentials secret"),
		)
		r.NoError(err)
		r.NoError(conf.Validate())

		t.Log("Check that the legacy Redis password and inline user both survive the merge")
		r.True(conf.Storage.DynamicCredentials.Enabled)
		r.True(conf.Storage.DynamicCredentials.MasterPassword == helmLegacyPassword, "legacy Redis password override missing")

		want := s3.CredentialsV4{
			AccessKeyID:     "key",
			SecretAccessKey: "secret",
		}
		r.True(conf.Storage.Storages["s3"].S3.Credentials["user1"] == want, "unexpected inline user credentials")
	})
}
