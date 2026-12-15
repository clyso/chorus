package objstore

import (
	"path"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

const (
	expectedRequestsPerMinute = 120
	redisPollInterval         = 5 * time.Second
	sourceCredentialPath      = "credentials/S3/source"
	secondVaultProvider       = "otherVault"
	// A colon separates the storage name and alias in the Redis hash.
	nestedRedisStorage  = "source:archive"
	legacyPollInterval  = time.Hour
	secondRedisProvider = "otherRedis"
	secondRedisPassword = "another-synthetic-password"
)

const (
	filesystemStorageYAML = `credentialProviders:
  mounted:
    type: filesystem
    directory: /run/chorus/credentials
storage:
  main: source
  storages:
    source:
      type: S3
      provider: Other
      address: source.example.test
      credentialProvider: mounted
`

	unsupportedFilesystemYAML = `credentialProviders:
  mounted:
    type: filesystem
    tokenFile: /run/chorus/token
`

	vaultStorageYAML = `credentialProviders:
  archiveVault:
    type: vault
    address: https://vault.example.test:8200/
    tokenFile: /run/chorus/vault-token
    caFile: /etc/chorus/ca.pem
    mount: chorus-kv
    pathPrefix: credentials
  writer:
    type: vault
    mode: readWrite
    address: https://vault.example.test:8200/
    tokenFile: /run/chorus/vault-writer-token
    mount: chorus-kv
    pathPrefix: credentials
    pollInterval: 2s
    maxStale: 15s
    requestTimeout: 4s
storage:
  main: source
  storages:
    source:
      type: S3
      address: s3.example.test
      provider: Other
      credentialProvider: archiveVault
    destination:
      type: S3
      address: s3.example.test
      provider: Other
      credentialProvider: writer
      credentials: {}
    swift:
      type: SWIFT
      authURL: http://identity.example.test
      storageEndpointName: endpoint
      credentialProvider: archiveVault
`

	inlineStorageYAML = `storage:
  main: source
  storages:
    source:
      type: S3
      address: s3.example.test
      provider: Other
`

	redisStorageYAML = `credentialProviders:
  managedRedis:
    type: redis
    mode: readWrite
    masterPassword: synthetic-redis-password
    pollInterval: 5s
    maxStale: 1m
storage:
  main: source
  storages:
    source:
      type: S3
      address: s3.example.test
      provider: Other
      credentialProvider: managedRedis
      credentials: {}
      rateLimit:
        enabled: true
        rpm: 120
`
)

const (
	configTestSwift      = "swift"
	configTestWriter     = "writer"
	configTestVault      = "archiveVault"
	configTestRedis      = "managedRedis"
	configTestPassword   = "synthetic-redis-password"
	configTestVaultURL   = "https://vault.example.test"
	configTestVaultMount = "chorus-kv"
	configTestVaultToken = "/run/chorus/vault-token"
	configTestVaultPath  = "credentials"
)

// Keep expected durations independent of the defaults used during resolution.
const (
	wantDefaultPollInterval     = 3 * time.Second
	wantDefaultMaxStale         = 30 * time.Second
	wantDefaultVaultTimeout     = 5 * time.Second
	writerPollInterval          = 2 * time.Second
	writerMaxStale              = 15 * time.Second
	writerRequestTimeout        = 4 * time.Second
	configTestRedisPollInterval = time.Second
	configTestRedisMaxStale     = time.Minute
)

const testStoragesYAML = `main: s3storage
storages:
  s3storage:
    type: S3
    address: clyso.com
    provider: Ceph
    isSecure: false
    credentials:
      user1:
        accessKeyID: id1
        secretAccessKey: key1
      user2:
        accessKeyID: id2
        secretAccessKey: key2
  swiftstorage:
    type: SWIFT
    authURL: http://auth.url
    storageEndpointName: endpoint
    credentials:
      user1:
        username: username1
        password: password1
        domainName: domain1
        tenantName: tenant1
      user2:
        username: username2
        password: password2
        domainName: domain2
        tenantName: tenant2`

type providerTestConfig struct {
	Storage             Config              `yaml:"storage"`
	CredentialProviders CredentialProviders `yaml:"credentialProviders"`
}

type invalidProviderSetting struct {
	name    string
	change  func(*providerTestConfig)
	wantErr string
}

func (cfg *providerTestConfig) renameStorage(oldName, newName string) {
	cfg.Storage.Storages[newName] = cfg.Storage.Storages[oldName]
	delete(cfg.Storage.Storages, oldName)
	if cfg.Storage.Main == oldName {
		cfg.Storage.Main = newName
	}
}

func readProviderConfig(t *testing.T, input string) providerTestConfig {
	t.Helper()
	r := require.New(t)

	var cfg providerTestConfig
	r.NoError(yaml.Unmarshal([]byte(input), &cfg))
	return cfg
}

func TestFilesystemCredentialConfig(t *testing.T) {
	r := require.New(t)

	t.Log("resolve the selected directory with the shared read-only and cache defaults")
	conf := readProviderConfig(t, filesystemStorageYAML)
	r.NoError(conf.Storage.ValidateWithProviders(conf.CredentialProviders))

	resolved, err := conf.Storage.resolveCredentialProviders(conf.CredentialProviders)
	r.NoError(err)

	provider := resolved[providerStorage].config
	r.Equal(CredentialProviderFilesystem, provider.Type)
	r.Equal(CredentialReadOnly, provider.Mode)

	r.NotNil(provider.Filesystem)
	r.Equal("/run/chorus/credentials", provider.Filesystem.Directory)
	r.Equal(wantDefaultPollInterval, provider.Filesystem.PollInterval)
	r.Equal(wantDefaultMaxStale, provider.Filesystem.MaxStale)
	r.False(provider.Filesystem.UnixGroupReadable)

	t.Run("invalidProgrammaticType", func(t *testing.T) {
		r := require.New(t)

		t.Log("reject an unknown storage type before it can become a directory name")
		direct := readProviderConfig(t, filesystemStorageYAML)

		storage := direct.Storage.Storages[providerStorage]
		storage.Type = "other"
		direct.Storage.Storages[providerStorage] = storage

		_, err := NewCredsSvcWithProviders(t.Context(), &direct.Storage, direct.CredentialProviders, nil)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	})

	t.Run("writer", func(t *testing.T) {
		r := require.New(t)
		t.Log("enable updates and check that all explicit settings survive a service copy")
		writable := readProviderConfig(t, filesystemStorageYAML)

		writer := writable.CredentialProviders[directoryProvider]
		writer.Mode = CredentialReadWrite
		writer.Filesystem.UnixGroupReadable = true
		writer.Filesystem.CredentialCacheConfig = CredentialCacheConfig{
			PollInterval: writerPollInterval,
			MaxStale:     writerMaxStale,
		}
		writable.CredentialProviders[directoryProvider] = writer

		if !filesystemWritesSupported {
			r.ErrorContains(writable.Storage.ValidateWithProviders(writable.CredentialProviders), "require readOnly mode")
			return
		}
		r.NoError(writable.Storage.ValidateWithProviders(writable.CredentialProviders))

		raw, err := yaml.Marshal(writable)
		r.NoError(err)

		var copyConfig providerTestConfig
		r.NoError(yaml.Unmarshal(raw, &copyConfig))

		settings := copyConfig.CredentialProviders[directoryProvider]
		r.Equal(CredentialReadWrite, settings.Mode)
		r.NotNil(settings.Filesystem)
		r.True(settings.Filesystem.UnixGroupReadable)
		r.Equal(provider.Filesystem.Directory, settings.Filesystem.Directory)
		r.Equal(writerPollInterval, settings.Filesystem.PollInterval)
		r.Equal(writerMaxStale, settings.Filesystem.MaxStale)
	})

	t.Run("unexpectedSetting", func(t *testing.T) {
		r := require.New(t)

		t.Log("reject a Vault-only setting during filesystem configuration decoding")
		var invalid providerTestConfig
		err := yaml.Unmarshal([]byte(unsupportedFilesystemYAML), &invalid)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "unsupported field")
		r.ErrorContains(err, "tokenFile")
	})

	for _, tt := range []invalidProviderSetting{
		{
			name: "emptyDirectory",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[directoryProvider].Filesystem.Directory = " "
			},
			wantErr: "directory is required",
		},
		{
			name: "invalidCache",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[directoryProvider].Filesystem.MaxStale = time.Second
			},
			wantErr: "maxStale must exceed pollInterval",
		},
		{
			name: "nestedStorage",
			change: func(cfg *providerTestConfig) {
				cfg.renameStorage(providerStorage, "nested/source")
			},
			wantErr: "single valid filesystem path segment",
		},
		{
			name: "inlineCredentials",
			change: func(cfg *providerTestConfig) {
				cfg.Storage.Storages[providerStorage].S3.Credentials = map[string]s3.CredentialsV4{providerAlias: unitStaticPair}
			},
			wantErr: "inline credentials conflict",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			settings := readProviderConfig(t, filesystemStorageYAML)
			tt.change(&settings)

			err := settings.Storage.ValidateWithProviders(settings.CredentialProviders)
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.ErrorContains(err, tt.wantErr)
		})
	}
}

// Resolve defaults and conflicting settings from the same YAML a service reads at startup.
func TestVaultCredentialConfig(t *testing.T) {
	t.Run("roundTripAndDefaults", func(t *testing.T) {
		r := require.New(t)

		t.Log("Load S3 and Swift bindings that share a Vault reader and use a separate writer")
		conf := readProviderConfig(t, vaultStorageYAML)
		r.NoError(conf.Storage.ValidateWithProviders(conf.CredentialProviders))

		t.Log("Resolve storage paths and compare reader defaults with explicit writer settings")
		resolved, err := conf.Storage.resolveCredentialProviders(conf.CredentialProviders)
		r.NoError(err)

		source := resolved[providerStorage]
		r.Equal(configTestVault, source.name)
		r.Equal(sourceCredentialPath, source.path.String())
		r.Equal(CredentialProviderVault, source.config.Type)
		r.Equal(CredentialReadOnly, source.config.Mode)

		r.Equal(&VaultCredentialConfig{
			Address:        "https://vault.example.test:8200/",
			CAFile:         "/etc/chorus/ca.pem",
			TokenFile:      configTestVaultToken,
			Mount:          configTestVaultMount,
			PathPrefix:     configTestVaultPath,
			RequestTimeout: wantDefaultVaultTimeout,
			CredentialCacheConfig: CredentialCacheConfig{
				PollInterval: wantDefaultPollInterval,
				MaxStale:     wantDefaultMaxStale,
			},
		}, source.config.Vault)

		swift := resolved[configTestSwift]
		r.Equal(configTestVault, swift.name)
		r.Equal("credentials/SWIFT/swift", swift.path.String())
		r.Equal(source.config, swift.config)

		destination := resolved[providerDestination]
		r.Equal(configTestWriter, destination.name)
		r.Equal("credentials/S3/destination", destination.path.String())
		r.Equal(CredentialReadWrite, destination.config.Mode)

		r.Equal(CredentialCacheConfig{
			PollInterval: writerPollInterval,
			MaxStale:     writerMaxStale,
		}, destination.config.Vault.CredentialCacheConfig)
		r.Equal(writerRequestTimeout, destination.config.Vault.RequestTimeout)

		t.Log("Round-trip the original YAML and confirm resolution left omitted settings unset")
		r.Empty(conf.CredentialProviders[configTestVault].Mode)
		r.Zero(conf.CredentialProviders[configTestVault].Vault.RequestTimeout)

		raw, err := yaml.Marshal(conf)
		r.NoError(err)

		var roundTrip providerTestConfig
		r.NoError(yaml.Unmarshal(raw, &roundTrip))
		r.NoError(roundTrip.Storage.ValidateWithProviders(roundTrip.CredentialProviders))
		r.Equal(conf.CredentialProviders, roundTrip.CredentialProviders)
		for name, storage := range conf.Storage.Storages {
			r.Equal(storage.CredentialProvider, roundTrip.Storage.Storages[name].CredentialProvider)
		}
	})

	t.Run("optionalPathPrefix", func(t *testing.T) {
		r := require.New(t)

		t.Log("Remove the optional prefix and resolve paths relative to the Vault mount")
		conf := readProviderConfig(t, vaultStorageYAML)
		conf.CredentialProviders[configTestVault].Vault.PathPrefix = ""
		conf.CredentialProviders[configTestWriter].Vault.PathPrefix = ""
		r.NoError(conf.Storage.ValidateWithProviders(conf.CredentialProviders))

		resolved, err := conf.Storage.resolveCredentialProviders(conf.CredentialProviders)
		r.NoError(err)
		r.Equal("S3/source", resolved[providerStorage].path.String())
		r.Equal("SWIFT/swift", resolved[configTestSwift].path.String())

		t.Log("Check that marshaling preserves the omitted prefix")
		raw, err := yaml.Marshal(conf)
		r.NoError(err)
		r.NotContains(string(raw), "pathPrefix:")
	})

	t.Run("invalidProgrammaticType", func(t *testing.T) {
		r := require.New(t)

		conf := readProviderConfig(t, vaultStorageYAML)

		t.Log("Change a decoded storage type and check that resolution still rejects unsupported types")
		storage := conf.Storage.Storages[providerStorage]
		storage.Type = "other"
		conf.Storage.Storages[providerStorage] = storage

		_, err := conf.Storage.resolveCredentialProviders(conf.CredentialProviders)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	})

	t.Run("legacyYAML", func(t *testing.T) {
		r := require.New(t)

		t.Log("Load the legacy configuration and verify that marshaling introduces no provider fields")
		var conf Config
		r.NoError(yaml.Unmarshal([]byte(testStoragesYAML), &conf))
		r.NoError(conf.Validate())

		raw, err := yaml.Marshal(conf)
		r.NoError(err)
		r.False(strings.Contains(string(raw), "credentialProviders:"), "legacy YAML gained a provider list")
		r.False(strings.Contains(string(raw), "credentialProvider:"), "legacy YAML gained a provider binding")
	})

	for _, tt := range []invalidProviderSetting{
		{
			name: "invalidMount",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.Mount = "chorus/kv"
			},
			wantErr: "Vault mount",
		},
		{
			name: "missingMount",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.Mount = ""
			},
			wantErr: "Vault mount",
		},
		{
			name: "globSelector",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.PathPrefix = "credentials/*"
			},
			wantErr: "pathPrefix",
		},
		{
			name: "emptyPrefixSegment",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.PathPrefix = "credentials//backup"
			},
			wantErr: "pathPrefix",
		},
		{
			name: "parentPrefixSegment",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.PathPrefix = "credentials/.."
			},
			wantErr: "pathPrefix",
		},
		{
			name: "cleartextAddress",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.Address = "http://vault.example.test:8200/"
			},
			wantErr: "HTTPS origin",
		},
		{
			name: "missingToken",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.TokenFile = ""
			},
			wantErr: "Vault tokenFile",
		},
		{
			name: "negativePollInterval",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.PollInterval = -time.Second
			},
			wantErr: "pollInterval must be nonnegative",
		},
		{
			name: "negativeRequestTimeout",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.RequestTimeout = -time.Second
			},
			wantErr: "Vault requestTimeout",
		},
		{
			name: "negativeMaxStale",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.MaxStale = -time.Second
			},
			wantErr: "maxStale must be nonnegative",
		},
		{
			name: "maxStaleEqualsDefaultPollInterval",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestVault].Vault.MaxStale = wantDefaultPollInterval
			},
			wantErr: "maxStale must exceed pollInterval",
		},
		{
			name: "maxStaleShorterThanPollInterval",
			change: func(cfg *providerTestConfig) {
				cfg.CredentialProviders[configTestWriter].Vault.MaxStale = time.Second
			},
			wantErr: "maxStale must exceed pollInterval",
		},
		{
			name: "storageNameIsOneSegment",
			change: func(cfg *providerTestConfig) {
				cfg.renameStorage(providerDestination, "destination/archive")
			},
			wantErr: "single valid Vault path segment",
		},
		{
			name: "invalidStorageSegment",
			change: func(cfg *providerTestConfig) {
				cfg.renameStorage(providerDestination, "*")
			},
			wantErr: "storage name",
		},
		{
			name: "inlineCredentials",
			change: func(cfg *providerTestConfig) {
				cfg.Storage.Storages[providerDestination].S3.Credentials = map[string]s3.CredentialsV4{providerAlias: unitStaticPair}
			},
			wantErr: "inline credentials conflict",
		},
		{
			name: "swiftInlineCredentials",
			change: func(cfg *providerTestConfig) {
				cfg.Storage.Storages[configTestSwift].Swift.Credentials = map[string]swift.Credentials{providerAlias: dynamicSwiftCredentials}
			},
			wantErr: "inline credentials conflict",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("verify that changing one field invalidates an otherwise usable Vault configuration")
			conf := readProviderConfig(t, vaultStorageYAML)
			tt.change(&conf)

			err := conf.Storage.ValidateWithProviders(conf.CredentialProviders)
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.ErrorContains(err, tt.wantErr)
		})
	}
}

type credentialProviderBindingCase struct {
	name              string
	reference         string
	profile           CredentialProviderConfig
	legacy            DynamicCredentialsConfig
	inlineCredentials bool
	wantProvider      CredentialProviderConfig
	wantErr           string
}

func TestCredentialProviderConfig(t *testing.T) {
	encrypted := &RedisCredentialConfig{MasterPassword: configTestPassword}
	encryptedProfile := CredentialProviderConfig{
		Type:  CredentialProviderRedis,
		Redis: encrypted,
	}
	cacheDefaults := CredentialCacheConfig{
		PollInterval: wantDefaultPollInterval,
		MaxStale:     wantDefaultMaxStale,
	}

	tests := []credentialProviderBindingCase{
		{
			name:              "legacyConfig",
			inlineCredentials: true,
			profile:           encryptedProfile,
			wantProvider: CredentialProviderConfig{
				Type: credentialProviderInline,
				Mode: CredentialReadOnly,
			},
		},
		{
			name:              "legacyRedisOverlay",
			inlineCredentials: true,
			legacy: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: true,
				PollInterval:      configTestRedisPollInterval,
			},
			wantProvider: CredentialProviderConfig{
				Type: CredentialProviderRedis,
				Mode: CredentialReadWrite,
				Redis: &RedisCredentialConfig{
					DisableEncryption:     true,
					CredentialCacheConfig: CredentialCacheConfig{PollInterval: configTestRedisPollInterval},
				},
			},
		},
		{
			name: "legacyRedisWithoutPollInterval",
			legacy: DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: true,
			},
			wantErr: "poll interval",
		},
		{
			name:      "rejectNamedConfig",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type: "config",
				Mode: CredentialReadOnly,
			},
			legacy:  DynamicCredentialsConfig{Enabled: true},
			wantErr: "unsupported credential provider type",
		},
		{
			name:      "rejectWritableConfig",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type: "config",
				Mode: CredentialReadWrite,
			},
			wantErr: "unsupported credential provider type",
		},
		{
			name:      "rejectNamedInline",
			reference: configTestRedis,
			profile:   CredentialProviderConfig{Type: credentialProviderInline},
			wantErr:   "unsupported credential provider type",
		},
		{
			name:      "explicitRedisDefaultMode",
			reference: configTestRedis,
			legacy:    DynamicCredentialsConfig{Enabled: true},
			profile:   encryptedProfile,
			wantProvider: CredentialProviderConfig{
				Type: CredentialProviderRedis,
				Mode: CredentialReadOnly,
				Redis: &RedisCredentialConfig{
					MasterPassword:        configTestPassword,
					CredentialCacheConfig: cacheDefaults,
				},
			},
		},
		{
			name:      "explicitRedisReadWrite",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type:  CredentialProviderRedis,
				Mode:  CredentialReadWrite,
				Redis: encrypted,
			},
			wantProvider: CredentialProviderConfig{
				Type: CredentialProviderRedis,
				Mode: CredentialReadWrite,
				Redis: &RedisCredentialConfig{
					MasterPassword:        configTestPassword,
					CredentialCacheConfig: cacheDefaults,
				},
			},
		},
		{
			name:      "explicitRedisPlaintext",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type:  CredentialProviderRedis,
				Redis: &RedisCredentialConfig{DisableEncryption: true},
			},
			wantProvider: CredentialProviderConfig{
				Type: CredentialProviderRedis,
				Mode: CredentialReadOnly,
				Redis: &RedisCredentialConfig{
					DisableEncryption:     true,
					CredentialCacheConfig: cacheDefaults,
				},
			},
		},
		{
			name:      "explicitRedisWithoutPassword",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type:  CredentialProviderRedis,
				Redis: &RedisCredentialConfig{},
			},
			wantErr: "masterPassword is required",
		},
		{
			name:      "explicitRedisShortPassword",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type:  CredentialProviderRedis,
				Redis: &RedisCredentialConfig{MasterPassword: "short"},
			},
			wantErr: "masterPassword must be at least",
		},
		{
			name:              "explicitRedisWithInlineCredentials",
			reference:         configTestRedis,
			inlineCredentials: true,
			profile:           encryptedProfile,
			legacy:            DynamicCredentialsConfig{Enabled: true},
			wantErr:           "inline credentials conflict",
		},
		{
			name:      "redisMaxStaleEqualsPollInterval",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type: CredentialProviderRedis,
				Redis: &RedisCredentialConfig{
					DisableEncryption:     true,
					CredentialCacheConfig: CredentialCacheConfig{PollInterval: wantDefaultMaxStale},
				},
			},
			wantErr: "maxStale must exceed pollInterval",
		},
		{
			name:      "unknownProvider",
			reference: "absent",
			profile:   encryptedProfile,
			wantErr:   "unknown credential provider",
		},
		{
			name:      "exactCase",
			reference: strings.ToLower(configTestRedis),
			profile:   encryptedProfile,
			wantErr:   "unknown credential provider",
		},
		{
			name:      "exactSpacing",
			reference: configTestRedis + " ",
			profile:   encryptedProfile,
			wantErr:   "unknown credential provider",
		},
		{
			name:      "unknownAccessMode",
			reference: configTestRedis,
			profile: CredentialProviderConfig{
				Type:  CredentialProviderRedis,
				Mode:  "writeOnly",
				Redis: encrypted,
			},
			wantErr: "unsupported credential provider mode",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Configure the S3 storage with its provider reference, inline users and legacy Redis settings")
			storage := s3.Storage{StorageAddress: validS3.StorageAddress}
			if tt.inlineCredentials {
				storage.Credentials = validS3.Credentials
			}

			conf := Config{
				Main: providerStorage,
				Storages: map[string]Storage{
					providerStorage: {
						S3: &storage,
						CommonConfig: CommonConfig{
							Type:               dom.S3,
							CredentialProvider: tt.reference,
						},
					},
				},
				DynamicCredentials: tt.legacy,
			}

			providers := CredentialProviders{configTestRedis: tt.profile}

			t.Log("Validate the provider selected for this storage")
			err := conf.ValidateWithProviders(providers)
			if tt.wantErr != "" {
				r.ErrorIs(err, dom.ErrInvalidStorageConfig)
				r.ErrorContains(err, providerStorage)
				r.ErrorContains(err, tt.wantErr)
				return
			}

			r.NoError(err)

			t.Log("Verify the effective provider, access mode and cache settings")
			resolved, err := conf.resolveCredentialProviders(providers)
			r.NoError(err)

			want := resolvedCredentialProvider{
				name:   tt.reference,
				config: tt.wantProvider,
			}
			r.True(reflect.DeepEqual(want, resolved[providerStorage]), "resolved provider differs from the expected binding")
		})
	}
}

type storageYAMLCase struct {
	name         string
	settings     string
	wantProvider string
	wantErr      string
}

func TestStorageYAMLUpdates(t *testing.T) {
	r := require.New(t)

	t.Log("start with a populated storage map and change only the main storage")
	conf := Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			providerStorage:     {CommonConfig: CommonConfig{Type: dom.S3}},
			providerDestination: {CommonConfig: CommonConfig{Type: dom.S3}},
		},
	}

	r.NoError(yaml.Unmarshal([]byte("main: destination"), &conf))
	r.Equal(providerDestination, conf.Main)
	r.Equal(2, len(conf.Storages))

	t.Log("retain the Worker-only setting through partial storage updates")
	r.NoError(yaml.Unmarshal([]byte("disableProxy: true"), &conf))
	r.True(conf.DisableProxy)

	t.Log("a partial update must leave the other storage available")
	r.NoError(yaml.Unmarshal([]byte("storages: {source: {type: SWIFT}}"), &conf))
	r.True(conf.DisableProxy)
	r.Equal(dom.Swift, conf.Storages[providerStorage].Type)
	r.Equal(dom.S3, conf.Storages[providerDestination].Type)

	r.NoError(yaml.Unmarshal([]byte("disableProxy: false"), &conf))
	r.False(conf.DisableProxy)

	t.Log("a null value leaves an existing non-pointer map entry unchanged")
	r.NoError(yaml.Unmarshal([]byte("storages: {source: null}"), &conf))
	r.Equal(dom.Swift, conf.Storages[providerStorage].Type)
	r.Equal(dom.S3, conf.Storages[providerDestination].Type)

	t.Log("an invalid second entry must leave both the old main and every previous binding intact")
	err := yaml.Unmarshal([]byte("main: source\nstorages: {source: {type: S3}, destination: {type: invalid}}"), &conf)
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.Equal(providerDestination, conf.Main)
	r.Equal(dom.Swift, conf.Storages[providerStorage].Type)
	r.Equal(dom.S3, conf.Storages[providerDestination].Type)

	t.Log("an empty overlay preserves the map and an explicit null clears it")
	r.NoError(yaml.Unmarshal([]byte("storages: {}"), &conf))
	r.Equal(2, len(conf.Storages))
	r.NoError(yaml.Unmarshal([]byte("storages: null"), &conf))
	r.True(conf.Storages == nil, "explicit null must clear the previous bindings")
}

func TestCredentialProviderConfigYAML(t *testing.T) {
	for _, tt := range []storageYAMLCase{
		{
			name:     "nullReference",
			settings: "      credentialProvider: null\n      credentials: null\n",
		},
		{
			name:         "quotedBooleanReference",
			settings:     "      credentialProvider: 'true'\n",
			wantProvider: "true",
		},
		{
			name:         "quotedIntegerReference",
			settings:     "      credentialProvider: '123'\n",
			wantProvider: "123",
		},
		{
			name:     "emptyReference",
			settings: "      credentialProvider: ''\n",
			wantErr:  "nonempty provider name",
		},
		{
			name:     "booleanReference",
			settings: "      credentialProvider: true\n",
			wantErr:  "requires a provider name",
		},
		{
			name:     "integerReference",
			settings: "      credentialProvider: 123\n",
			wantErr:  "requires a provider name",
		},
		{
			name:     "multipleReferences",
			settings: "      credentialProvider: [one, two]\n",
			wantErr:  "requires a provider name",
		},
		{
			name:     "draftProviderMapping",
			settings: "      credentialProvider: {type: vault, mode: readOnly}\n",
			wantErr:  "replace the credentialProvider mapping",
		},
		{
			name:     "obsoleteVaultCredentials",
			settings: "      vaultCredentials: {mount: chorus-kv}\n",
			wantErr:  "replace vaultCredentials",
		},
		{
			name:     "obsoleteVault",
			settings: "  vault: {address: https://vault.example.test}\n",
			wantErr:  "storage.vault",
		},
		{
			name:     "obsoleteCache",
			settings: "  credentialCache: {pollInterval: 1s}\n",
			wantErr:  "storage.credentialCache",
		},
		{
			name:     "providerMustBeMapping",
			settings: "credentialProviders: {one: config}\n",
			wantErr:  "expected a credential provider mapping",
		},
		{
			name:     "nestedRegistry",
			settings: "  credentialProviders: {one: {type: redis}}\n",
			wantErr:  "credentialProviders belongs at the root",
		},
		{
			name:     "emptyProviderName",
			settings: "credentialProviders: {' ': {type: redis}}\n",
			wantErr:  "provider name must not be blank",
		},
		{
			name:     "caseFoldedProfileNames",
			settings: "credentialProviders: {Archive: {type: redis}, archive: {type: vault}}\n",
			wantErr:  "must be distinct ignoring case",
		},
		{
			name:     "unknownType",
			settings: "credentialProviders: {one: {type: kubernetes}}\n",
			wantErr:  "unsupported credential provider type",
		},
		{
			name:     "missingType",
			settings: "credentialProviders: {one: {mode: readOnly}}\n",
			wantErr:  "credential provider type is required",
		},
		{
			name:     "nullProvider",
			settings: "credentialProviders: {one: null}\n",
			wantErr:  "expected a credential provider mapping",
		},
		{
			name:     "invalidType",
			settings: "credentialProviders: {one: {type: [redis]}}\n",
			wantErr:  "invalid credential provider type",
		},
		{
			name:     "namedInline",
			settings: "credentialProviders: {one: {type: inline}}\n",
			wantErr:  "unsupported credential provider type",
		},
		{
			name:     "unknownField",
			settings: "credentialProviders: {one: {type: redis, masterPasword: synthetic}}\n",
			wantErr:  "unsupported field \"masterPasword\"",
		},
		{
			name:     "redisRejectsVaultField",
			settings: "credentialProviders: {one: {type: redis, tokenFile: null}}\n",
			wantErr:  "unsupported field \"tokenFile\"",
		},
		{
			name:     "vaultRejectsRedisField",
			settings: "credentialProviders: {one: {type: vault, disableEncryption: false}}\n",
			wantErr:  "unsupported field \"disableEncryption\"",
		},
		{
			name:     "configRejectsCacheField",
			settings: "credentialProviders: {one: {type: config, pollInterval: 1s}}\n",
			wantErr:  "unsupported credential provider type",
		},
		{
			name:     "configRejectsStoragePairs",
			settings: "credentialProviders: {one: {type: config, credentials: {}}}\n",
			wantErr:  "unsupported credential provider type",
		},
		{
			name:     "redisRejectsStoragePairs",
			settings: "credentialProviders: {one: {type: redis, credentials: {}}}\n",
			wantErr:  "unsupported field \"credentials\"",
		},
		{
			name:     "wrongFieldType",
			settings: "credentialProviders: {one: {type: redis, disableEncryption: synthetic}}\n",
			wantErr:  "invalid redis credential provider settings",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Decode the provider declaration and storage reference before resolving credentials")
			var conf providerTestConfig
			err := yaml.Unmarshal([]byte(inlineStorageYAML+tt.settings), &conf)

			if tt.wantErr == "" {
				r.NoError(err)
				r.Equal(tt.wantProvider, conf.Storage.Storages[providerStorage].CredentialProvider)
				r.Zero(len(conf.Storage.Storages[providerStorage].S3.Credentials))
				return
			}

			t.Log("Check the decoder identifies the invalid field without exposing its value")
			r.Error(err)
			r.False(strings.Contains(err.Error(), "synthetic"), "provider value leaked in the decoding error")
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.ErrorContains(err, tt.wantErr)
		})
	}
}

func Test_YAML_StorageType(t *testing.T) {
	for _, tt := range []storageYAMLCase{
		{
			name:     "missing",
			settings: "address: source.example.test",
			wantErr:  "storage type is required",
		},
		{
			name:     "unknown",
			settings: "type: blob",
			wantErr:  "unsupported storage type",
		},
		{
			name:     "inlineS3Credentials",
			settings: "type: S3, credentials: {backup: synthetic}",
			wantErr:  "invalid S3 storage settings",
		},
		{
			name:     "inlineSwiftCredentials",
			settings: "type: SWIFT, credentials: {backup: synthetic}",
			wantErr:  "invalid SWIFT storage settings",
		},
		{
			name:     "malformed",
			settings: "type: [S3, SWIFT]",
			wantErr:  "invalid type",
		},
		{
			name:     "invalidReference",
			settings: "type: S3, credentialProvider: true",
			wantErr:  "credentialProvider requires a provider name",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Decode the invalid storage settings and check that the error identifies the source storage")
			var conf Config
			err := yaml.Unmarshal([]byte("storages: {source: {"+tt.settings+"}}"), &conf)

			r.Error(err)
			r.False(strings.Contains(err.Error(), "synthetic"), "storage value leaked in the decoding error")
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.ErrorContains(err, "storage.storages.source")
			r.ErrorContains(err, tt.wantErr)
		})
	}
}

func Test_YAML_RedisCredentialProvider(t *testing.T) {
	r := require.New(t)

	t.Log("Load the writable Redis provider and the S3 rate limit from the same YAML document")
	var conf providerTestConfig
	r.NoError(yaml.Unmarshal([]byte(redisStorageYAML), &conf))
	r.NoError(conf.Storage.ValidateWithProviders(conf.CredentialProviders))

	r.Equal(CommonConfig{
		Type:               dom.S3,
		CredentialProvider: configTestRedis,
		RateLimit: ratelimit.RateLimit{
			Enabled: true,
			RPM:     expectedRequestsPerMinute,
		},
	}, conf.Storage.Storages[providerStorage].CommonConfig)

	want := CredentialProviderConfig{
		Type: CredentialProviderRedis,
		Mode: CredentialReadWrite,
		Redis: &RedisCredentialConfig{
			MasterPassword: configTestPassword,
			CredentialCacheConfig: CredentialCacheConfig{
				PollInterval: redisPollInterval,
				MaxStale:     configTestRedisMaxStale,
			},
		},
	}
	r.True(reflect.DeepEqual(want, conf.CredentialProviders[configTestRedis]), "Redis provider settings differ from the input")

	t.Log("Round-trip the configuration and verify the provider and storage settings are unchanged")
	raw, err := yaml.Marshal(conf)
	r.NoError(err)

	var restored providerTestConfig
	r.NoError(yaml.Unmarshal(raw, &restored))
	r.NoError(restored.Storage.ValidateWithProviders(restored.CredentialProviders))
	r.True(reflect.DeepEqual(conf, restored), "Redis configuration changed on round trip")
}

func Test_YAML_RejectUnsupportedCredentialProvider(t *testing.T) {
	r := require.New(t)

	t.Log("Check that the decoder rejects a named config provider and identifies its name")
	var conf providerTestConfig
	err := yaml.Unmarshal([]byte("credentialProviders: {local: {type: config}}"), &conf)
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.ErrorContains(err, "credentialProviders.local")
	r.ErrorContains(err, "unsupported credential provider type")

	t.Log("Check that marshaling rejects the same unsupported provider type")
	_, err = yaml.Marshal(CredentialProviderConfig{Type: "config"})
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
}

type vaultScopeCase struct {
	name         string
	firstURL     string
	secondURL    string
	secondMount  string
	secondPrefix string
	overlap      bool
}

// Two spellings of the same Vault origin can still point at the same credentials.
func TestCredentialProviderVaultScopes(t *testing.T) {
	for _, tt := range []vaultScopeCase{
		{
			name:         "canonicalHostAndPort",
			firstURL:     "https://VAULT.EXAMPLE.TEST",
			secondURL:    "https://vault.example.test:443/",
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      true,
		},
		{
			name:         "canonicalPortLeadingZeros",
			firstURL:     "https://vault.example.test:0443",
			secondURL:    configTestVaultURL,
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      true,
		},
		{
			name:         "canonicalIDNAHost",
			firstURL:     "https://bücher.example.test",
			secondURL:    "https://xn--bcher-kva.example.test:443/",
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      true,
		},
		{
			name:         "mappedIPv4",
			firstURL:     "https://192.0.2.1:8200",
			secondURL:    "https://[::ffff:192.0.2.1]:8200",
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      true,
		},
		{
			name:         "canonicalIPv6",
			firstURL:     "https://[2001:0db8:0:0:0:0:0:1]",
			secondURL:    "https://[2001:db8::1]:443/",
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      true,
		},
		{
			name:         "parentLocation",
			firstURL:     configTestVaultURL,
			secondURL:    configTestVaultURL,
			secondMount:  configTestVaultMount,
			secondPrefix: path.Join(sourceCredentialPath, "archive"),
			overlap:      true,
		},
		{
			name:         "differentPathSegment",
			firstURL:     configTestVaultURL,
			secondURL:    configTestVaultURL,
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath + "-archive",
			overlap:      false,
		},
		{
			name:         "differentMount",
			firstURL:     configTestVaultURL,
			secondURL:    configTestVaultURL,
			secondMount:  "other-kv",
			secondPrefix: sourceCredentialPath,
			overlap:      false,
		},
		{
			name:         "differentPort",
			firstURL:     configTestVaultURL,
			secondURL:    "https://vault.example.test:8200",
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      false,
		},
		{
			name:         "differentOrigin",
			firstURL:     configTestVaultURL,
			secondURL:    "https://backup.example.test",
			secondMount:  configTestVaultMount,
			secondPrefix: sourceCredentialPath,
			overlap:      false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Configure two Vault providers with independent origins, mounts and prefixes")
			conf := Config{
				Main: providerStorage,
				Storages: map[string]Storage{
					providerStorage: {
						CommonConfig: CommonConfig{
							Type:               dom.S3,
							CredentialProvider: configTestVault,
						},
						S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
					},
					providerDestination: {
						CommonConfig: CommonConfig{
							Type:               dom.S3,
							CredentialProvider: secondVaultProvider,
						},
						S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
					},
				},
			}

			providers := CredentialProviders{
				configTestVault: {
					Type: CredentialProviderVault,
					Vault: &VaultCredentialConfig{
						Address:    tt.firstURL,
						TokenFile:  configTestVaultToken,
						Mount:      configTestVaultMount,
						PathPrefix: configTestVaultPath,
					},
				},
				secondVaultProvider: {
					Type: CredentialProviderVault,
					Vault: &VaultCredentialConfig{
						Address:    tt.secondURL,
						TokenFile:  configTestVaultToken,
						Mount:      tt.secondMount,
						PathPrefix: tt.secondPrefix,
					},
				},
			}

			t.Log("Check for overlapping paths after normalizing both Vault origins")
			err := conf.ValidateWithProviders(providers)
			if tt.overlap {
				r.ErrorIs(err, dom.ErrInvalidStorageConfig)
				r.ErrorContains(err, "overlapping Vault credential paths")
				return
			}

			r.NoError(err)
		})
	}
}

type redisPrefixCase struct {
	name           string
	sibling        string
	primaryBinding string
	siblingBinding string
	legacyRedis    bool
	swiftSibling   bool
	overlap        bool
}

func TestCredentialProviderRedisStoragePrefixes(t *testing.T) {
	for _, tt := range []redisPrefixCase{
		{
			name:           "shorterVault",
			sibling:        nestedRedisStorage,
			primaryBinding: configTestVault,
			legacyRedis:    true,
			overlap:        true,
		},
		{
			name:           "longerVault",
			sibling:        nestedRedisStorage,
			siblingBinding: configTestVault,
			legacyRedis:    true,
			overlap:        true,
		},
		{
			name:           "longerInline",
			sibling:        nestedRedisStorage,
			primaryBinding: configTestRedis,
			overlap:        true,
		},
		{
			name:           "explicitRedis",
			sibling:        nestedRedisStorage,
			siblingBinding: configTestRedis,
			overlap:        true,
		},
		{
			name:           "twoExplicitRedis",
			sibling:        nestedRedisStorage,
			primaryBinding: configTestRedis,
			siblingBinding: configTestRedis,
			overlap:        true,
		},
		{
			name:           "explicitVaultWithExplicitRedis",
			sibling:        nestedRedisStorage,
			primaryBinding: configTestVault,
			siblingBinding: configTestRedis,
			overlap:        true,
		},
		{
			name:           "distinctBoundary",
			sibling:        "source-backup:archive",
			primaryBinding: configTestVault,
			legacyRedis:    true,
		},
		{
			name:           "legacyRedisDisabled",
			sibling:        nestedRedisStorage,
			primaryBinding: configTestVault,
		},
		{
			name:           "swiftNamespace",
			sibling:        nestedRedisStorage,
			primaryBinding: configTestVault,
			legacyRedis:    true,
			swiftSibling:   true,
		},
		{
			name:        "legacyRedisBoth",
			sibling:     nestedRedisStorage,
			legacyRedis: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Configure the two storage names and their credential sources")
			primaryStorage := Storage{
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: tt.primaryBinding,
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			}

			sibling := Storage{
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: tt.siblingBinding,
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			}
			if tt.swiftSibling {
				sibling = Storage{
					CommonConfig: CommonConfig{
						Type:               dom.Swift,
						CredentialProvider: tt.siblingBinding,
					},
					Swift: &swift.Storage{StorageAddress: validSwift.StorageAddress},
				}
			}

			conf := Config{
				Main: providerStorage,
				Storages: map[string]Storage{
					providerStorage: primaryStorage,
					tt.sibling:      sibling,
				},
				DynamicCredentials: DynamicCredentialsConfig{
					Enabled:           tt.legacyRedis,
					DisableEncryption: true,
					PollInterval:      legacyPollInterval,
				},
			}

			providers := CredentialProviders{
				configTestRedis: {
					Type:  CredentialProviderRedis,
					Mode:  CredentialReadWrite,
					Redis: &RedisCredentialConfig{DisableEncryption: true},
				},
				configTestVault: {
					Type: CredentialProviderVault,
					Vault: &VaultCredentialConfig{
						Address:    configTestVaultURL,
						TokenFile:  configTestVaultToken,
						Mount:      configTestVaultMount,
						PathPrefix: configTestVaultPath,
					},
				},
			}

			t.Log("Validate the Redis credential prefixes within each storage type")
			err := conf.ValidateWithProviders(providers)
			if tt.overlap {
				r.ErrorIs(err, dom.ErrInvalidStorageConfig)
				r.ErrorContains(err, "overlapping Redis credential prefixes")

				t.Log("Verify service startup rejects the same overlap before accessing Redis")
				_, err := NewCredsSvcWithProviders(t.Context(), &conf, providers, nil)
				r.ErrorContains(err, "overlapping Redis credential prefixes", "reject before accessing Redis")
				return
			}

			r.NoError(err)
		})
	}
}

type redisEncryptionCase struct {
	name           string
	firstPassword  string
	secondPassword string
	firstPlain     bool
	secondPlain    bool
	legacy         bool
	ignoreSwift    bool
	conflict       bool
}

// Every Redis binding writes to one hash, including storages still using dynamicCredentials.
func TestCredentialProviderRedisEncryption(t *testing.T) {
	for _, tt := range []redisEncryptionCase{
		{
			name:           "matchingNamed",
			firstPassword:  configTestPassword,
			secondPassword: configTestPassword,
		},
		{
			name:           "matchingLegacy",
			firstPassword:  configTestPassword,
			secondPassword: configTestPassword,
			legacy:         true,
		},
		{
			name:           "differentPasswords",
			firstPassword:  configTestPassword,
			secondPassword: secondRedisPassword,
			conflict:       true,
		},
		{
			name:           "differentLegacyPassword",
			firstPassword:  configTestPassword,
			secondPassword: secondRedisPassword,
			legacy:         true,
			conflict:       true,
		},
		{
			name:          "differentModes",
			firstPassword: configTestPassword,
			secondPlain:   true,
			conflict:      true,
		},
		{
			name:           "plaintextIgnoresPasswords",
			firstPassword:  configTestPassword,
			secondPassword: secondRedisPassword,
			firstPlain:     true,
			secondPlain:    true,
		},
		{
			name:          "differentSwiftProviderIgnoredByS3Consumer",
			firstPassword: configTestPassword,
			secondPlain:   true,
			ignoreSwift:   true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("Configure named and legacy encryption settings for storages sharing a Redis hash")
			peer := Storage{
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: secondRedisProvider,
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			}
			if tt.legacy {
				peer.CredentialProvider = ""
			}

			var types []dom.StorageType
			if tt.ignoreSwift {
				peer = Storage{
					CommonConfig: CommonConfig{
						Type:               dom.Swift,
						CredentialProvider: secondRedisProvider,
					},
					Swift: &swift.Storage{StorageAddress: validSwift.StorageAddress},
				}
				types = []dom.StorageType{dom.S3}
			}

			conf := Config{
				Main: providerStorage,
				Storages: map[string]Storage{
					providerStorage: {
						CommonConfig: CommonConfig{
							Type:               dom.S3,
							CredentialProvider: configTestRedis,
						},
						S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
					},
					providerDestination: peer,
				},
				DynamicCredentials: DynamicCredentialsConfig{
					Enabled:           tt.legacy,
					MasterPassword:    tt.secondPassword,
					DisableEncryption: tt.secondPlain,
					PollInterval:      configTestRedisPollInterval,
				},
			}

			providers := CredentialProviders{
				configTestRedis: {
					Type: CredentialProviderRedis,
					Mode: CredentialReadWrite,
					Redis: &RedisCredentialConfig{
						MasterPassword:    tt.firstPassword,
						DisableEncryption: tt.firstPlain,
						CredentialCacheConfig: CredentialCacheConfig{
							PollInterval: configTestRedisPollInterval,
							MaxStale:     configTestRedisMaxStale,
						},
					},
				},
				secondRedisProvider: {
					Type: CredentialProviderRedis,
					Redis: &RedisCredentialConfig{
						MasterPassword:    tt.secondPassword,
						DisableEncryption: tt.secondPlain,
					},
				},
			}

			t.Log("Check encryption compatibility for the storage types this service consumes")
			err := conf.ValidateWithProviders(providers, types...)
			if tt.conflict {
				t.Log("Verify the conflict names both storages and omits the passwords")
				r.Error(err)
				r.False(strings.Contains(err.Error(), configTestPassword), "first Redis password leaked")
				r.False(strings.Contains(err.Error(), secondRedisPassword), "second Redis password leaked")

				r.ErrorIs(err, dom.ErrInvalidStorageConfig)
				r.ErrorContains(err, "incompatible Redis credential encryption")
				r.ErrorContains(err, providerStorage)
				r.ErrorContains(err, providerDestination)
				return
			}

			r.NoError(err)
		})
	}
}

var (
	validUser = "user"
	validS3   = s3.Storage{
		Credentials: map[string]s3.CredentialsV4{
			validUser: {
				AccessKeyID:     "id",
				SecretAccessKey: "key",
			},
		},
		StorageAddress: s3.StorageAddress{
			Address:  "clyso.com",
			Provider: "Ceph",
			IsSecure: false,
		},
	}
	invalidS3 = s3.Storage{
		Credentials: nil,
		StorageAddress: s3.StorageAddress{
			Address:  "", // missing address
			Provider: "Ceph",
			IsSecure: false,
		},
	}
	validSwift = swift.Storage{
		Credentials: map[string]swift.Credentials{
			validUser: {
				Username:   "username",
				Password:   "password",
				DomainName: "domain",
				TenantName: "tenant",
			},
		},
		StorageAddress: swift.StorageAddress{
			StorageEndpointName: "endpoint",
			AuthURL:             "http://auth.url",
		},
	}
	invalidSwift = swift.Storage{
		Credentials: nil,
		StorageAddress: swift.StorageAddress{
			StorageEndpointName: "endpoint",
			AuthURL:             "", // missing auth
		},
	}
)

type storageValidationCase struct {
	name    string
	in      Config
	wantErr bool
}

func TestStoragesConfig_Validate(t *testing.T) {
	tests := []storageValidationCase{
		{
			name: "valid",
			in: Config{
				Main: s3StorageName,
				Storages: map[string]Storage{
					s3StorageName: {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
					swiftStorageName: {
						CommonConfig: CommonConfig{Type: dom.Swift},
						Swift:        &validSwift,
					},
				},
			},
		},
		{
			name: "missing main storage",
			in: Config{
				Main: "missingstorage",
				Storages: map[string]Storage{
					s3StorageName: {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "main storage not set",
			in: Config{
				Storages: map[string]Storage{
					"s3storage": {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "disableProxy without main storage",
			in: Config{
				DisableProxy: true,
				Storages: map[string]Storage{
					"s3storage": {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
				},
			},
		},
		{
			name: "disableProxy ignores unknown main storage",
			in: Config{
				DisableProxy: true,
				Main:         "missingstorage",
				Storages: map[string]Storage{
					"s3storage": {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
				},
			},
		},
		{
			name: "disableProxy with invalid storage config",
			in: Config{
				DisableProxy: true,
				Storages: map[string]Storage{
					"s3storage": {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &invalidS3,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "no storages",
			in: Config{
				Main:     "",
				Storages: map[string]Storage{},
			},
			wantErr: true,
		},
		{
			name: "invalid s3 storage config",
			in: Config{
				Main: s3StorageName,
				Storages: map[string]Storage{
					s3StorageName: {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &invalidS3,
					},
					swiftStorageName: {
						CommonConfig: CommonConfig{Type: dom.Swift},
						Swift:        &validSwift,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid swift storage config",
			in: Config{
				Main: swiftStorageName,
				Storages: map[string]Storage{
					s3StorageName: {
						CommonConfig: CommonConfig{Type: dom.S3},
						S3:           &validS3,
					},
					swiftStorageName: {
						CommonConfig: CommonConfig{Type: dom.Swift},
						Swift:        &invalidSwift,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "unknown storage type",
			in: Config{
				Main: "unknownstorage",
				Storages: map[string]Storage{
					"unknownstorage": {
						CommonConfig: CommonConfig{Type: "UnknownType"},
						S3:           &validS3,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "missing storage type",
			in: Config{
				Main: "missingtypestorage",
				Storages: map[string]Storage{
					"missingtypestorage": {
						CommonConfig: CommonConfig{},
						S3:           &validS3,
					},
				},
			},
			wantErr: true,
		},
		{
			name: "wrong config for storage type",
			in: Config{
				Main: "storageswiftwiths3config",
				Storages: map[string]Storage{
					"storageswiftwiths3config": {
						CommonConfig: CommonConfig{Type: dom.Swift},
						S3:           &validS3, // S3 config set for Swift type
					},
				},
			},
			wantErr: true,
		},
		{
			name: "wrong config for storage type 2",
			in: Config{
				Main: "storages3withswiftconfig",
				Storages: map[string]Storage{
					"storages3withswiftconfig": {
						CommonConfig: CommonConfig{Type: dom.S3},
						Swift:        &validSwift, // Swift config set for S3 type
					},
				},
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.in.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("StoragesConfig.Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestStoragesConfig_Exists(t *testing.T) {
	r := require.New(t)
	conf := Config{
		Storages: map[string]Storage{
			"s3": {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3: &s3.Storage{
					Credentials: map[string]s3.CredentialsV4{
						"user1": {},
						"user2": {},
					},
				},
			},
			"swift": {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift: &swift.Storage{
					Credentials: map[string]swift.Credentials{
						"user1": {},
						"user3": {},
					},
				},
			},
		},
	}
	r.NoError(conf.Exists("s3", "user1"))
	r.NoError(conf.Exists("s3", "user2"))
	r.Error(conf.Exists("s3", "user3"))
	r.Error(conf.Exists("s3", ""))
	r.Error(conf.Exists("s3", "asdf"))

	r.NoError(conf.Exists("swift", "user1"))
	r.NoError(conf.Exists("swift", "user3"))
	r.Error(conf.Exists("swift", "user2"))
	r.Error(conf.Exists("swift", ""))
	r.Error(conf.Exists("swift", "asdf"))

	r.Error(conf.Exists("nonexistent", "user1"))
	r.Error(conf.Exists("nonexistent", "user2"))
	r.Error(conf.Exists("nonexistent", "user3"))

	r.Error(conf.Exists("", "user1"))
	r.Error(conf.Exists("", "user2"))
	r.Error(conf.Exists("", "user3"))
}

func TestStoragesConfig_RateLimitConf(t *testing.T) {
	r := require.New(t)
	conf := Config{
		Storages: map[string]Storage{
			"s3": {
				CommonConfig: CommonConfig{Type: dom.S3,
					RateLimit: ratelimit.RateLimit{
						Enabled: false,
						RPM:     1,
					},
				},
				S3: &s3.Storage{},
			},
			"swift": {
				CommonConfig: CommonConfig{Type: dom.Swift,
					RateLimit: ratelimit.RateLimit{
						Enabled: false,
						RPM:     2,
					},
				},
				Swift: &swift.Storage{},
			},
		},
	}
	rlConf := conf.RateLimitConf()
	r.Len(rlConf, 2)
	r.EqualValues(1, rlConf["s3"].RPM)
	r.EqualValues(false, rlConf["s3"].Enabled)
	r.EqualValues(2, rlConf["swift"].RPM)
	r.EqualValues(false, rlConf["swift"].Enabled)
}

func TestStoragesConfig_Map(t *testing.T) {
	r := require.New(t)
	conf := Config{
		Storages: map[string]Storage{
			"s3": {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3: &s3.Storage{
					StorageAddress: s3.StorageAddress{
						Address: "clyso.com",
					},
				},
			},
			"swift": {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift: &swift.Storage{
					StorageAddress: swift.StorageAddress{
						AuthURL: "http://auth.url",
					},
				},
			},
		},
	}
	s3Storages := conf.S3Storages()
	r.Len(s3Storages, 1)
	s3Storage, ok := s3Storages["s3"]
	r.True(ok)
	r.EqualValues("clyso.com", s3Storage.Address)

	swiftStorages := conf.SwiftStorages()
	r.Len(swiftStorages, 1)
	swiftStorage, ok := swiftStorages["swift"]
	r.True(ok)
	r.EqualValues("http://auth.url", swiftStorage.AuthURL)
}

func Test_YAML_Unmarshal(t *testing.T) {
	r := require.New(t)
	var conf Config
	err := yaml.Unmarshal([]byte(testStoragesYAML), &conf)
	r.NoError(err)
	r.EqualValues(s3StorageName, conf.Main)
	r.Len(conf.Storages, 2)
	r.NoError(conf.Validate())

	s3Storage, ok := conf.Storages[s3StorageName]
	r.True(ok)
	r.EqualValues(dom.S3, s3Storage.Type)
	r.NotNil(s3Storage.S3)
	r.EqualValues("http://clyso.com", s3Storage.S3.Address)
	r.EqualValues("Ceph", s3Storage.S3.Provider)
	r.EqualValues(false, s3Storage.S3.IsSecure)
	r.Len(s3Storage.S3.Credentials, 2)
	cred1, ok := s3Storage.S3.Credentials["user1"]
	r.True(ok)
	r.EqualValues("id1", cred1.AccessKeyID)
	r.EqualValues("key1", cred1.SecretAccessKey)
	cred2, ok := s3Storage.S3.Credentials["user2"]
	r.True(ok)
	r.EqualValues("id2", cred2.AccessKeyID)
	r.EqualValues("key2", cred2.SecretAccessKey)

	swiftStorage, ok := conf.Storages[swiftStorageName]
	r.True(ok)
	r.EqualValues(dom.Swift, swiftStorage.Type)
	r.NotNil(swiftStorage.Swift)
	r.EqualValues("http://auth.url", swiftStorage.Swift.AuthURL)
	r.EqualValues("endpoint", swiftStorage.Swift.StorageEndpointName)
	r.Len(swiftStorage.Swift.Credentials, 2)
	sCred1, ok := swiftStorage.Swift.Credentials["user1"]
	r.True(ok)
	r.EqualValues("username1", sCred1.Username)
	r.EqualValues("password1", sCred1.Password)
	r.EqualValues("domain1", sCred1.DomainName)
	r.EqualValues("tenant1", sCred1.TenantName)
	sCred2, ok := swiftStorage.Swift.Credentials["user2"]
	r.True(ok)
	r.EqualValues("username2", sCred2.Username)
	r.EqualValues("password2", sCred2.Password)
	r.EqualValues("domain2", sCred2.DomainName)
	r.EqualValues("tenant2", sCred2.TenantName)
}

func Test_YAML_Marshal(t *testing.T) {
	r := require.New(t)
	conf := Config{
		Main: s3StorageName,
		Storages: map[string]Storage{
			s3StorageName: {
				CommonConfig: CommonConfig{
					Type: dom.S3,
					RateLimit: ratelimit.RateLimit{
						Enabled: false,
						RPM:     1,
					},
				},
				S3: &s3.Storage{
					StorageAddress: s3.StorageAddress{
						Address:  "clyso.com",
						Provider: "Ceph",
						IsSecure: false,
					},
					Credentials: map[string]s3.CredentialsV4{
						"user1": {
							AccessKeyID:     "id1",
							SecretAccessKey: "key1",
						},
						"user2": {
							AccessKeyID:     "id2",
							SecretAccessKey: "key2",
						},
					},
				},
			},
			swiftStorageName: {
				CommonConfig: CommonConfig{
					Type: dom.Swift,
					RateLimit: ratelimit.RateLimit{
						Enabled: true,
						RPM:     2,
					},
				},
				Swift: &swift.Storage{
					StorageAddress: swift.StorageAddress{
						AuthURL:             "http://auth.url",
						StorageEndpointName: "endpoint",
					},
					Credentials: map[string]swift.Credentials{
						"user1": {
							Username:   "username1",
							Password:   "password1",
							DomainName: "domain1",
							TenantName: "tenant1",
						},
						"user2": {
							Username:   "username2",
							Password:   "password2",
							DomainName: "domain2",
							TenantName: "tenant2",
						},
					},
				},
			},
		},
	}
	r.NoError(conf.Validate())
	data, err := yaml.Marshal(&conf)
	r.NoError(err)

	fromYaml := Config{}
	r.NoError(yaml.Unmarshal(data, &fromYaml))
	r.EqualValues(conf, fromYaml)
	r.NoError(fromYaml.Validate())
}

func TestStorage_UserList(t *testing.T) {
	r := require.New(t)
	var confFromYAML Config
	r.NoError(yaml.Unmarshal([]byte(testStoragesYAML), &confFromYAML))
	r.NoError(confFromYAML.Validate())

	s3Storage, ok := confFromYAML.Storages[s3StorageName]
	r.True(ok)
	s3Users := s3Storage.UserList()
	r.Len(s3Users, 2)
	r.Contains(s3Users, "user1")
	r.Contains(s3Users, "user2")
}
