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

package worker

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
)

const workerS3AndSwiftSettings = `storage:
  main: my_s3_storage
  storages:
    my_s3_storage:
      type: S3
      provider: Ceph
      credentials:
        user1:
          accessKeyID: accesskeyuser1
          secretAccessKey: secretkeyuser1
        user2:
          accessKeyID: accesskeyuser2
          secretAccessKey: secretkeyuser2
      address: clyso.com
    my_swift_storage:
      type: SWIFT
      credentials:
        b6ebf758c9894224a105e5531eaa4ce9:
          username: username1
          password: password1
          domainName: domain1
          tenantName: tenant1
      storageEndpointName: swift
      authURL: http://auth.url/v3`

const workerHelmSettings = `storage:
  main: s3
  storages:
    s3:
      type: S3
      provider: Ceph
      credentials:
        user1:
          accessKeyID: key
          secretAccessKey: secret
      address: s3.example.com`

const workerProviderSettings = `credentialProviders:
  mounted:
    type: filesystem
    directory: /run/chorus
    cacheTTL: 3s
  company:
    type: vault
    address: https://vault.example.org
    mount: kv
    tokenFile: /run/chorus/token
storage:
  main: source
  storages:
    source:
      type: S3
      provider: Other
      isSecure: true
      address: https://storage.example.org
      credentials:
        operator:
          accessKeyID: '${mounted:/team/user}'
          secretAccessKey: '${company:/team/s3:keys.password}'
        escaped:
          accessKeyID: '\${unknown:/team/id}'
          secretAccessKey: '${mounted:/team/creds\:pw:tls\.key}'
    archive:
      type: SWIFT
      storageEndpointName: swift
      authURL: https://identity.example.org/v3
      credentials:
        operator:
          username: '${mounted:user}'
          password: '${mounted:secret:password}'
          domainName: domain
          tenantName: '${company:/project:tenant}'`

func TestGetConfig(t *testing.T) {
	r := require.New(t)
	res, err := GetConfig(config.Reader(strings.NewReader(workerS3AndSwiftSettings), "test"))
	r.NoError(err)
	r.NoError(res.Validate())

	r.Equal("my_s3_storage", res.Storage.Main)
	r.Len(res.Storage.Storages, 2)

	s3Storage := res.Storage.Storages["my_s3_storage"]
	r.Equal(dom.S3, s3Storage.Type)
	r.Len(s3Storage.S3.Credentials, 2)

	swiftStorage := res.Storage.Storages["my_swift_storage"]
	r.Equal(dom.Swift, swiftStorage.Type)
	r.Len(swiftStorage.Swift.Credentials, 1)
}

func TestGetConfigDefaults(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig()
	r.NoError(err)
	r.False(conf.Storage.DisableProxy)
	r.Equal(time.Minute, conf.Worker.SchedulePollInterval)
	r.Equal(100, conf.Worker.InitHistorySize)
}

func TestValidateReplicationScheduleConfig(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig()
	r.NoError(err)
	r.NoError(conf.Worker.Validate())
	conf.Worker.InitHistorySize = 0
	r.NoError(conf.Worker.Validate(), "0 keeps all history")
	conf.Worker.InitHistorySize = -1
	r.ErrorContains(conf.Worker.Validate(), "initHistorySize")
	conf.Worker.InitHistorySize = 1
	conf.Worker.SchedulePollInterval = 0
	r.ErrorContains(conf.Worker.Validate(), "schedulePollInterval")
}

func TestValidateBackupPrefix(t *testing.T) {
	conf, err := GetConfig()
	require.NoError(t, err)
	require.Equal(t, ".chorus/", conf.Worker.BackupPrefix)
	conf.Worker.BackupPrefix = "a/b/"
	require.NoError(t, conf.Worker.Validate())
	for _, prefix := range []string{"", "/", "./", ".chorus", "/.chorus/", "a//", "../a/"} {
		conf.Worker.BackupPrefix = prefix
		require.ErrorContains(t, conf.Worker.Validate(), "backupPrefix", "prefix %q", prefix)
	}
}

func TestGetConfig_DisableProxyEnv(t *testing.T) {
	r := require.New(t)
	t.Setenv("CFG_STORAGE_DISABLEPROXY", "true")
	conf, err := GetConfig()
	r.NoError(err)
	r.True(conf.Storage.DisableProxy)
}

// TestHelmEnvOverrides tests env vars from deploy/chorus/templates/worker/deployment-worker.yaml
func TestHelmEnvOverrides(t *testing.T) {
	t.Run("CFG_REDIS_PASSWORD", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_REDIS_PASSWORD", "secret-from-helm")
		conf, err := GetConfig(config.Reader(strings.NewReader(workerHelmSettings), "test"))
		r.NoError(err)
		r.Equal("secret-from-helm", conf.Redis.Password)
	})

	t.Run("CFG_REDIS_SENTINEL_MASTERNAME", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_REDIS_SENTINEL_MASTERNAME", "mymaster")
		conf, err := GetConfig(config.Reader(strings.NewReader(workerHelmSettings), "test"))
		r.NoError(err)
		r.Equal("mymaster", conf.Redis.Sentinel.MasterName)
	})

	t.Run("CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD", "encryption-key!!")
		conf, err := GetConfig(config.Reader(strings.NewReader(workerHelmSettings), "test"))
		r.NoError(err)
		r.Equal("encryption-key!!", conf.Storage.DynamicCredentials.MasterPassword)
	})
}

func TestCredentialReferences(t *testing.T) {
	r := require.New(t)
	t.Setenv("CFG_CREDENTIALPROVIDERS_MOUNTED_CACHETTL", "0s")
	t.Log("Checking mixed S3 and Swift credentials before any provider is available")
	conf, err := GetConfig(config.Reader(strings.NewReader(workerProviderSettings), "worker providers"))
	r.NoError(err)
	r.NoError(conf.Validate())
	r.Len(conf.CredentialProviders, 2)
	ttl := conf.CredentialProviders["mounted"].CacheTTL
	r.NotNil(ttl)
	r.Equal(time.Duration(0), *ttl)

	t.Log("Single-quoted YAML keeps backslashes for the credential resolver")
	escaped := conf.Storage.Storages["source"].S3.Credentials["escaped"]
	r.Equal(`\${unknown:/team/id}`, escaped.AccessKeyID)
	r.Equal(`${mounted:/team/creds\:pw:tls\.key}`, escaped.SecretAccessKey)

	t.Log("Rejecting a typo in a single Swift field without returning the referenced path")
	archive := conf.Storage.Storages["archive"].Swift
	operator := archive.Credentials["operator"]
	operator.DomainName = "${missing:private-path}"
	archive.Credentials["operator"] = operator
	err = conf.Validate()
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.NotContains(err.Error(), "private-path")
}

func TestUnknownS3CredentialProvider(t *testing.T) {
	r := require.New(t)
	t.Setenv("CFG_STORAGE_STORAGES_SOURCE_CREDENTIALS_OPERATOR_ACCESSKEYID", "${unknown:/private-id}")

	conf, err := GetConfig(config.Reader(strings.NewReader(workerProviderSettings), "unknown provider"))
	r.NoError(err)
	err = conf.Validate()
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.NotContains(err.Error(), "private-id")
}
