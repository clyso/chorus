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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
)

const proxyStorageSettings = `storage:
  main: s3
  storages:
    s3:
      type: S3
      provider: Ceph
      credentials:
        user1:
          accessKeyID: key
          secretAccessKey: secret
      address: s3.example.com
auth:
  useStorage: s3`

const proxyProviderSettings = `credentialProviders:
  mounted:
    type: filesystem
    directory: /run/chorus
storage:
  main: s3
  storages:
    s3:
      type: S3
      provider: Other
      address: storage.example.org
      credentials:
        operator:
          accessKeyID: '${mounted:/access}'
          secretAccessKey: static`

const proxyCustomCredentials = `auth:
  custom:
    operator:
      accessKeyID: proxy
      secretAccessKey: "${mounted:/proxy\\:east:signing.current\\.key}"`

const proxyCustomIDOnly = `auth:
  custom:
    operator:
      accessKeyID: '${mounted:/proxy:id}'`

const proxyCustomSecretOnly = `auth:
  custom:
    operator:
      secretAccessKey: '${mounted:/proxy:field}'`

const (
	proxyTeamSettings = `storage:
  storages:
    s3:
      credentials:
        laptop:
          accessKeyID: second-key
          secretAccessKey: second-secret
      credentialAliases:
        team: [operator, laptop]
        auditors: [readonly]
`

	proxyReaders = `storage:
  storages:
    s3:
      credentials:
        readonly:
          accessKeyID: readonly-id
          secretAccessKey: readonly-secret
      credentialAliases:
        team: [operator]`

	proxyGroupOverlay = `storage:
  storages:
    s3:
      credentials:
        user2:
          accessKeyID: second-key
          secretAccessKey: second-secret
      credentialAliases: `

	proxySwiftAuth = `storage:
  storages:
    archive:
      type: SWIFT
      storageURL: https://archive.example.org
auth:
  useStorage: archive`
)

func TestGetConfigDefaults(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig()
	r.NoError(err)
	r.False(conf.Storage.DisableProxy)
}

func TestConfig_Validate_DisableProxy(t *testing.T) {
	r := require.New(t)
	t.Setenv("CFG_STORAGE_DISABLEPROXY", "true")
	res, err := GetConfig(config.Reader(strings.NewReader(proxyStorageSettings), "test"))
	r.NoError(err)
	r.True(res.Storage.DisableProxy)
	err = res.Validate()
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.ErrorContains(err, "storage.disableProxy")
}

// TestHelmEnvOverrides tests env vars from deploy/chorus/templates/proxy/deployment-proxy.yaml
func TestHelmEnvOverrides(t *testing.T) {
	t.Run("CFG_REDIS_PASSWORD", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_REDIS_PASSWORD", "secret-from-helm")
		conf, err := GetConfig(config.Reader(strings.NewReader(proxyStorageSettings), "test"))
		r.NoError(err)
		r.Equal("secret-from-helm", conf.Redis.Password)
	})

	t.Run("CFG_REDIS_SENTINEL_MASTERNAME", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_REDIS_SENTINEL_MASTERNAME", "mymaster")
		conf, err := GetConfig(config.Reader(strings.NewReader(proxyStorageSettings), "test"))
		r.NoError(err)
		r.Equal("mymaster", conf.Redis.Sentinel.MasterName)
	})

	t.Run("CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD", func(t *testing.T) {
		r := require.New(t)
		t.Setenv("CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD", "encryption-key!!")
		conf, err := GetConfig(config.Reader(strings.NewReader(proxyStorageSettings), "test"))
		r.NoError(err)
		r.Equal("encryption-key!!", conf.Storage.DynamicCredentials.MasterPassword)
	})
}

func TestProxyCredentialReferences(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig(
		config.Reader(strings.NewReader(proxyProviderSettings), "proxy references"),
		config.Reader(strings.NewReader(proxyCustomCredentials), "custom signing key"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	t.Log("Double-quoted YAML decodes each pair of backslashes before validation")
	pair := conf.Auth.Custom["operator"]
	r.Equal(`${mounted:/proxy\:east:signing.current\.key}`, pair.SecretAccessKey)

	t.Log("A custom signing key must use a provider configured on the Proxy")
	pair.SecretAccessKey = "${missing:private}"
	conf.Auth.Custom["operator"] = pair
	err = conf.Validate()
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.NotContains(err.Error(), "private")
}

type incompleteProxyPair struct {
	settings string
	missing  string
}

func TestProxyRequiresCompleteCustomCredentials(t *testing.T) {
	tests := []incompleteProxyPair{
		{
			settings: proxyCustomIDOnly,
			missing:  "secretAccessKey",
		},
		{
			settings: proxyCustomSecretOnly,
			missing:  "accessKeyID",
		},
	}

	for _, tc := range tests {
		t.Run(tc.missing, func(t *testing.T) {
			r := require.New(t)
			conf, err := GetConfig(
				config.Reader(strings.NewReader(proxyProviderSettings), "proxy references"),
				config.Reader(strings.NewReader(tc.settings), "incomplete custom credentials"),
			)
			r.NoError(err)

			t.Log("Rejecting an incomplete key pair before reading either provider value")
			err = conf.Validate()
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.ErrorContains(err, tc.missing)
			r.NotContains(err.Error(), "mounted")
		})
	}
}

func TestProxyCredentialAliases(t *testing.T) {
	r := require.New(t)

	t.Log("Loading two groups and replacing one membership list in the last overlay")
	conf, err := GetConfig(
		config.Reader(strings.NewReader(proxyProviderSettings), "mounted provider"),
		config.Reader(strings.NewReader(proxyCustomCredentials), "custom auth"),
		config.Reader(strings.NewReader(proxyTeamSettings), "two groups"),
		config.Reader(strings.NewReader(proxyReaders), "separate laptop policy"),
	)
	r.NoError(err)
	r.NoError(conf.Validate())

	main := conf.Storage.GetMain()
	r.Equal([]string{
		"auditors",
		"laptop",
		"team",
	}, main.UserList())
	r.True(main.S3.Storage.HasUser("operator"), "custom auth names a credential on main")
	r.False(main.S3.Storage.HasUser("team"), "the policy owner needs no signing key")
	r.True(main.S3.HasUser("team"))
	r.False(main.S3.HasUser("operator"))
	r.Equal("${mounted:/access}", main.S3.Credentials["operator"].AccessKeyID)

	t.Log("Converting the merged groups into one lookup per S3 storage")
	settings, err := ProxyToCredsConf(conf.Storage)
	r.NoError(err)
	r.Equal("team", settings.Owners["s3"]["operator"])
	r.Equal("auditors", settings.Owners["s3"]["readonly"])
	r.NotContains(settings.Owners["s3"], "laptop")

	t.Log("Round-tripping flat credential names together with the membership lists")
	encoded, err := yaml.Marshal(main.S3)
	r.NoError(err)

	var decoded S3Storage
	r.NoError(yaml.Unmarshal(encoded, &decoded))
	r.Equal(*main.S3, decoded)
}

type invalidAliasGroup struct {
	name   string
	groups string
}

func TestProxyRejectsInvalidCredentialAliases(t *testing.T) {
	tests := []invalidAliasGroup{
		{
			name:   "empty owner",
			groups: `{"": [user1]}`,
		},
		{
			name:   "colon in policy owner",
			groups: `{"tenant:owner": [user1]}`,
		},
		{
			name:   "empty group",
			groups: `{team: []}`,
		},
		{
			name:   "missing name",
			groups: `{team: [""]}`,
		},
		{
			name:   "unknown credential",
			groups: `{team: [missing]}`,
		},
		{
			name:   "repeated member",
			groups: `{team: [user1, user1]}`,
		},
		{
			name:   "multiple owners",
			groups: `{team: [user1], other: [user1]}`,
		},
		{
			name:   "owner is another owner's member",
			groups: `{team: [user1], user1: [user2]}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			overlay := proxyGroupOverlay + tc.groups
			conf, err := GetConfig(
				config.Reader(strings.NewReader(proxyStorageSettings), "main credentials"),
				config.Reader(strings.NewReader(overlay), "alias groups"),
			)
			r.NoError(err)

			err = conf.Validate()
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.ErrorContains(err, "credentialAliases")
		})
	}
}

func TestProxyS3AuthRejectsSwiftStorage(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig(
		config.Reader(strings.NewReader(proxyStorageSettings), "main credentials"),
		config.Reader(strings.NewReader(proxySwiftAuth), "invalid auth storage"),
	)
	r.NoError(err)

	err = conf.Validate()
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
	r.ErrorContains(err, "auth.useStorage")
}

func TestProxyCredentialNames(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig(config.Reader(strings.NewReader(proxyStorageSettings), "main credentials"))
	r.NoError(err)
	main := conf.Storage.GetMain().S3
	pair := main.Credentials["user1"]

	t.Log("Preserving colons in flat credential names and group members")
	main.Credentials["operator:ci"] = pair
	delete(main.Credentials, "user1")
	r.NoError(conf.Validate())

	main.CredentialAliases = map[string][]string{
		"team": {"operator:ci"},
	}
	r.NoError(conf.Validate())

	t.Log("Checking individual flat records before accepting an incoming key")
	main.Credentials[""] = pair
	r.ErrorIs(conf.Validate(), dom.ErrInvalidStorageConfig)
	delete(main.Credentials, "")

	pair.SecretAccessKey = ""
	main.Credentials["operator:ci"] = pair
	r.ErrorIs(conf.Validate(), dom.ErrInvalidStorageConfig)
}

func TestProxyAuthRequiresKnownCredential(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig(
		config.Reader(strings.NewReader(proxyStorageSettings), "main credentials"),
		config.Reader(strings.NewReader(proxyCustomCredentials), "unregistered operator"),
	)
	r.NoError(err)
	r.ErrorContains(conf.Validate(), "auth.custom")

	conf.Auth.Custom = nil
	conf.Auth.UseStorage = "unknown"
	r.ErrorContains(conf.Validate(), "auth.useStorage")

	conf.Auth.UseStorage = ""
	r.ErrorContains(conf.Validate(), "auth credentials")
}
