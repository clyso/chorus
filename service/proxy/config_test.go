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
