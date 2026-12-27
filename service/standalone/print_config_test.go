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

package standalone

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
)

// The standalone command prints the merged YAML and environment overrides.
// These examples distinguish credentials to clear from public names and
// endpoints that operators need in the template.

const (
	printCredentialSettings = `
credentialProviders:
  files: {type: filesystem, directory: /private-keys}
  vault: {type: vault, address: https://vault.example.org, mount: kv, tokenFile: /private-token}
redis:
  user: private-login
  password: private-redis
  sentinel: {masterName: primary, user: private-sentinel-login, password: private-sentinel}
storage:
  dynamicCredentials: {masterPassword: private-worker}
  storages:
    source:
      type: S3
      provider: Ceph
      address: https://s3.example.org
      credentials:
        operator: {accessKeyID: private-access, secretAccessKey: '${files:/private-s3}'}
    archive:
      type: SWIFT
      credentials:
        project:
          username: private-user
          password: private-password
          domainName: '${vault:/private-swift:domain}'
          tenantName: '${vault:/private-swift:tenant}'
proxy:
  enabled: false
  auth:
    custom:
      reader: {accessKeyID: private-id, secretAccessKey: private-secret}
  storage:
    dynamicCredentials: {masterPassword: private-proxy}
    storages:
      source:
        type: S3
        credentialAliases:
          addresses: [reader@example.org]
          whitelist: [reader#2]
        credentials:
          reader@example.org: {accessKeyID: private-proxy-id, secretAccessKey: private-proxy-secret}
          reader#2: {accessKeyID: private-second-id, secretAccessKey: private-second-secret}
`
	printEndpointSettings = `
redis:
  address: redis://user:private-key@host
  addresses: ["redis://user:private-key@host", "redis.example.org:6379"]
api:
  webhook: {baseUrl: "https://example.org/hook?token=private-auth"}
trace: {endpoint: "https://user:private-key@example.org"}
storage:
  storages:
    one: {type: S3, address: "https://user:private-key@example.org"}
    two: {type: SWIFT, authURL: "https://example.org/?token=private-auth"}
proxy:
  address: https://user:private-key@example.org
  cors: {whitelist: ["https://user:private-key@example.org", "https://app.example.org"]}
  storage:
    storages:
      one: {type: S3, address: "https://example.org#private-token"}
      two: {type: SWIFT, storageURL: "https://user:private-key@example.org"}
`
	printNullSections = `
redis: null
api: null
trace: null
proxy:
  enabled: false
  auth: null
  cors: null
`
)

func readPrintedConfig(t *testing.T, src ...config.Opt) Config {
	t.Helper()
	r := require.New(t)

	var output bytes.Buffer
	r.NoError(printConfig(&output, src...))
	r.False(strings.Contains(output.String(), "private-"), "printed a credential, provider setting or private endpoint")

	var printed Config
	r.NoError(yaml.Unmarshal(output.Bytes(), &printed))
	return printed
}

func TestPrintConfigRedactsCredentials(t *testing.T) {
	r := require.New(t)
	t.Setenv("CFG_REDIS_PASSWORD", "private-override")

	printed := readPrintedConfig(t, config.Reader(strings.NewReader(printCredentialSettings), "settings"))
	r.Nil(printed.CredentialProviders)
	r.NotNil(printed.Redis)
	r.Empty(printed.Redis.Password)
	r.Equal("primary", printed.Redis.Sentinel.MasterName)

	worker := printed.Storage.Storages["source"].S3
	r.NotNil(worker)
	r.Equal(s3.ProviderCeph, worker.Provider)
	r.Equal("https://s3.example.org", worker.Address)
	r.Contains(worker.Credentials, "operator")
	archive := printed.Storage.Storages["archive"].Swift
	r.NotNil(archive)
	r.Contains(archive.Credentials, "project")

	r.NotNil(printed.Proxy.Auth)
	r.Contains(printed.Proxy.Auth.Custom, "reader")
	proxy := printed.Proxy.Storage.Storages["source"].S3
	r.NotNil(proxy)
	r.Contains(proxy.Credentials, "reader@example.org")
	r.Equal([]string{"reader@example.org"}, proxy.CredentialAliases["addresses"])
	r.Equal([]string{"reader#2"}, proxy.CredentialAliases["whitelist"])
}

func TestPrintConfigRedactsEndpointCredentials(t *testing.T) {
	r := require.New(t)

	printed := readPrintedConfig(t, config.Reader(strings.NewReader(printEndpointSettings), "settings"))
	r.NotNil(printed.Redis)
	r.Equal([]string{
		"",
		"redis.example.org:6379",
	}, printed.Redis.Addresses)

	r.NotNil(printed.Proxy.Cors)
	r.Equal([]string{
		"",
		"https://app.example.org",
	}, printed.Proxy.Cors.Whitelist)
}

func TestPrintConfigWithNullSections(t *testing.T) {
	r := require.New(t)

	printed := readPrintedConfig(t,
		config.Reader(strings.NewReader(printCredentialSettings), "settings"),
		config.Reader(strings.NewReader(printNullSections), "overrides"),
	)
	r.Nil(printed.Redis)
	r.Nil(printed.Api)
	r.Nil(printed.Trace)
	r.Nil(printed.Proxy.Auth)
	r.Nil(printed.Proxy.Cors)
	r.Contains(printed.Storage.Storages, "source")
}

func TestPrintConfigDoesNotQuoteRejectedValues(t *testing.T) {
	for name, settings := range map[string]string{
		"field type": "redis: {sentinel: private}",
		"YAML tag":   "redis: {password: !!int private}",
		"provider":   "credentialProviders: {private: {token: private}}",
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			var output bytes.Buffer

			err := printConfig(&output, config.Reader(strings.NewReader(settings), "settings"))
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
			r.NotContains(err.Error(), "private")
			r.Empty(output.String())
		})
	}
}
