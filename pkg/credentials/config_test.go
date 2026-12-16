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

package credentials

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
)

const providerConfigYAML = `mounted:
  type: filesystem
  directory: /run/chorus
  cacheTTL: 0s
company:
  type: vault
  address: https://vault.example.org
  mount: team/platform
  tokenFile: /run/chorus/token
  caFile: /run/chorus/ca.pem
  requestTimeout: 4s`

func TestProviderConfig(t *testing.T) {
	r := require.New(t)
	var providers Providers
	r.NoError(yaml.Unmarshal([]byte(providerConfigYAML), &providers))
	r.NoError(providers.Validate())
	r.Equal(time.Duration(0), providers[mountedProvider].cacheTTL())
	r.Equal(3*time.Second, providers[companyProvider].cacheTTL())
	r.Equal(4*time.Second, providers[companyProvider].requestTimeout())

	t.Log("Checking that the service configuration retains explicit zero on a YAML round trip")
	data, err := yaml.Marshal(providers)
	r.NoError(err)
	var copy Providers
	r.NoError(yaml.Unmarshal(data, &copy))
	r.Equal(providers, copy)
}

func TestInvalidProviderConfig(t *testing.T) {
	cases := []string{
		"test: {type: redis}",
		"test: {type: filesystem}",
		"test: {type: filesystem, directory: /root, mode: readWrite}",
		"test: {type: filesystem, directory: /root, cacheTTL: -1s}",
		"test: {type: filesystem, directory: /root, tokenFile: /token}",
		"test: {type: vault, address: http://vault, mount: kv, tokenFile: /token}",
		"test: {type: vault, address: https://vault/extra, mount: kv, tokenFile: /token}",
		"test: {type: vault, address: https://vault, mount: kv}",
		"test: {type: vault, address: https://vault, mount: ../kv, tokenFile: /token}",
		"test: {type: vault, address: https://vault, mount: kv, tokenFile: /token, requestTimeout: -5s}",
		"test: {type: vault, address: https://vault, mount: kv, tokenFile: /token, directory: /root}",
		"'bad:name': {type: filesystem, directory: /root}",
		"test: {type: filesystem, directory: /root}\nTest: {type: filesystem, directory: /other}",
	}
	for _, input := range cases {
		t.Run(input, func(t *testing.T) {
			r := require.New(t)
			var providers Providers
			err := yaml.Unmarshal([]byte(input), &providers)
			if err == nil {
				err = providers.Validate()
			}
			r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		})
	}
}
