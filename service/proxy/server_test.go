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

package proxy

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/proxy/auth"
)

const (
	proxyUser      = "operator"
	proxyReference = "${mounted:private/path}"
)

func TestProxyCredentialListing(t *testing.T) {
	r := require.New(t)
	pairs := map[string]s3.CredentialsV4{
		proxyUser: {
			AccessKeyID:     "literal-id",
			SecretAccessKey: proxyReference,
		},
		"other": {
			AccessKeyID:     proxyReference,
			SecretAccessKey: "literal-secret",
		},
		"demo": {
			AccessKeyID:     "demo-key",
			SecretAccessKey: `\${literal:key}`,
		},
	}

	t.Log("Only completely literal demo credentials may include a secret in the reply")
	storage := &S3Storage{Storage: s3.Storage{Credentials: pairs}}
	conf := &Config{
		Address: "http://proxy.example.org",
		Storage: Storages{
			Main: "source",
			Storages: map[string]Storage{
				"source": {S3: storage},
			},
		},
		Auth: &auth.Config{UseStorage: "source"},
	}
	response, err := requestReplyServer(conf)(t.Context())
	r.NoError(err)
	r.Len(response.Credentials, len(pairs))
	r.NotContains(response.String(), proxyReference)
	r.NotContains(response.String(), "literal-secret")
	r.Equal("${literal:key}", response.Credentials[0].SecretKey)
	r.Equal(proxyUser, response.Credentials[1].Alias)
	r.Equal("literal-id", response.Credentials[1].AccessKey)
	r.Empty(response.Credentials[1].SecretKey)
	r.Empty(response.Credentials[2].AccessKey)

	t.Log("Custom and storage keys use the same policy label and redact references")
	storage.CredentialAliases = map[string][]string{
		"team": {proxyUser},
	}
	conf.Auth.Custom = map[string]s3.CredentialsV4{
		proxyUser: {
			AccessKeyID:     "custom-id",
			SecretAccessKey: proxyReference,
		},
	}
	grouped, err := requestReplyServer(conf)(t.Context())
	r.NoError(err)
	r.Len(grouped.Credentials, len(pairs)+1)
	r.NotContains(grouped.String(), proxyReference)
	r.Equal("team:operator", grouped.Credentials[2].Alias)
	r.Equal("custom-id", grouped.Credentials[2].AccessKey)
	r.Equal("team:operator", grouped.Credentials[3].Alias)
	r.Equal("literal-id", grouped.Credentials[3].AccessKey)
}
