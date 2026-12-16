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
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	vaultapi "github.com/openbao/openbao/api/v2"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	testMount        = "shared/teams"
	testVaultKey     = "private/team login:#?%text"
	testVaultToken   = "test-service-token"
	replacementToken = "replacement-service-token"
	vaultReadTimeout = 2 * time.Second
	scheduledUser    = "${company:scheduled:user}"
	deletionDelay    = time.Second
	kvDocument       = `{
  "data": {
   "data": {
    "login":{"user":"user","password":"opaque-value","count":42},
    "empty":"",
    "array":["a"]
   },
   "metadata":{"version":3,"destroyed":false,"deletion_time":""}
  }
 }`
	kvDeleted = `{"data":{"data":null,"metadata":{"version":3,"deletion_time":"2026-01-01T10:00:00Z"}}}`
	kvDenied  = `{"errors":["private-backend-detail"]}`
)

type scheduledAccount struct {
	User string `json:"user"`
}

type scheduledVersion struct {
	DeletionTime time.Time `json:"deletion_time"`
	Version      int       `json:"version"`
}

type scheduledSecret struct {
	Data     scheduledAccount `json:"data"`
	Metadata scheduledVersion `json:"metadata"`
}

type scheduledResponse struct {
	Data scheduledSecret `json:"data"`
}

func localVaultConfig(t *testing.T, handler http.HandlerFunc) Config {
	t.Helper()
	r := require.New(t)

	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)

	directory := t.TempDir()
	config := Config{
		Type:           Vault,
		Address:        server.URL,
		Mount:          testMount,
		TokenFile:      filepath.Join(directory, "token"),
		CAFile:         filepath.Join(directory, "ca.pem"),
		RequestTimeout: vaultReadTimeout,
	}

	certificate := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: server.Certificate().Raw,
	})
	r.NoError(os.WriteFile(config.CAFile, certificate, credentialFileMode))
	r.NoError(os.WriteFile(config.TokenFile, []byte(testVaultToken+"\n"), credentialFileMode))

	return config
}

func TestVaultReadsCurrentToken(t *testing.T) {
	r := require.New(t)
	t.Setenv("VAULT_ADDR", "https://unrelated.invalid")
	t.Setenv("BAO_TOKEN", "unrelated")
	t.Setenv("VAULT_NAMESPACE", "unrelated")

	var requests atomic.Int32
	config := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
		token := testVaultToken
		if requests.Add(1) > 1 {
			token = replacementToken
		}

		if req.Method != http.MethodGet || req.URL.Path != path.Join("/v1", testMount, "data", testVaultKey) || req.URL.RawQuery != "" {
			t.Error("expected one KV v2 data read with the operator's key")
		}
		if req.Header.Get(vaultapi.AuthHeaderName) != token || req.Header.Get(vaultapi.NamespaceHeaderName) != "" {
			t.Error("expected the current token file and no inherited namespace")
		}

		if _, err := io.WriteString(w, kvDocument); err != nil {
			t.Errorf("unable to return the KV document: %v", err)
		}
	})

	reader, err := newVaultReader(config)
	r.NoError(err)

	t.Log("Selecting a nested string with the KV v2 SDK")
	doc, err := reader.read(t.Context(), testVaultKey)
	r.NoError(err)
	value, err := doc.value([]string{
		"login",
		"password",
	})
	r.NoError(err)
	r.Equal("opaque-value", value)

	for _, field := range []string{
		"empty",
		"missing",
		"login.count",
		"login",
		"login.password.nested",
		"array",
	} {
		_, err = doc.value(strings.Split(field, "."))
		r.ErrorIs(err, dom.ErrCredentialsUnavailable, "field %q", field)
		r.NotContains(err.Error(), "opaque-value")
	}

	t.Log("Replacing the token between two independent provider reads")
	r.NoError(os.WriteFile(config.TokenFile, []byte(replacementToken), credentialFileMode))
	_, err = reader.read(t.Context(), testVaultKey)
	r.NoError(err)
	r.EqualValues(2, requests.Load())

	t.Log("Withdrawing the token must stop new requests")
	r.NoError(os.Remove(config.TokenFile))
	_, err = reader.read(t.Context(), testVaultKey)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), config.TokenFile)
	r.EqualValues(2, requests.Load())
}

type vaultReply struct {
	name   string
	status int
	body   string
}

func TestVaultRejectsInvalidResponses(t *testing.T) {
	cases := []vaultReply{
		{
			name:   "access denied",
			status: http.StatusForbidden,
			body:   kvDenied,
		},
		{
			name:   "backend unavailable",
			status: http.StatusServiceUnavailable,
			body:   kvDenied,
		},
		{
			name:   "soft deleted",
			status: http.StatusOK,
			body:   kvDeleted,
		},
		{
			name:   "past deletion time with nonempty data",
			status: http.StatusOK,
			body:   `{"data":{"data":{"user":"private"},"metadata":{"deletion_time":"2001-01-01T00:00:00Z"}}}`,
		},
		{
			name:   "destroyed with nonempty data",
			status: http.StatusOK,
			body:   `{"data":{"data":{"user":"private"},"metadata":{"destroyed":true}}}`,
		},
		{
			name:   "missing with a body",
			status: http.StatusNotFound,
			body:   kvDocument,
		},
		{
			name:   "redirect with a body",
			status: http.StatusTemporaryRedirect,
			body:   kvDocument,
		},
		{
			name:   "oversized",
			status: http.StatusOK,
			body:   strings.Repeat(" ", maxDocumentBytes) + kvDocument,
		},
		{
			name:   "an invalid data object",
			status: http.StatusOK,
			body:   `{"data":{"data":"private-backend-detail"}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)

			var requests atomic.Int32
			config := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				if tc.status == http.StatusTemporaryRedirect {
					w.Header().Set("Location", "/other")
				}
				w.WriteHeader(tc.status)
				if _, err := io.WriteString(w, tc.body); err != nil && req.Context().Err() == nil {
					t.Errorf("unable to send the test response: %v", err)
				}
			})

			reader, err := newVaultReader(config)
			r.NoError(err)

			_, err = reader.read(t.Context(), testVaultKey)
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
			r.NotContains(err.Error(), testVaultToken)
			r.NotContains(err.Error(), "private")
			r.NotContains(err.Error(), "opaque-value")
			r.NotContains(err.Error(), config.Address)
			r.EqualValues(1, requests.Load(), "an SDK failure must not trigger retries or redirects")
		})
	}
}

func TestVaultScheduledDeletion(t *testing.T) {
	for _, ttl := range []time.Duration{
		time.Hour,
		0,
	} {
		t.Run(ttl.String(), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			deletions := make(chan time.Time, 1)
			var requests atomic.Int32

			config := localVaultConfig(t, func(w http.ResponseWriter, _ *http.Request) {
				var reply scheduledResponse
				version := int(requests.Add(1))
				reply.Data.Metadata.Version = version
				if version == 1 {
					deadline := time.Now().UTC().Add(deletionDelay)
					reply.Data.Metadata.DeletionTime = deadline
					reply.Data.Data.User = "first"
					deletions <- deadline
				} else {
					reply.Data.Data.User = "replacement"
				}

				if err := json.NewEncoder(w).Encode(reply); err != nil {
					t.Errorf("unable to return the scheduled version: %v", err)
				}
			})
			config.CacheTTL = &ttl
			resolver, err := NewResolver(ctx, Providers{companyProvider: config})
			r.NoError(err)

			t.Log("The Proxy access ID deadline must respect the version's scheduled deletion")
			lookup := resolver.Lookup()
			started := time.Now()
			user, err := lookup.Resolve(ctx, scheduledUser)
			r.NoError(err)
			r.Equal("first", user)

			deletion := <-deletions
			deadline, reusable := lookup.CacheDeadline()
			r.Equal(ttl > 0, reusable)
			if reusable {
				r.Equal(deletion, deadline)
			} else {
				r.WithinRange(deadline, started, time.Now())
			}

			t.Log("Reading the replacement after the server's deletion time")
			time.Sleep(time.Until(deletion))
			user, err = resolver.Lookup().Resolve(ctx, scheduledUser)
			r.NoError(err)
			r.Equal("replacement", user)
			r.Equal(int32(2), requests.Load())
		})
	}
}

func TestVaultRequestDeadline(t *testing.T) {
	r := require.New(t)
	config := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
		<-req.Context().Done()
	})
	config.RequestTimeout = 100 * time.Millisecond
	reader, err := newVaultReader(config)
	r.NoError(err)

	t.Log("Checking that a stalled provider cannot block other jobs indefinitely")
	start := time.Now()
	_, err = reader.read(t.Context(), testVaultKey)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.Less(time.Since(start), vaultReadTimeout)
}
