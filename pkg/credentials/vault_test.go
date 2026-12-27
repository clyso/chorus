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
	"bytes"
	"context"
	"encoding/base64"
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

	testTransitReference = "${company:keys/photos:name}"
	testWrappedKey       = "vault:v10:wrapped"
	testWriterToken      = "test-writer"
	testReaderToken      = "test-reader"
	testKeyMetadata      = `{"data":{"name":"photos","type":"aes256-gcm96","derived":false,"supports_encryption":true,"supports_decryption":true,"latest_version":10}}`
	testWriteOnlyKey     = `{"data":{"name":"photos","type":"aes128-gcm96","derived":false,"supports_encryption":true,"supports_decryption":false}}`
	testReadOnlyKey      = `{"data":{"name":"photos","type":"chacha20-poly1305","derived":false,"supports_encryption":false,"supports_decryption":true}}`
	testKeyReply         = `{"data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"vault:v10:wrapped"}}`
	testVersionedReply   = `{"request_id":"generation","data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"vault:v10:wrapped","key_version":10}}`

	kvDocument = `{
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

func transitLookup(t *testing.T, cfg Config) *Lookup {
	t.Helper()
	r := require.New(t)
	resolver, err := NewResolver(t.Context(), Providers{companyProvider: cfg})
	r.NoError(err)
	return resolver.Lookup()
}

func TestTransitKeyRequests(t *testing.T) {
	r := require.New(t)
	cfg := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
		token := req.Header.Get(vaultapi.AuthHeaderName)
		if req.Method == http.MethodGet {
			if req.RequestURI != "/v1/shared/teams/keys/photos" || token != testVaultToken {
				t.Error("expected a metadata read with the creation token")
			}
			_, _ = io.WriteString(w, testKeyMetadata)
			return
		}

		if req.Method != http.MethodPut {
			t.Error("expected a Transit update")
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error("unable to read the Transit request")
			return
		}
		switch req.URL.Path {
		case "/v1/shared/teams/datakey/plaintext/photos":
			if token != testWriterToken || string(body) != `{"bits":256}` {
				t.Error("expected a fresh 256-bit key request from the writer")
			}
			_, _ = io.WriteString(w, testVersionedReply)
		case "/v1/shared/teams/decrypt/photos":
			if token != testReaderToken || string(body) != `{"ciphertext":"vault:v10:wrapped"}` {
				t.Error("expected only the wrapped key from the recovery user")
			}
			_, _ = io.WriteString(w, `{"request_id":"recovery","data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`)
		default:
			t.Error("unexpected Vault operation")
			w.WriteHeader(http.StatusBadRequest)
		}
	})

	origin := cfg.Address
	cfg.Address += "/"
	cfg.CacheTTL = new(time.Minute)
	lookup := transitLookup(t, cfg)
	keys, err := lookup.TransitKey(t.Context(), testTransitReference)
	r.NoError(err)
	r.Equal(origin+"/shared/teams", keys.Mount())
	r.NoError(keys.Validate(t.Context(), TransitOperations{
		Generate: true,
		Unwrap:   true,
	}))

	r.NoError(os.WriteFile(cfg.TokenFile, []byte(testWriterToken), credentialFileMode))
	key, wrapped, err := keys.Generate(t.Context())
	r.NoError(err)
	r.Equal(testWrappedKey, wrapped)
	r.True(bytes.Equal(make([]byte, 32), key))

	r.NoError(os.WriteFile(cfg.TokenFile, []byte(testReaderToken+"\n"), credentialFileMode))
	recovered, err := keys.Unwrap(t.Context(), wrapped)
	r.NoError(err)
	r.True(bytes.Equal(key, recovered))

	r.NoError(os.Remove(cfg.TokenFile))
	_, err = keys.Unwrap(t.Context(), wrapped)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestTransitInvalidResponses(t *testing.T) {
	t.Run("generation response on unwrap", func(t *testing.T) {
		r := require.New(t)
		cfg := localVaultConfig(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, testKeyReply)
		})
		keys, err := transitLookup(t, cfg).TransitKey(t.Context(), testTransitReference)
		r.NoError(err)

		_, wrapped, err := keys.Generate(t.Context())
		r.NoError(err)
		key, err := keys.Unwrap(t.Context(), wrapped)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.Nil(key)
	})

	t.Run("missing data envelope", func(t *testing.T) {
		r := require.New(t)
		cfg := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
			if strings.Contains(req.URL.Path, "/decrypt/") {
				_, _ = io.WriteString(w, `{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`)
				return
			}
			_, _ = io.WriteString(w, `{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"vault:v10:wrapped"}`)
		})
		keys, err := transitLookup(t, cfg).TransitKey(t.Context(), testTransitReference)
		r.NoError(err)
		_, _, err = keys.Generate(t.Context())
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		_, err = keys.Unwrap(t.Context(), testWrappedKey)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	})

	for _, tc := range []vaultReply{
		{
			name:   "access denied",
			status: http.StatusForbidden,
			body:   `{"errors":["private"]}`,
		},
		{
			name:   "missing with body",
			status: http.StatusNotFound,
			body:   testKeyReply,
		},
		{
			name:   "redirect",
			status: http.StatusTemporaryRedirect,
			body:   testKeyReply,
		},
		{
			name:   "empty response",
			status: http.StatusOK,
			body:   `{}`,
		},
		{
			name:   "bad base64",
			status: http.StatusOK,
			body:   `{"data":{"plaintext":"private","ciphertext":"wrapped"}}`,
		},
		{
			name:   "short plaintext",
			status: http.StatusOK,
			body:   `{"data":{"plaintext":"` + base64.StdEncoding.EncodeToString(make([]byte, 31)) + `","ciphertext":"wrapped"}}`,
		},
		{
			name:   "missing ciphertext",
			status: http.StatusOK,
			body:   `{"data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`,
		},
		{
			name:   "invalid key version",
			status: http.StatusOK,
			body:   `{"data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"wrapped","key_version":"private"}}`,
		},
		{
			name:   "batch response",
			status: http.StatusOK,
			body:   `{"data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"wrapped","batch_results":[]}}`,
		},
		{
			name:   "oversized",
			status: http.StatusOK,
			body:   strings.Repeat(" ", maxDocumentBytes) + testKeyReply,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			cfg := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			keys, err := transitLookup(t, cfg).TransitKey(t.Context(), testTransitReference)
			r.NoError(err)
			_, _, err = keys.Generate(t.Context())
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
			r.NotContains(err.Error(), "private")
			r.NotContains(err.Error(), cfg.Address)
			r.NotContains(err.Error(), testVaultToken)
		})
	}
}

type transitMetadataCase struct {
	name    string
	decrypt bool
	body    string
	wantErr error
}

func TestTransitKeyMetadata(t *testing.T) {
	for _, tc := range []transitMetadataCase{
		{
			name: "AES-128 for backup",
			body: testWriteOnlyKey,
		},
		{
			name:    "ChaCha20 for recovery",
			decrypt: true,
			body:    testReadOnlyKey,
		},
		{
			name:    "encryption disabled",
			body:    testReadOnlyKey,
			wantErr: dom.ErrInvalidArg,
		},
		{
			name:    "decryption disabled",
			decrypt: true,
			body:    testWriteOnlyKey,
			wantErr: dom.ErrInvalidArg,
		},
		{
			name:    "derived",
			body:    strings.Replace(testKeyMetadata, `"derived":false`, `"derived":true`, 1),
			wantErr: dom.ErrInvalidArg,
		},
		{
			name:    "signing",
			body:    `{"data":{"name":"photos","type":"ed25519","derived":false,"supports_encryption":false,"supports_decryption":false}}`,
			wantErr: dom.ErrInvalidArg,
		},
		{
			name:    "asymmetric encryption",
			body:    strings.Replace(testKeyMetadata, "aes256-gcm96", "rsa-2048", 1),
			wantErr: dom.ErrInvalidArg,
		},
		{
			name:    "wrong key",
			body:    strings.Replace(testKeyMetadata, "photos", "private", 1),
			wantErr: dom.ErrCredentialsUnavailable,
		},
		{
			name:    "missing name",
			body:    strings.Replace(testKeyMetadata, `"name":"photos",`, "", 1),
			wantErr: dom.ErrCredentialsUnavailable,
		},
		{
			name:    "missing derivation setting",
			body:    strings.Replace(testKeyMetadata, `"derived":false,`, "", 1),
			wantErr: dom.ErrCredentialsUnavailable,
		},
		{
			name:    "KV v2 document",
			body:    `{"data":` + testKeyMetadata + "}",
			wantErr: dom.ErrCredentialsUnavailable,
		},
		{
			name:    "missing data envelope",
			body:    `{"name":"photos","type":"aes256-gcm96","derived":false,"supports_encryption":true}`,
			wantErr: dom.ErrCredentialsUnavailable,
		},
		{
			name:    "malformed metadata",
			body:    `{"data":{"name":"photos","derived":"private"}}`,
			wantErr: dom.ErrCredentialsUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			cfg := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
				if req.Method != http.MethodGet || req.RequestURI != "/v1/shared/teams/keys/photos" {
					t.Error("expected only the selected key's metadata on the configured mount")
				}
				_, _ = io.WriteString(w, tc.body)
			})

			keys, err := transitLookup(t, cfg).TransitKey(t.Context(), testTransitReference)
			r.NoError(err)
			err = keys.Validate(t.Context(), TransitOperations{
				Generate: !tc.decrypt,
				Unwrap:   tc.decrypt,
			})
			r.ErrorIs(err, tc.wantErr)
			if err == nil {
				return
			}
			r.NotContains(err.Error(), "private")
			r.NotContains(err.Error(), cfg.Address)
			r.NotContains(err.Error(), testVaultToken)
		})
	}
}

func TestTransitMetadataReadFailures(t *testing.T) {
	r := require.New(t)
	cfg := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
		switch req.RequestURI {
		case "/v1/shared/teams/keys/photos":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"errors":["private-backend-detail"]}`)
		case "/v1/shared/teams/keys/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, strings.Replace(testKeyMetadata, "photos", "missing", 1))
		case "/v1/shared/teams/datakey/plaintext/photos":
			_, _ = io.WriteString(w, testKeyReply)
		default:
			t.Error("unexpected Vault operation")
		}
	})

	cfg.CacheTTL = new(time.Duration)
	lookup := transitLookup(t, cfg)
	keys, err := lookup.TransitKey(t.Context(), testTransitReference)
	r.NoError(err)
	err = keys.Validate(t.Context(), TransitOperations{Generate: true})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.ErrorContains(err, "403")
	r.NotContains(err.Error(), "private")
	r.NotContains(err.Error(), cfg.Address)
	r.NotContains(err.Error(), testVaultToken)

	t.Log("A 404 must fail even when the response body looks like key metadata")
	missing, err := lookup.TransitKey(t.Context(), "${company:keys/missing}")
	r.NoError(err)
	err = missing.Validate(t.Context(), TransitOperations{Generate: true})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.ErrorContains(err, "404")

	t.Log("An existing job can generate keys with operation-only permissions")
	keys, err = lookup.TransitKey(t.Context(), testTransitReference)
	r.NoError(err)
	_, wrapped, err := keys.Generate(t.Context())
	r.NoError(err)
	r.Equal(testWrappedKey, wrapped)
}

func TestTransitConfiguration(t *testing.T) {
	r := require.New(t)
	cfg := localVaultConfig(t, func(http.ResponseWriter, *http.Request) {
		t.Error("unexpected request")
	})
	lookup := transitLookup(t, cfg)
	keys, err := lookup.TransitKey(t.Context(), testTransitReference)
	r.NoError(err)

	_, err = keys.Unwrap(t.Context(), "\xff")
	r.ErrorIs(err, dom.ErrInvalidArg)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = lookup.TransitKey(ctx, testTransitReference)
	r.ErrorIs(err, context.Canceled)
	r.ErrorIs(keys.Validate(ctx, TransitOperations{Generate: true}), context.Canceled)
	_, _, err = keys.Generate(ctx)
	r.ErrorIs(err, context.Canceled)

	cfg.Mount = "team/%2Fmount"
	_, err = transitLookup(t, cfg).TransitKey(t.Context(), testTransitReference)
	r.ErrorIs(err, dom.ErrInvalidStorageConfig)
}
