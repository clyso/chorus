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

package vault

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	vaultapi "github.com/openbao/openbao/api/v2"
	"github.com/stretchr/testify/require"
)

const (
	malformedRedirectLocation = "https://redirect.example.test/provider-secret-sentinel%zz"
	testDeletionTime          = "2000-01-01T00:00:00.123456789Z"
	testDestroyedVersion      = 7
	gzipTrailerSize           = 8
	testWrittenVersion        = testReadVersion + 1
)

const (
	testPrivateFileMode             = 0o600
	testReaderToken                 = "synthetic-reader-token"
	testCredentialSecret            = "synthetic-secret"
	testResponseMarker              = "provider-secret-sentinel"
	testCASConflict                 = "check-and-set parameter did not match the current version"
	testOrigin                      = "https://vault.example.test"
	testReadVersion           int64 = 3
	testRequestTimeout              = time.Second
	testHandshakeTimeout            = 150 * time.Millisecond
	testServerReadLimit             = 2 * time.Second
	testCloseTimeout                = 3 * time.Second
	testBlockedRequestTimeout       = 100 * time.Millisecond
	testFIFOTimeout                 = time.Second
	testRequestBuffer               = 4 // Leave room to detect unexpected retries.
)

type kvTestCredential struct {
	AccessKeyID     string `json:"accessKeyID"`
	SecretAccessKey string `json:"secretAccessKey"`
}

var kvTestPair = kvTestCredential{
	AccessKeyID:     "synthetic-key",
	SecretAccessKey: testCredentialSecret,
}

type kvTestMetadata struct {
	Version      int64  `json:"version"`
	Destroyed    bool   `json:"destroyed"`
	DeletionTime string `json:"deletion_time"`
}

type kvTestRecord struct {
	Data     *kvTestCredential `json:"data"`
	Metadata kvTestMetadata    `json:"metadata"`
}

type kvTestKeys struct {
	Keys []string `json:"keys"`
}

type kvTestVersion struct {
	Version int64 `json:"version"`
}

type kvTestEnvelope[T any] struct {
	Data   T        `json:"data"`
	Errors []string `json:"errors,omitzero"`
}

type kvTestErrorResponse struct {
	RequestID string   `json:"request_id,omitzero"`
	Errors    []string `json:"errors"`
}

type kvTestRequest struct {
	method string
	path   string
	token  string
}

type kvLocation struct {
	mount string
	path  string
}

type kvTLSSettings struct {
	address string
	caFile  string
}

type kvResponseCase struct {
	name   string
	status int
	body   string
	want   error
}

func encodeKVTestJSON[T any](t *testing.T, value T) string {
	t.Helper()
	r := require.New(t)

	raw, err := jsonv2.Marshal(value)
	r.NoError(err)

	return string(raw)
}

func kvDataBody[T any](t *testing.T, data T) string {
	t.Helper()

	return encodeKVTestJSON(t, kvTestEnvelope[T]{Data: data})
}

func kvReadBody(t *testing.T, deletionTime string) string {
	t.Helper()

	return kvDataBody(t, kvTestRecord{
		Data: &kvTestPair,
		Metadata: kvTestMetadata{
			Version:      testReadVersion,
			DeletionTime: deletionTime,
		},
	})
}

func kvErrorBody(t *testing.T, messages ...string) string {
	t.Helper()

	return encodeKVTestJSON(t, kvTestErrorResponse{Errors: messages})
}

func writeKVTestBody(t *testing.T, w http.ResponseWriter, body string) {
	t.Helper()

	if _, err := io.WriteString(w, body); err != nil {
		t.Errorf("unable to write Vault response: %v", err)
	}
}

func requireMaskedKVError(t *testing.T, err error) {
	t.Helper()
	r := require.New(t)

	r.Error(err)
	for _, private := range []string{
		testResponseMarker,
		testReaderToken,
		testCredentialSecret,
	} {
		r.False(strings.Contains(err.Error(), private), "Vault error exposed a token or response value")
	}
}

func requireFIFORejection(t *testing.T, read func(string) error, want string) {
	t.Helper()
	r := require.New(t)

	mkfifo, err := exec.LookPath("mkfifo")
	if err != nil {
		t.Skip("mkfifo unavailable")
	}

	path := filepath.Join(t.TempDir(), "fifo")
	r.NoError(exec.CommandContext(t.Context(), mkfifo, path).Run())

	done := make(chan error, 1)
	go func() { done <- read(path) }()

	select {
	case err := <-done:
		r.ErrorContains(err, want)
	case <-time.After(testFIFOTimeout):
		// Unblock a regressed reader before reporting the failure.
		writer, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		r.NoError(err, "unable to release the blocked FIFO reader")
		r.NoError(writer.Close())
		t.Fatal("reading from a FIFO blocked with no writer")
	}
}

func TestVaultClientUsesOnlyConfiguredIdentity(t *testing.T) {
	r := require.New(t)

	t.Log("configure conflicting shell settings for both CLIs")
	for _, prefix := range []string{
		vaultapi.OpenBaoEnvPrefix,
		vaultapi.UpstreamEnvPrefix,
	} {
		t.Setenv(prefix+"AGENT_ADDR", "https://127.0.0.1:1")
		t.Setenv(prefix+"TOKEN", "different-token")
		t.Setenv(prefix+"NAMESPACE", "different-namespace")
		t.Setenv(prefix+"WRAP_TTL", "1m")
		t.Setenv(prefix+"MAX_RETRIES", "invalid")
	}

	body := kvReadBody(t, "")
	headers := make(chan http.Header, testRequestBuffer)
	server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
		headers <- req.Header.Clone()
		writeKVTestBody(t, w, body)
	})

	t.Log("verify the SDK contacts the configured server with the file token and no CLI overrides")
	client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
	r.NoError(err)

	_, _, err = client.Read(t.Context(), "kv", "path")
	r.NoError(err)
	r.Len(headers, 1)

	request := <-headers
	r.Equal("true", request.Get(vaultapi.RequestHeaderName))
	r.True(request.Get(vaultapi.AuthHeaderName) == testReaderToken, "expected the configured token")
	r.Empty(request.Get(vaultapi.NamespaceHeaderName))
	r.Empty(request.Get(vaultapi.WrapTTLHeaderName))
}

// A read selects the latest revision and reopens the token file, including after a rename.
func TestVaultKVRead(t *testing.T) {
	t.Run("readsLatestAndReloadsToken", func(t *testing.T) {
		r := require.New(t)

		response := kvReadBody(t, "")
		requests := make(chan kvTestRequest, testRequestBuffer)
		server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
			requests <- kvTestRequest{
				method: req.Method,
				path:   req.URL.RequestURI(),
				token:  req.Header.Get("X-Vault-Token"),
			}

			writeKVTestBody(t, w, response)
		})

		address, err := url.JoinPath(server.URL, "/")
		r.NoError(err)

		client, err := NewKVClient(address, caFile, tokenFile, testRequestTimeout)
		r.NoError(err)

		for i, wantToken := range []string{
			testReaderToken,
			"replacement-token",
		} {
			t.Logf("replace the token file before read %d", i+1)
			replacement := filepath.Join(filepath.Dir(tokenFile), "token.new")
			r.NoError(os.WriteFile(replacement, []byte(wantToken+"\n"), testPrivateFileMode))
			r.NoError(os.Rename(replacement, tokenFile))

			version, doc, err := client.Read(t.Context(), "kv store", "credentials/region #1")
			r.NoError(err)
			r.Equal(testReadVersion, version)
			r.True(string(doc) == encodeKVTestJSON(t, kvTestPair), "expected the original credential document")

			r.Len(requests, 1, "each read sends one request with the current token")
			req := <-requests
			r.Equal(http.MethodGet, req.method)
			r.Equal("/v1/kv%20store/data/credentials/region%20%231", req.path)
			r.True(req.token == wantToken, "GET must use the current token file")
		}
	})

	t.Run("validatesOriginAndLocation", func(t *testing.T) {
		r := require.New(t)

		t.Log("reject non-HTTPS origins, embedded credentials and path or query components")
		for _, address := range []string{
			"http://vault.test",
			"https://",
			"https://user:password@vault.test",
			"https://vault.test/v1",
			"https://vault.test//",
			"https://vault.test/%2F",
			"https://vault.test?",
			"https://vault.test#",
		} {
			_, err := NewKVClient(address, "", "/mounted/token", testRequestTimeout)
			r.Error(err)
			r.False(strings.Contains(err.Error(), address), "invalid Vault address leaked into an error")
		}

		t.Log("check segment boundaries before escaping mount and path")
		client := readerWithTransport(t, func(*http.Request) (*http.Response, error) {
			t.Error("an invalid Vault location reached the transport")
			return nil, errLocation
		})

		for _, location := range []kvLocation{
			{
				mount: "",
				path:  "some/path",
			},
			{
				mount: "a/b",
				path:  "one",
			},
			{
				mount: "kv",
				path:  "",
			},
			{
				mount: "kv",
				path:  "/one",
			},
			{
				mount: "kv",
				path:  "one/",
			},
			{
				mount: "kv",
				path:  "one//two",
			},
			{
				mount: "kv",
				path:  "./one",
			},
			{
				mount: "kv",
				path:  "../one",
			},
			{
				mount: "kv",
				path:  "a\\b",
			},
			{
				mount: "kv",
				path:  "a%2fb",
			},
			{
				mount: "kv+",
				path:  "one",
			},
			{
				mount: "kv",
				path:  "one/*",
			},
			{
				mount: "kv",
				path:  "one/{alias}",
			},
			{
				mount: "kv",
				path:  "one/\t",
			},
		} {
			_, _, err := client.Read(t.Context(), location.mount, location.path)
			r.ErrorIs(err, errLocation, "read mount %q, path %q", location.mount, location.path)

			_, err = client.List(t.Context(), location.mount, location.path)
			r.ErrorIs(err, errLocation, "list mount %q, path %q", location.mount, location.path)

			_, err = client.Write(t.Context(), location.mount, location.path, json.RawMessage(`{}`), 0)
			r.ErrorIs(err, errLocation, "write mount %q, path %q", location.mount, location.path)
		}

		_, err := client.clientFor("some mount", "credentials/region #1")
		r.NoError(err)
	})

	t.Run("escapesReservedPathCharacters", func(t *testing.T) {
		r := require.New(t)

		response := kvReadBody(t, "")
		requests := make(chan string, testRequestBuffer)
		server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
			requests <- req.RequestURI
			writeKVTestBody(t, w, response)
		})

		client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
		r.NoError(err)

		_, _, err = client.Read(t.Context(), "kv?store", "team;one/north,east/ü #1")
		r.NoError(err)
		r.Len(requests, 1)
		r.Equal("/v1/kv%3Fstore/data/team%3Bone/north%2Ceast/%C3%BC%20%231", <-requests)
	})

	t.Run("requiresTrustAndHostname", func(t *testing.T) {
		r := require.New(t)

		t.Log("reject an untrusted CA and a mismatched hostname during the TLS handshake")
		response := kvReadBody(t, "")
		var count atomic.Int32
		server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
			count.Add(1)
			writeKVTestBody(t, w, response)
		})

		mismatchedHost, err := url.Parse(server.URL)
		r.NoError(err)
		mismatchedHost.Host = net.JoinHostPort("localhost", mismatchedHost.Port())

		for _, settings := range []kvTLSSettings{
			{
				address: server.URL,
				caFile:  "",
			},
			{
				address: mismatchedHost.String(),
				caFile:  caFile,
			},
		} {
			client, err := NewKVClient(settings.address, settings.caFile, tokenFile, testRequestTimeout)
			r.NoError(err)

			_, _, err = client.Read(t.Context(), "kv", "path")
			r.ErrorIs(err, ErrTemporary)
			r.NotContains(err.Error(), settings.address)
		}

		r.Zero(count.Load(), "the TLS handshake must fail before any HTTP request")
	})

	t.Run("boundsCAFile", func(t *testing.T) {
		r := require.New(t)

		server, caFile, tokenFile := newVaultTLSServer(t, func(http.ResponseWriter, *http.Request) {})

		certificate, err := os.ReadFile(caFile)
		r.NoError(err)
		certificate = append(certificate, strings.Repeat(" ", maxCAFileBytes)...)
		r.NoError(os.WriteFile(caFile, certificate, testPrivateFileMode))

		_, err = NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
		r.ErrorContains(err, "Vault CA file")
		r.NotContains(err.Error(), caFile)
	})

	t.Run("rejectsCAFIFO", func(t *testing.T) {
		requireFIFORejection(t, func(path string) error {
			_, err := NewKVClient("https://127.0.0.1", path, "token", testRequestTimeout)
			return err
		}, "Vault CA file")
	})

	t.Run("rejectsRedirect", func(t *testing.T) {
		r := require.New(t)

		t.Log("refuse the redirect before the second server can receive a token")
		var count atomic.Int32
		sink := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { count.Add(1) }))
		t.Cleanup(sink.Close)

		server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
			http.Redirect(w, req, sink.URL, http.StatusTemporaryRedirect)
		})

		client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
		r.NoError(err)

		_, _, err = client.Read(t.Context(), "kv", "path")
		r.Error(err)
		r.NotErrorIs(err, ErrTemporary)
		r.NotContains(err.Error(), sink.URL)
		r.Zero(count.Load())
	})

	t.Run("rejectsMalformedRedirect", func(t *testing.T) {
		r := require.New(t)

		requests := 0
		client := readerWithTransport(t, func(req *http.Request) (*http.Response, error) {
			requests++

			return &http.Response{
				StatusCode: http.StatusTemporaryRedirect,
				Header:     http.Header{"Location": {malformedRedirectLocation}},
				Body:       http.NoBody,
				Request:    req,
			}, nil
		})

		version, doc, err := client.Read(t.Context(), "kv", "path")
		requireMaskedKVError(t, err)
		r.ErrorIs(err, errRejected)
		r.NotErrorIs(err, ErrTemporary)
		r.Zero(version)
		r.Empty(doc)
		r.Equal(1, requests)
	})

	t.Run("rejectsInvalidUTF8Envelope", func(t *testing.T) {
		r := require.New(t)

		body := strings.Replace(kvReadBody(t, ""), `"metadata":{`, `"metadata":{"custom_metadata":{"note":"`+"\xff"+`"},`, 1)
		client := readerWithResponse(t, http.StatusOK, body)

		version, doc, err := client.Read(t.Context(), "kv", "path")
		r.ErrorIs(err, errResponse)
		r.EqualError(err, errResponse.Error(), "the decoder must not include response details")
		r.Zero(version)
		r.Empty(doc)
	})

	t.Run("allowsOmittedLivenessMetadata", func(t *testing.T) {
		r := require.New(t)

		client := readerWithResponse(t, http.StatusOK, `{"data":{"data":{},"metadata":{"version":3}}}`)

		version, doc, err := client.Read(t.Context(), "kv", "path")
		r.NoError(err)
		r.Equal(testReadVersion, version)
		r.JSONEq(`{}`, string(doc))
	})

	t.Run("allowsDistinctExtensionNames", func(t *testing.T) {
		r := require.New(t)

		// Case variants are ambiguous. A different separator or a name used
		// at a different level is an unrelated extension.
		body := `{"request_id":"id","data":{"version":"extra","data":{},"metadata":{"version":3,"deletionTime":"unused","custom_metadata":{"note":"ok"}}}}`
		client := readerWithResponse(t, http.StatusOK, body)

		version, doc, err := client.Read(t.Context(), "kv", "path")
		r.NoError(err)
		r.Equal(testReadVersion, version)
		r.JSONEq(`{}`, string(doc))
	})

	t.Run("interruptedNotFoundResponse", func(t *testing.T) {
		r := require.New(t)

		t.Log("truncate a 404 reply after an otherwise valid empty error list")
		client := readerWithTruncated404(t)

		version, doc, err := client.Read(t.Context(), "kv", "path")
		r.ErrorIs(err, ErrTemporary)
		r.ErrorContains(err, "HTTP 404")
		r.Zero(version)
		r.Nil(doc)
	})

	t.Run("rejectsUnpairedUnicodeSurrogate", func(t *testing.T) {
		r := require.New(t)

		client := readerWithResponse(t, http.StatusOK, `{"data":{"data":{},"metadata":{"version":3}},"warnings":["\uD800"]}`)

		_, _, err := client.Read(t.Context(), "kv", "path")
		r.ErrorIs(err, errResponse)
	})

	t.Run("boundsAndValidatesToken", func(t *testing.T) {
		r := require.New(t)

		var count atomic.Int32
		server, caFile, tokenFile := newVaultTLSServer(t, func(http.ResponseWriter, *http.Request) { count.Add(1) })

		client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
		r.NoError(err)

		t.Log("reject empty, multiline and oversized tokens before sending any request")
		for _, value := range []string{
			"",
			"one\ntwo",
			strings.Repeat("x", maxTokenBytes+1),
		} {
			r.NoError(os.WriteFile(tokenFile, []byte(value), testPrivateFileMode))

			_, _, err = client.Read(t.Context(), "kv", "path")
			r.Error(err)
			r.NotErrorIs(err, ErrTemporary)
			r.NotContains(err.Error(), tokenFile)
		}

		t.Log("remove the token file before the next request")
		r.NoError(os.Remove(tokenFile))

		_, _, err = client.Read(t.Context(), "kv", "path")
		r.Error(err)
		r.NotErrorIs(err, ErrTemporary)
		r.NotContains(err.Error(), tokenFile)
		r.Zero(count.Load())
	})

	t.Run("rejectsTokenFIFO", func(t *testing.T) {
		requireFIFORejection(t, func(path string) error {
			_, err := readToken(path)
			return err
		}, errToken.Error())
	})

	t.Run("readsTokenSymlink", func(t *testing.T) {
		r := require.New(t)

		dir := t.TempDir()
		file := filepath.Join(dir, "current")
		link := filepath.Join(dir, "token")

		r.NoError(os.WriteFile(file, []byte(testReaderToken+"\n"), testPrivateFileMode))
		if err := os.Symlink(file, link); err != nil {
			if runtime.GOOS == "windows" {
				t.Skip("creating symlinks requires host support")
			}
			r.NoError(err)
		}

		token, err := readToken(link)
		r.NoError(err)
		r.True(testReaderToken == token, "the symlink must resolve to the token without its trailing newline")
	})

	t.Log("classify read failures without exposing the token or response body")
	for _, tt := range []kvResponseCase{
		{
			name:   "unauthorized",
			status: http.StatusUnauthorized,
			body:   testResponseMarker,
			want:   ErrDenied,
		},
		{
			name:   "forbidden",
			status: http.StatusForbidden,
			body:   testResponseMarker,
			want:   ErrDenied,
		},
		{
			name:   "missing",
			status: http.StatusNotFound,
			body:   kvErrorBody(t),
			want:   ErrMissing,
		},
		{
			name:   "deleted",
			status: http.StatusNotFound,
			body:   `{"data":{"data":null,"metadata":{"version":3,"deletion_time":"now"}}}`,
			want:   errRejected,
		},
		{
			name:   "unexpected",
			status: http.StatusCreated,
			body:   kvReadBody(t, ""),
			want:   errRejected,
		},
		{
			name:   "rateLimited",
			status: http.StatusTooManyRequests,
			body:   testResponseMarker,
			want:   ErrTemporary,
		},
		{
			name:   "serverError",
			status: http.StatusServiceUnavailable,
			body:   testResponseMarker,
			want:   ErrTemporary,
		},
		{
			name:   "oversized",
			status: http.StatusOK,
			body:   kvReadBody(t, "") + strings.Repeat(" ", maxResponseBytes),
			want:   errResponse,
		},
		{
			name:   "malformed",
			status: http.StatusOK,
			body:   testResponseMarker,
			want:   errResponse,
		},
		{
			name:   "noVersion",
			status: http.StatusOK,
			body:   `{"data":{"data":{},"metadata":{"version":0}}}`,
			want:   errResponse,
		},
		{
			name:   "noDocument",
			status: http.StatusOK,
			body:   `{"data":{"data":null,"metadata":{"version":3}}}`,
			want:   errResponse,
		},
		{
			name:   "nonObjectDocument",
			status: http.StatusOK,
			body:   `{"data":{"data":[],"metadata":{"version":3}}}`,
			want:   errResponse,
		},
		{
			name:   "destroyed",
			status: http.StatusOK,
			body:   `{"data":{"data":{},"metadata":{"version":3,"destroyed":true}}}`,
			want:   errResponse,
		},
		{
			name:   "softDeleted",
			status: http.StatusOK,
			body:   `{"data":{"data":{},"metadata":{"version":3,"deletion_time":"now"}}}`,
			want:   errResponse,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
				w.WriteHeader(tt.status)
				writeKVTestBody(t, w, tt.body)
			})

			client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
			r.NoError(err)

			version, doc, err := client.Read(t.Context(), "kv", "path")
			requireMaskedKVError(t, err)
			r.ErrorIs(err, tt.want)
			if tt.status != http.StatusOK {
				r.ErrorContains(err, fmt.Sprintf("HTTP %d", tt.status))
			}

			r.Zero(version)
			r.Empty(doc)
		})
	}

	t.Run("closesTimedOutTLSHandshake", func(t *testing.T) {
		r := require.New(t)

		listener, err := net.Listen("tcp", "127.0.0.1:0")
		r.NoError(err)
		t.Cleanup(func() { r.NoError(listener.Close()) })

		done := make(chan error, 1)
		go func() {
			conn, err := listener.Accept()
			if err != nil {
				done <- err
				return
			}
			defer func() {
				if err := conn.Close(); err != nil {
					t.Errorf("unable to close stalled TLS connection: %v", err)
				}
			}()

			if err := conn.SetReadDeadline(time.Now().Add(testServerReadLimit)); err != nil {
				done <- err
				return
			}

			_, err = io.Copy(io.Discard, conn)
			done <- err
		}()

		tokenFile := filepath.Join(t.TempDir(), "token")
		r.NoError(os.WriteFile(tokenFile, []byte(testReaderToken), testPrivateFileMode))

		origin := url.URL{
			Scheme: "https",
			Host:   listener.Addr().String(),
		}
		client, err := NewKVClient(origin.String(), "", tokenFile, testHandshakeTimeout)
		r.NoError(err)

		t.Log("leave the handshake unfinished until the client times out")
		_, _, err = client.Read(t.Context(), "kv", "path")
		r.ErrorIs(err, ErrTemporary)

		select {
		case err := <-done:
			r.NoError(err, "the client must close the stalled TLS connection after the configured timeout")
		case <-time.After(testCloseTimeout):
			t.Fatal("TLS connection remained open")
		}
	})

	t.Run("respectsRequestDeadlineAndCancellation", func(t *testing.T) {
		r := require.New(t)

		server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/v1/kv/data/canceled" {
				t.Error("the server received a read canceled before dispatch")
			}
			<-req.Context().Done()
		})

		client, err := NewKVClient(server.URL, caFile, tokenFile, testBlockedRequestTimeout)
		r.NoError(err)

		t.Log("let the client deadline interrupt a blocked request")
		_, _, err = client.Read(t.Context(), "kv", "path")
		r.ErrorIs(err, ErrTemporary)

		t.Log("repeat the request with an already canceled context")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, _, err = client.Read(ctx, "kv", "canceled")
		r.ErrorIs(err, ErrTemporary)
	})

	t.Run("canceledDuringRoundTrip", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := require.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			// Both interruption and timeout become ErrTemporary at the KV boundary.
			var requestErr error
			client := readerWithTransport(t, func(req *http.Request) (*http.Response, error) {
				r.Equal(http.MethodGet, req.Method)
				r.NoError(req.Context().Err(), "the request must be live before the caller cancels")

				deadline, ok := req.Context().Deadline()
				r.True(ok, "the client must bound the GET even when its caller has no deadline")
				r.Equal(testRequestTimeout, time.Until(deadline))

				cancel()
				<-req.Context().Done()
				requestErr = req.Context().Err()
				return nil, requestErr
			})

			t.Log("check the GET deadline and cancel its caller while the request is in flight")
			_, _, err := client.Read(ctx, "kv", "path")
			r.ErrorIs(requestErr, context.Canceled)
			r.ErrorIs(err, ErrTemporary)
		})
	})
}

type kvInvalidEnvelope struct {
	name string
	body string
}

func TestVaultKVReadRejectsDuplicateEnvelopeFields(t *testing.T) {
	r := require.New(t)

	client := readerWithResponse(t, http.StatusOK, kvReadBody(t, ""))

	version, doc, err := client.Read(t.Context(), "kv", "path")
	r.NoError(err)
	r.Equal(testReadVersion, version)
	r.True(string(doc) == encodeKVTestJSON(t, kvTestPair), "expected the original credential document")

	// A serializer would eliminate the duplicate members under test.
	t.Log("reject duplicate fields at every level of an otherwise valid response")
	for _, tt := range []kvInvalidEnvelope{
		{
			name: "destroyed",
			body: `{"data":{"data":{},"metadata":{"version":3,"destroyed":true,"destroyed":false}}}`,
		},
		{
			name: "caseFoldedDestroyed",
			body: `{"data":{"data":{},"metadata":{"version":3,"Destroyed":true,"destroyed":false}}}`,
		},
		{
			name: "caseFoldedOptionalField",
			body: `{"data":{"data":{},"metadata":{"version":3,"Destroyed":true}}}`,
		},
		{
			name: "caseFoldedOuterData",
			body: `{"DATA":null,"data":{"data":{},"metadata":{"version":3}}}`,
		},
		{
			name: "caseFoldedMetadata",
			body: `{"data":{"data":{},"Metadata":null,"metadata":{"version":3}}}`,
		},
		{
			name: "duplicateUnknownField",
			body: `{"data":{"data":{},"metadata":{"version":3,"custom_metadata":{"note":0,"note":1}}}}`,
		},
		{
			name: "deletionTime",
			body: `{"data":{"data":{},"metadata":{"version":3,"deletion_time":"now","deletion_time":""}}}`,
		},
		{
			name: "version",
			body: `{"data":{"data":{},"metadata":{"version":2,"version":3}}}`,
		},
		{
			name: "outerData",
			body: `{"data":{"metadata":{"destroyed":true}},"data":{"data":{},"metadata":{"version":3,"destroyed":false}}}`,
		},
		{
			name: "metadata",
			body: `{"data":{"data":{},"metadata":{"destroyed":true},"metadata":{"version":3,"destroyed":false}}}`,
		},
		{
			name: "document",
			body: `{"data":{"data":null,"data":{},"metadata":{"version":3}}}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			client := readerWithResponse(t, http.StatusOK, tt.body)

			version, doc, err := client.Read(t.Context(), "kv", "path")
			r.ErrorIs(err, errResponse)
			r.EqualError(err, errResponse.Error(), "the decoder must not include response details")
			r.Zero(version)
			r.Empty(doc)
		})
	}
}

// An omitted flag can use the backend default. Explicit null leaves the record's state unknown.
func TestVaultKVReadRejectsNullLivenessMetadata(t *testing.T) {
	t.Log("distinguish explicit null from omitted liveness fields")
	for _, tt := range []kvInvalidEnvelope{
		{
			name: "destroyed",
			body: `{"data":{"data":{},"metadata":{"version":3,"destroyed":null,"deletion_time":""}}}`,
		},
		{
			name: "deletionTime",
			body: `{"data":{"data":{},"metadata":{"version":3,"destroyed":false,"deletion_time":null}}}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			client := readerWithResponse(t, http.StatusOK, tt.body)

			version, doc, err := client.Read(t.Context(), "kv", "path")
			r.ErrorIs(err, errResponse)
			r.EqualError(err, errResponse.Error(), "the decoder must not include response details")
			r.Zero(version)
			r.Empty(doc)
		})
	}
}

type kvDeletionCase struct {
	name         string
	deletionTime string
	live         bool
}

func TestVaultKVReadScheduledDeletion(t *testing.T) {
	t.Log("keep a scheduled deletion readable only until its deadline")
	now := time.Now().UTC()
	for _, tt := range []kvDeletionCase{
		{
			name:         "future",
			deletionTime: now.Add(time.Hour).Format(time.RFC3339Nano),
			live:         true,
		},
		{
			name:         "elapsed",
			deletionTime: now.Add(-time.Hour).Format(time.RFC3339Nano),
			live:         false,
		},
		{
			name:         "malformed",
			deletionTime: "synthetic-invalid-timestamp",
			live:         false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			body := kvReadBody(t, tt.deletionTime)
			client := readerWithResponse(t, http.StatusOK, body)

			version, doc, err := client.Read(t.Context(), "kv", "path")
			if tt.live {
				r.NoError(err, "the version is still live before its scheduled deletion")
				r.Equal(testReadVersion, version)
				r.True(string(doc) == encodeKVTestJSON(t, kvTestPair), "expected the original credential document")
				return
			}

			r.ErrorIs(err, errResponse)
			r.EqualError(err, errResponse.Error(), "the decoder must not include response details")
			r.Zero(version)
			r.Empty(doc)
		})
	}
}

type kvMissingEntryCase struct {
	name    string
	body    string
	version int64
	want    error
}

// Only a verified tombstone establishes a revision that a subsequent conditional write can use.
func TestVaultKVReadUsesValidatedVersionFromMissingEntry(t *testing.T) {
	t.Log("accept a missing record only with empty errors or a verifiable deletion")
	deleted := kvTestRecord{
		Metadata: kvTestMetadata{
			Version:      testReadVersion,
			DeletionTime: testDeletionTime,
		},
	}
	softDeleted := kvDataBody(t, deleted)

	destroyed := kvTestRecord{
		Metadata: kvTestMetadata{
			Version:   testDestroyedVersion,
			Destroyed: true,
		},
	}

	live := kvTestRecord{Metadata: kvTestMetadata{Version: testDestroyedVersion}}

	scheduled := deleted
	scheduled.Metadata.DeletionTime = time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)

	withDocument := deleted
	withDocument.Data = &kvTestCredential{
		AccessKeyID:     "synthetic-key",
		SecretAccessKey: testCredentialSecret,
	}

	zeroVersion := deleted
	zeroVersion.Metadata.Version = 0

	invalidTime := deleted
	invalidTime.Metadata.DeletionTime = testResponseMarker

	contradictory := kvTestEnvelope[kvTestRecord]{
		Data:   deleted,
		Errors: []string{testResponseMarker},
	}

	for _, tt := range []kvMissingEntryCase{
		{
			name:    "softDeleted",
			body:    softDeleted,
			version: testReadVersion,
			want:    ErrMissing,
		},
		{
			name:    "destroyed",
			body:    kvDataBody(t, destroyed),
			version: testDestroyedVersion,
			want:    ErrMissing,
		},
		{
			name:    "neverWritten",
			body:    kvErrorBody(t),
			version: 0,
			want:    ErrMissing,
		},
		{
			name:    "nullErrorsWithTombstone",
			body:    `{"errors":null,"data":{"data":null,"metadata":{"version":3,"destroyed":true}}}`,
			version: testReadVersion,
			want:    ErrMissing,
		},
		{
			name:    "caseFoldedData",
			body:    `{"Data":null,"errors":[]}`,
			version: 0,
			want:    errRejected,
		},
		{
			name:    "explicitlyMissing",
			body:    `{"data":null,"errors":[]}`,
			version: 0,
			want:    ErrMissing,
		},
		{
			name:    "unsupported",
			body:    kvErrorBody(t, "unsupported path "+testResponseMarker),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "bareNotFound",
			body:    "",
			version: 0,
			want:    errRejected,
		},
		{
			name:    "nullErrors",
			body:    `{"errors":null}`,
			version: 0,
			want:    errRejected,
		},
		{
			name:    "live",
			body:    kvDataBody(t, live),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "scheduled",
			body:    kvDataBody(t, scheduled),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "documentPresent",
			body:    kvDataBody(t, withDocument),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "missingDocument",
			body:    `{"data":{"metadata":{"version":7,"destroyed":true}}}`,
			version: 0,
			want:    errRejected,
		},
		{
			name:    "duplicateVersion",
			body:    strings.Replace(softDeleted, `"version":3`, `"version":3,"version":8`, 1),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "caseFoldedVersion",
			body:    strings.Replace(softDeleted, `"version":3`, `"version":3,"Version":8`, 1),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "zeroVersion",
			body:    kvDataBody(t, zeroVersion),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "invalidLiveness",
			body:    kvDataBody(t, invalidTime),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "contradictoryTombstone",
			body:    encodeKVTestJSON(t, contradictory),
			version: 0,
			want:    errRejected,
		},
		{
			name:    "malformedTombstoneWithEmptyErrors",
			body:    `{"errors":[],"data":{"data":null,"metadata":{}}}`,
			version: 0,
			want:    errRejected,
		},
		{
			name:    "oversized",
			body:    softDeleted + strings.Repeat(" ", maxResponseBytes),
			version: 0,
			want:    errRejected,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			client := readerWithResponse(t, http.StatusNotFound, tt.body)

			version, doc, err := client.Read(t.Context(), "kv", "path")
			requireMaskedKVError(t, err)
			r.ErrorIs(err, tt.want)
			r.ErrorContains(err, "HTTP 404")
			r.Equal(tt.version, version)
			r.True(doc == nil, "a missing or invalid record returned a document")
		})
	}
}

type kvCompressedResponseCase struct {
	name string
	body []byte
	want error
}

func TestVaultKVReadClassifiesCompressedResponse(t *testing.T) {
	r := require.New(t)

	compress := func(body string) []byte {
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		_, err := io.WriteString(writer, body)
		r.NoError(err)
		r.NoError(writer.Close())

		return compressed.Bytes()
	}

	valid := compress(kvReadBody(t, ""))

	badHeader := bytes.Clone(valid)
	badHeader[0] = 0

	// The gzip trailer starts with the CRC32. Flip one bit without changing the payload.
	badChecksum := bytes.Clone(valid)
	badChecksum[len(badChecksum)-gzipTrailerSize] ^= 0x80

	oversized := compress(strings.Repeat("x", maxResponseBytes+1))

	t.Log("distinguish truncated transfers from corrupt or oversized gzip data")
	for _, tt := range []kvCompressedResponseCase{
		{
			name: "valid",
			body: valid,
			want: nil,
		},
		{
			name: "badHeader",
			body: badHeader,
			want: errResponse,
		},
		{
			name: "badChecksum",
			body: badChecksum,
			want: errResponse,
		},
		{
			name: "truncated",
			body: valid[:len(valid)-1],
			want: ErrTemporary,
		},
		{
			name: "oversizedAndTruncated",
			body: oversized[:len(oversized)-1],
			want: errResponse,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
				if req.Header.Get("Accept-Encoding") != "gzip" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				w.Header().Set("Content-Encoding", "gzip")
				if _, err := w.Write(tt.body); err != nil {
					t.Errorf("unable to write compressed Vault response: %v", err)
				}
			})

			client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
			r.NoError(err)

			version, doc, err := client.Read(t.Context(), "kv", "path")
			if tt.want != nil {
				r.ErrorIs(err, tt.want)
				r.Zero(version)
				r.Empty(doc)
				return
			}

			r.NoError(err)
			r.Equal(testReadVersion, version)
			r.True(string(doc) == encodeKVTestJSON(t, kvTestPair), "expected the original credential document")
		})
	}
}

// An interrupted list must not be interpreted as revoking every alias under the prefix.
func TestVaultKVList(t *testing.T) {
	t.Run("interruptedNotFoundResponse", func(t *testing.T) {
		r := require.New(t)

		t.Log("truncate a 404 reply after an otherwise valid empty error list")
		client := readerWithTruncated404(t)

		keys, err := client.List(t.Context(), "kv", "credentials")
		r.ErrorIs(err, ErrTemporary)
		r.ErrorContains(err, "HTTP 404")
		r.Empty(keys)
	})

	t.Run("listsOneMetadataPrefix", func(t *testing.T) {
		r := require.New(t)

		t.Log("list the escaped metadata prefix and keep directory names intact")
		response := kvDataBody(t, kvTestKeys{
			Keys: []string{
				"alias",
				"directory/",
			},
		})

		requests := make(chan kvTestRequest, testRequestBuffer)
		server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
			requests <- kvTestRequest{
				method: req.Method,
				path:   req.URL.RequestURI(),
				token:  req.Header.Get("X-Vault-Token"),
			}

			writeKVTestBody(t, w, response)
		})

		client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
		r.NoError(err)

		keys, err := client.List(t.Context(), "kv store", "credentials/region #1")
		r.NoError(err)
		r.Equal([]string{
			"alias",
			"directory/",
		}, keys)

		r.Len(requests, 1)
		req := <-requests
		r.Equal("LIST", req.method)
		r.Equal("/v1/kv%20store/metadata/credentials/region%20%231/", req.path)
		r.True(req.token == testReaderToken, "LIST must use the current token file")
	})

	t.Log("distinguish an empty prefix from invalid or contradictory lists")
	for _, tt := range []kvResponseCase{
		{
			name:   "emptyKeyList",
			status: http.StatusOK,
			body:   kvDataBody(t, kvTestKeys{}),
			want:   nil,
		},
		{
			name:   "emptyListWithErrors",
			status: http.StatusOK,
			body: encodeKVTestJSON(t, kvTestEnvelope[kvTestKeys]{
				Data:   kvTestKeys{},
				Errors: []string{testResponseMarker},
			}),
			want: errResponse,
		},
		{
			name:   "missingPrefix",
			status: http.StatusNotFound,
			body:   kvErrorBody(t),
			want:   ErrMissing,
		},
		{
			name:   "missingPrefixWithEnvelope",
			status: http.StatusNotFound,
			body:   encodeKVTestJSON(t, kvTestErrorResponse{RequestID: "synthetic"}),
			want:   ErrMissing,
		},
		{
			name:   "unsupportedListRoute",
			status: http.StatusNotFound,
			body:   kvErrorBody(t, "unsupported path "+testResponseMarker),
			want:   errRejected,
		},
		{
			name:   "missingPrefixWithNullData",
			status: http.StatusNotFound,
			body:   `{"errors":[],"data":null}`,
			want:   ErrMissing,
		},
		{
			name:   "missingPrefixWithKeys",
			status: http.StatusNotFound,
			body:   `{"errors":[],"data":{"keys":["alias"]}}`,
			want:   errRejected,
		},
		{
			name:   "missingPrefixWithInvalidErrors",
			status: http.StatusNotFound,
			body:   `{"errors":null}`,
			want:   errRejected,
		},
		{
			name:   "caseFoldedErrors",
			status: http.StatusNotFound,
			body:   `{"errors":[],"Errors":[]}`,
			want:   errRejected,
		},
		{
			name:   "oversizedMissingPrefix",
			status: http.StatusNotFound,
			body:   kvErrorBody(t) + strings.Repeat(" ", maxResponseBytes),
			want:   errRejected,
		},
		{
			name:   "denied",
			status: http.StatusForbidden,
			body:   testResponseMarker,
			want:   ErrDenied,
		},
		{
			name:   "unavailable",
			status: http.StatusServiceUnavailable,
			body:   testResponseMarker,
			want:   ErrTemporary,
		},
		{
			name:   "nullData",
			status: http.StatusOK,
			body:   `{"data":null}`,
			want:   errResponse,
		},
		{
			name:   "missingKeys",
			status: http.StatusOK,
			body:   `{"data":{}}`,
			want:   errResponse,
		},
		{
			name:   "nullKeys",
			status: http.StatusOK,
			body:   `{"data":{"keys":null}}`,
			want:   errResponse,
		},
		{
			name:   "nullEntry",
			status: http.StatusOK,
			body:   `{"data":{"keys":[null]}}`,
			want:   errResponse,
		},
		{
			name:   "wrongEntryType",
			status: http.StatusOK,
			body:   `{"data":{"keys":[17]}}`,
			want:   errResponse,
		},
		{
			name:   "duplicateEntry",
			status: http.StatusOK,
			body: kvDataBody(t, kvTestKeys{
				Keys: []string{
					"alias",
					"alias",
				},
			}),
			want: errResponse,
		},
		{
			name:   "duplicateKeysField",
			status: http.StatusOK,
			body:   `{"data":{"keys":["provider-secret-sentinel"],"keys":[]}}`,
			want:   errResponse,
		},
		{
			name:   "caseFoldedKeys",
			status: http.StatusOK,
			body:   `{"data":{"Keys":["alias"],"keys":[]}}`,
			want:   errResponse,
		},
		{
			name:   "oversized",
			status: http.StatusOK,
			body:   kvDataBody(t, kvTestKeys{}) + strings.Repeat(" ", maxResponseBytes),
			want:   errResponse,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			client := readerWithResponse(t, tt.status, tt.body)

			keys, err := client.List(t.Context(), "kv", "credentials")
			if err != nil {
				requireMaskedKVError(t, err)
			}

			r.ErrorIs(err, tt.want)
			if tt.status != http.StatusOK {
				r.ErrorContains(err, fmt.Sprintf("HTTP %d", tt.status))
			}
			r.Empty(keys)
		})
	}
}

type kvWriteCase struct {
	name            string
	expectedVersion int64
	writtenVersion  int64
	replyJSON       string
}

type kvObservedWrite struct {
	method      string
	path        string
	token       string
	contentType string
	body        []byte
	err         error
}

type kvPostedDocument struct {
	Data    kvTestCredential `json:"data"`
	Options kvPostedOptions  `json:"options"`
}

type kvPostedOptions struct {
	// A create must send an explicit zero, so an absent CAS must stay distinguishable.
	CAS *int64 `json:"cas"`
}

type kvWriteReply struct {
	name    string
	status  int
	body    string
	version int64
	wantErr error
}

type kvWriteCancellation struct {
	name           string
	beforeDispatch bool
	wantCalls      int
	wantErr        error
}

type kvInvalidWrite struct {
	document string
	version  int64
}

// The server checks the submitted version. A lost response can leave the outcome unknown.
func TestVaultKVWrite(t *testing.T) {
	document := encodeKVTestJSON(t, kvTestPair)

	for _, tt := range []kvWriteCase{
		{
			name:            "create",
			expectedVersion: 0,
			writtenVersion:  1,
			replyJSON:       kvDataBody(t, kvTestVersion{Version: 1}),
		},
		{
			name:            "update",
			expectedVersion: testReadVersion,
			writtenVersion:  testWrittenVersion,
			replyJSON:       kvDataBody(t, kvTestMetadata{Version: testWrittenVersion}),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			t.Log("check the POST path, credentials and explicit check-and-set version")
			requests := make(chan kvObservedWrite, testRequestBuffer)
			server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, req *http.Request) {
				body, err := io.ReadAll(req.Body)
				requests <- kvObservedWrite{
					method:      req.Method,
					path:        req.URL.RequestURI(),
					token:       req.Header.Get("X-Vault-Token"),
					contentType: req.Header.Get("Content-Type"),
					body:        body,
					err:         err,
				}

				writeKVTestBody(t, w, tt.replyJSON)
			})

			client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
			r.NoError(err)

			version, err := client.Write(
				t.Context(),
				"kv store",
				"credentials/alias #1",
				json.RawMessage(document),
				tt.expectedVersion,
			)
			r.NoError(err)
			r.Equal(tt.writtenVersion, version)

			r.Len(requests, 1)
			req := <-requests
			r.NoError(req.err)
			r.Equal(http.MethodPost, req.method)
			r.Equal("/v1/kv%20store/data/credentials/alias%20%231", req.path)
			r.True(req.token == testReaderToken, "POST must use the current token file")
			r.Equal("application/json", req.contentType)

			var posted kvPostedDocument
			err = jsonv2.Unmarshal(req.body, &posted, jsonv2.RejectUnknownMembers(true))
			r.True(err == nil, "invalid Vault write envelope")
			r.NotNil(posted.Options.CAS, "a missing CAS disables the version check")
			r.Equal(tt.expectedVersion, *posted.Options.CAS)
			r.True(kvTestPair == posted.Data, "Vault write changed the document")
		})
	}

	t.Log("report a conflict only for an exact, complete check-and-set rejection")
	conflict := kvErrorBody(t, testCASConflict)
	for _, tt := range []kvResponseCase{
		{
			name:   "casMismatch",
			status: http.StatusBadRequest,
			body:   conflict,
			want:   ErrConflict,
		},
		{
			name:   "caseFoldedErrors",
			status: http.StatusBadRequest,
			body:   `{"Errors":[],"errors":["check-and-set parameter did not match the current version"]}`,
			want:   errRejected,
		},
		{
			name:   "casTextInsideOtherError",
			status: http.StatusBadRequest,
			body:   kvErrorBody(t, testResponseMarker+" "+testCASConflict),
			want:   errRejected,
		},
		{
			name:   "unrecognizedConflictStatus",
			status: http.StatusConflict,
			body:   conflict,
			want:   errRejected,
		},
		{
			name:   "oversizedCASMismatch",
			status: http.StatusBadRequest,
			body:   conflict + strings.Repeat(" ", maxResponseBytes),
			want:   errRejected,
		},
		{
			name:   "denied",
			status: http.StatusUnauthorized,
			body:   testResponseMarker,
			want:   ErrDenied,
		},
		{
			name:   "unavailable",
			status: http.StatusServiceUnavailable,
			body:   testResponseMarker,
			want:   ErrTemporary,
		},
		{
			name:   "missingEndpoint",
			status: http.StatusNotFound,
			body:   kvErrorBody(t),
			want:   errRejected,
		},
		{
			name:   "malformedVersion",
			status: http.StatusOK,
			body:   `{"data":{"version":"provider-secret-sentinel"}}`,
			want:   errResponse,
		},
		{
			name:   "staleVersion",
			status: http.StatusOK,
			body:   kvDataBody(t, kvTestVersion{Version: testReadVersion}),
			want:   errResponse,
		},
		{
			name:   "destroyedVersion",
			status: http.StatusOK,
			body:   `{"data":{"version":4,"destroyed":true}}`,
			want:   errResponse,
		},
		{
			name:   "caseFoldedVersion",
			status: http.StatusOK,
			body:   `{"data":{"version":4,"Version":5}}`,
			want:   errResponse,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			client := readerWithResponse(t, tt.status, tt.body)

			version, err := client.Write(t.Context(), "kv", "credentials/alias", json.RawMessage(document), testReadVersion)
			requireMaskedKVError(t, err)
			r.ErrorIs(err, tt.want)
			if tt.status != http.StatusOK {
				r.ErrorContains(err, fmt.Sprintf("HTTP %d", tt.status))
			}
			r.Zero(version)
		})
	}

	// Cancellation can race with the final response. A complete reply still
	// proves which revision was committed or that a competing write won.
	for _, tt := range []kvWriteReply{
		{
			name:    "committedBeforeCancellation",
			status:  http.StatusOK,
			body:    kvDataBody(t, kvTestVersion{Version: testWrittenVersion}),
			version: testWrittenVersion,
		},
		{
			name:    "conflictBeforeCancellation",
			status:  http.StatusBadRequest,
			body:    conflict,
			wantErr: ErrConflict,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			t.Log("deliver a complete write response as the caller cancels")
			client := readerWithTransport(t, func(req *http.Request) (*http.Response, error) {
				cancel()
				return &http.Response{
					Request:    req,
					StatusCode: tt.status,
					Body:       io.NopCloser(strings.NewReader(tt.body)),
				}, nil
			})

			version, err := client.Write(ctx, "kv", "credentials/alias", json.RawMessage(document), testReadVersion)
			r.ErrorIs(err, tt.wantErr)
			r.Equal(tt.version, version)
		})
	}

	t.Log("distinguish cancellation before dispatch from a write with an unknown outcome")
	for _, tt := range []kvWriteCancellation{
		{
			name:           "canceledBeforeRoundTrip",
			beforeDispatch: true,
			wantCalls:      0,
			wantErr:        context.Canceled,
		},
		{
			name:      "canceledDuringRoundTrip",
			wantCalls: 1,
			wantErr:   ErrTemporary,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			calls := 0
			client := readerWithTransport(t, func(req *http.Request) (*http.Response, error) {
				calls++
				r.Equal(http.MethodPost, req.Method)
				r.Equal("/v1/kv/data/credentials/alias", req.URL.Path)

				cancel()
				return nil, req.Context().Err()
			})

			if tt.beforeDispatch {
				cancel()
			}

			version, err := client.Write(ctx, "kv", "credentials/alias", json.RawMessage(document), testReadVersion)

			r.Equal(tt.wantCalls, calls, "unexpected number of POST attempts")
			r.Zero(version)

			r.ErrorIs(err, tt.wantErr)
			if tt.beforeDispatch {
				r.NotErrorIs(err, ErrTemporary)
			} else {
				r.NotErrorIs(err, context.Canceled, "the POST may already have reached Vault")
			}
		})
	}

	t.Run("rejectsInvalidInputBeforeSending", func(t *testing.T) {
		r := require.New(t)

		var count atomic.Int32
		server, caFile, tokenFile := newVaultTLSServer(t, func(http.ResponseWriter, *http.Request) { count.Add(1) })

		client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
		r.NoError(err)

		t.Log("reject invalid versions and malformed documents before making any request")
		for _, tt := range []kvInvalidWrite{
			{
				document: document,
				version:  -1,
			},
			{
				document: `["synthetic-secret"]`,
				version:  0,
			},
			{
				document: `{"secretAccessKey":"synthetic-secret"`,
				version:  0,
			},
			{
				document: `{"secretAccessKey":"one","secretAccessKey":"synthetic-secret"}`,
				version:  0,
			},
		} {
			_, err := client.Write(t.Context(), "kv", "credentials/alias", json.RawMessage(tt.document), tt.version)
			requireMaskedKVError(t, err)
			r.ErrorIs(err, ErrInvalidWrite)
		}

		r.Zero(count.Load(), "invalid documents or versions must never reach Vault")
	})
}

type kvRoundTripFunc func(*http.Request) (*http.Response, error)

func (f kvRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// Use a real HTTP connection so a short body reaches the client as an interrupted transfer.
func readerWithTruncated404(t *testing.T) *KVClient {
	t.Helper()
	r := require.New(t)

	body := kvErrorBody(t)
	server, caFile, tokenFile := newVaultTLSServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(body)+1))
		w.WriteHeader(http.StatusNotFound)
		writeKVTestBody(t, w, body)
	})

	client, err := NewKVClient(server.URL, caFile, tokenFile, testRequestTimeout)
	r.NoError(err)

	return client
}

func readerWithTransport(t *testing.T, transport kvRoundTripFunc) *KVClient {
	t.Helper()
	r := require.New(t)

	tokenFile := filepath.Join(t.TempDir(), "token")
	r.NoError(os.WriteFile(tokenFile, []byte(testReaderToken), testPrivateFileMode))

	config := vaultapi.NewConfig()
	config.Address = testOrigin
	config.HttpClient.Transport = transport

	client, err := newKVClient(config, tokenFile, testRequestTimeout)
	r.NoError(err)

	return client
}

func readerWithResponse(t *testing.T, status int, body string) *KVClient {
	t.Helper()

	return readerWithTransport(t, func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: status,
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    req,
		}, nil
	})
}

func newVaultTLSServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, string, string) {
	t.Helper()
	r := require.New(t)

	dir := t.TempDir()
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)

	caFile := filepath.Join(dir, "ca.pem")
	certificate := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: server.Certificate().Raw,
	})
	r.NoError(os.WriteFile(caFile, certificate, testPrivateFileMode))

	tokenFile := filepath.Join(dir, "token")
	r.NoError(os.WriteFile(tokenFile, []byte(testReaderToken), testPrivateFileMode))

	return server, caFile, tokenFile
}
