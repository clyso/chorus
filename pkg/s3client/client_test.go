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

package s3client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/trace"
)

const (
	signedPayloadHash  = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	uploadURL          = "http://proxy.example.org/bucket/file"
	probeRegion        = "us-east-1"
	probeFailure       = `<Error><Code>BadGateway</Code><Message>upstream unavailable</Message></Error>`
	rejectedSignature  = `<Error><Code>SignatureDoesNotMatch</Code><Message>invalid signature</Message></Error>`
	wrongRegion        = `<Error><Code>AuthorizationHeaderMalformed</Code><Message>region is incorrect</Message></Error>`
	versioningResponse = `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
	partialVersioning  = `<VersioningConfiguration><Status>`
	probeAccount       = "synthetic-account"
	unexpectedRoot     = "<" + probeAccount + "/>"
	errorWithoutCode   = "<Error><Message>" + probeAccount + "</Message></Error>"
)

type probeResponse struct {
	name      string
	body      string
	status    int
	truncated bool
}

func TestS3ProbeRejectsCredentials(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var wrongHeader atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if wrongHeader.Load() {
			http.Error(w, wrongRegion, http.StatusBadRequest)
			return
		}
		http.Error(w, rejectedSignature, http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	client := newProbeClient(t, server)

	t.Log("The secret key can change while a task is waiting for its next attempt")
	r.ErrorIs(isOnline(ctx, client), dom.ErrCredentialsUnavailable)

	t.Log("An invalid region requires a configuration change")
	wrongHeader.Store(true)
	err := isOnline(ctx, client)
	r.ErrorContains(err, "AuthorizationHeaderMalformed")
	r.NotErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotErrorIs(err, dom.ErrStorageUnavailable)
}

func TestS3InvalidEndpoint(t *testing.T) {
	r := require.New(t)
	address := s3.StorageAddress{Address: "invalid endpoint"}
	_, err := NewClient(t.Context(), metrics.NewS3Service(false), address, s3.CredentialsV4{}, "source", "operator")

	r.Error(err, "invalid local configuration must fail before the probe")
	r.NotErrorIs(err, dom.ErrStorageUnavailable)
	r.NotErrorIs(err, dom.ErrCredentialsUnavailable)
}

func newProbeClient(t *testing.T, server *httptest.Server) *client {
	t.Helper()
	r := require.New(t)

	// A single attempt exposes the result of the probe to the queue's retry policy.
	mc, err := mclient.New(server.Listener.Addr().String(), &mclient.Options{
		Region:     probeRegion,
		MaxRetries: 1,
	})
	r.NoError(err)
	return &client{mc: newMinioClient("source", "operator", mc, metrics.NewS3Service(false))}
}

func TestS3ProbeRecovery(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var online atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !online.Load() {
			http.Error(w, probeFailure, http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	client := newProbeClient(t, server)

	t.Log("A gateway outage while a provider-backed alias is first used must be retryable")
	err := isOnline(ctx, client)
	r.ErrorIs(err, dom.ErrStorageUnavailable)
	r.ErrorContains(err, "502")
	online.Store(true)
	r.NoError(isOnline(ctx, client))

	t.Log("Cancellation and an unreachable storage remain distinguishable")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	r.ErrorIs(isOnline(canceled, client), context.Canceled)
	server.Close()
	r.ErrorIs(isOnline(ctx, client), dom.ErrStorageUnavailable)
}

func TestS3ProbeInvalidResponse(t *testing.T) {
	responses := []probeResponse{
		{
			name:      "body shorter than Content-Length",
			body:      partialVersioning,
			truncated: true,
		},
		{
			name: "incomplete XML with accurate Content-Length",
			body: partialVersioning,
		},
		{
			name: "empty body",
		},
		{
			name: "unexpected XML root",
			body: unexpectedRoot,
		},
		{
			name:   "missing S3 error code",
			body:   errorWithoutCode,
			status: http.StatusBadRequest,
		},
	}

	for _, response := range responses {
		t.Run(response.name, func(t *testing.T) {
			r := require.New(t)
			var recovered atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				body := response.body
				switch {
				case recovered.Load():
					body = versioningResponse
				case response.truncated:
					w.Header().Set("Content-Length", strconv.Itoa(len(versioningResponse)))
				case response.status != 0:
					w.WriteHeader(response.status)
				}

				if _, err := io.WriteString(w, body); err != nil {
					t.Errorf("unable to send the probe response: %v", err)
				}
			}))
			t.Cleanup(server.Close)
			client := newProbeClient(t, server)

			t.Log("A broken response must allow another task attempt without exposing the response body")
			err := isOnline(t.Context(), client)
			r.ErrorIs(err, dom.ErrStorageUnavailable)
			r.NotContains(err.Error(), probeAccount)

			recovered.Store(true)
			r.NoError(isOnline(t.Context(), client))
		})
	}
}

func TestProxyReceivesWriteResultAfterCallerDisconnects(t *testing.T) {
	r := require.New(t)
	ctx, disconnect := context.WithCancel(t.Context())
	defer disconnect()

	t.Log("Storage accepts the object before the caller disconnects")
	content := "uploaded through Proxy"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		data, err := io.ReadAll(req.Body)
		if err != nil || string(data) != content {
			t.Errorf("storage received an incomplete upload, read error %v", err)
			return
		}

		disconnect()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	target := client{
		c:          server.Client(),
		metricsSvc: metrics.NewS3Service(false),
		conf: s3.StorageAddress{
			Address:       server.URL,
			DefaultRegion: probeRegion,
		},
	}

	t.Log("Proxy needs the storage response to schedule replication")
	req := httptest.NewRequestWithContext(ctx, http.MethodPut, uploadURL, strings.NewReader(content))
	resp, apiError, err := target.Do(req)
	r.NoError(err)
	t.Cleanup(func() {
		r.NoError(resp.Body.Close())
	})

	r.ErrorIs(ctx.Err(), context.Canceled)
	r.NoError(resp.Request.Context().Err(), "Proxy must still be able to read the storage response")
	r.False(apiError)
	r.Equal(http.StatusOK, resp.StatusCode)
}

type earlyUploadResponse struct {
	calls atomic.Int32
}

func (tr *earlyUploadResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.calls.Add(1)
	if err := req.Body.Close(); err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       http.NoBody,
	}, nil
}

func TestProxyRequiresCompleteSignedUpload(t *testing.T) {
	r := require.New(t)
	transport := &earlyUploadResponse{}
	target := client{
		c:          &http.Client{Transport: transport},
		metricsSvc: metrics.NewS3Service(false),
		cred: s3.CredentialsV4{
			AccessKeyID:     "target-id",
			SecretAccessKey: "target-secret",
		},
		conf: s3.StorageAddress{
			Address:       "http://target.example.org",
			DefaultRegion: probeRegion,
		},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, uploadURL, strings.NewReader("incomplete body"))
	req.Header.Set(s3.AmzContentSha256, signedPayloadHash)
	req.Header.Set(s3.AmzDecodedContentLength, "0")
	req = signer.SignV4(*req, "caller-id", "caller-secret", "", probeRegion)

	t.Log("A streaming header alone cannot authorize a destination signature")
	_, _, err := target.Do(req)
	r.ErrorIs(err, dom.ErrAuth)
	r.Zero(transport.calls.Load())

	t.Log("A success response before the final frame must not create a replication event")
	seed, err := s3.ParseSignV4(req.Header.Get(s3.Authorization))
	r.NoError(err)
	when, err := time.Parse("20060102T150405Z", req.Header.Get(s3.AmzDate))
	r.NoError(err)
	stream, err := s3.NewSignedStream(req, seed, when, "caller-secret")
	r.NoError(err)
	req.Body = stream
	req = req.WithContext(xctx.SetS3StreamSigning(req.Context(), stream))

	t.Log("Tracing wraps the body between authentication and forwarding")
	tracing := trace.HttpMiddleware(noop.NewTracerProvider())
	handler := tracing(http.HandlerFunc(func(_ http.ResponseWriter, traced *http.Request) {
		_, _, err := target.Do(traced)
		r.ErrorIs(err, dom.ErrInvalidArg)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), req)
	r.EqualValues(1, transport.calls.Load())
}
