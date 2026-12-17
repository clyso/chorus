/*
 * Copyright © 2026 Clyso GmbH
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

package auth

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
)

const (
	presignTestAccessKey = "test-access-key"
	presignTestSecretKey = "test-secret-key"
	presignTestUser      = "test-user"
	presignPayloadHash   = "b1a4cf30d3f2b0b1b0dbbfd8bdd44b0d9dd8a6dbb45d69f7ec9ee3d5f6ea1b16"
)

type signedPayloadCase struct {
	name    string
	request func(*testing.T) *http.Request
	want    string
}

func presignTestMiddleware(t *testing.T) *middleware {
	t.Helper()
	return signatureTestMiddleware(t, &Config{
		Custom: map[string]s3.CredentialsV4{
			presignTestUser: {
				AccessKeyID:     presignTestAccessKey,
				SecretAccessKey: presignTestSecretKey,
			},
		},
	}, signatureEndpoint)
}

func presignTestRequest(t *testing.T, location string, expires int64) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/bucket-test/object.png", nil)
	req.Host = "s3.example.com:9669"
	return signer.PreSignV4(*req, presignTestAccessKey, presignTestSecretKey, "", location, expires)
}

// MinIO takes the payload hash from the header. The AWS signer can sign
// a query-only hash and the streaming headers together.
func presignWithQueryPayloadHash(t *testing.T, req *http.Request, hash string) *http.Request {
	t.Helper()
	r := require.New(t)
	query := req.URL.Query()
	query.Set(s3.AmzContentSha256, hash)
	query.Set(s3.AmzExpires, strconv.Itoa(presignLifetimeSeconds))
	req.URL.RawQuery = query.Encode()

	creds := aws.Credentials{
		AccessKeyID:     presignTestAccessKey,
		SecretAccessKey: presignTestSecretKey,
	}
	presigner := v4.NewSigner(func(options *v4.SignerOptions) {
		options.DisableHeaderHoisting = true
	})
	signedURL, _, err := presigner.PresignHTTP(t.Context(), creds, req, hash, "s3", authRegion, time.Now())
	r.NoError(err)

	req.URL, err = url.Parse(signedURL)
	r.NoError(err)
	return req
}

func TestDoesPresignedSignatureV4Match(t *testing.T) {
	t.Parallel()

	t.Run("valid presigned request", func(t *testing.T) {
		t.Parallel()
		req := presignTestRequest(t, "us-east-1", 3600)
		m := presignTestMiddleware(t)

		got, _, err := m.doesPresignedSignatureV4Match(req)
		require.NoError(t, err)
		require.Equal(t, presignTestUser, got.User)
		require.Equal(t, presignTestUser, got.Credential)
	})

	t.Run("non-default region in credential scope", func(t *testing.T) {
		t.Parallel()
		// Ceph RGW clients commonly presign with the zonegroup name
		// (e.g. "default") instead of an AWS region.
		req := presignTestRequest(t, "default", 3600)
		m := presignTestMiddleware(t)

		got, _, err := m.doesPresignedSignatureV4Match(req)
		require.NoError(t, err)
		require.Equal(t, presignTestUser, got.User)
		require.Equal(t, presignTestUser, got.Credential)
	})

	t.Run("preserves non-auth query params", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/bucket-test/object.png?response-content-disposition=attachment", nil)
		req.Host = "s3.example.com:9669"
		req = signer.PreSignV4(*req, presignTestAccessKey, presignTestSecretKey, "", "us-east-1", 3600)
		m := presignTestMiddleware(t)

		got, _, err := m.doesPresignedSignatureV4Match(req)
		require.NoError(t, err)
		require.Equal(t, presignTestUser, got.User)
		require.Equal(t, presignTestUser, got.Credential)
	})

	t.Run("wrong secret key", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/bucket-test/object.png", nil)
		req.Host = "s3.example.com:9669"
		req = signer.PreSignV4(*req, presignTestAccessKey, "wrong-secret-key", "", "us-east-1", 3600)
		m := presignTestMiddleware(t)

		_, _, err := m.doesPresignedSignatureV4Match(req)
		var s3Err mclient.ErrorResponse
		require.ErrorAs(t, err, &s3Err)
		require.Equal(t, "SignatureDoesNotMatch", s3Err.Code)
	})

	t.Run("unknown access key", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/bucket-test/object.png", nil)
		req.Host = "s3.example.com:9669"
		req = signer.PreSignV4(*req, "unknown-access-key", presignTestSecretKey, "", "us-east-1", 3600)
		m := presignTestMiddleware(t)

		_, _, err := m.doesPresignedSignatureV4Match(req)
		var s3Err mclient.ErrorResponse
		require.ErrorAs(t, err, &s3Err)
		require.Equal(t, "InvalidAccessKeyId", s3Err.Code)
	})

	t.Run("expired request", func(t *testing.T) {
		t.Parallel()
		req := presignTestRequest(t, "us-east-1", 3600)
		// rewrite the signing date to the past: the expiry check fires
		// before the signature check.
		query := req.URL.Query()
		query.Set(s3.AmzDate, time.Now().UTC().Add(-2*time.Hour).Format("20060102T150405Z"))
		req.URL.RawQuery = query.Encode()
		m := presignTestMiddleware(t)

		_, _, err := m.doesPresignedSignatureV4Match(req)
		var s3Err mclient.ErrorResponse
		require.ErrorAs(t, err, &s3Err)
		require.Equal(t, "AccessDenied", s3Err.Code)
		require.Equal(t, "Request has expired", s3Err.Message)
	})

	t.Run("request not valid yet", func(t *testing.T) {
		t.Parallel()
		req := presignTestRequest(t, "us-east-1", 3600)
		query := req.URL.Query()
		query.Set(s3.AmzDate, time.Now().UTC().Add(2*time.Hour).Format("20060102T150405Z"))
		req.URL.RawQuery = query.Encode()
		m := presignTestMiddleware(t)

		_, _, err := m.doesPresignedSignatureV4Match(req)
		var s3Err mclient.ErrorResponse
		require.ErrorAs(t, err, &s3Err)
		require.Equal(t, "AccessDenied", s3Err.Code)
		require.Equal(t, "Request is not valid yet", s3Err.Message)
	})

	t.Run("expires out of bounds", func(t *testing.T) {
		t.Parallel()
		req := presignTestRequest(t, "us-east-1", 700000) // > 7 days
		m := presignTestMiddleware(t)

		_, _, err := m.doesPresignedSignatureV4Match(req)
		var s3Err mclient.ErrorResponse
		require.ErrorAs(t, err, &s3Err)
		require.Equal(t, "AuthorizationQueryParametersError", s3Err.Code)
	})
}

func TestIsReqAuthenticatedPresigned(t *testing.T) {
	t.Parallel()

	t.Run("dispatches presigned request", func(t *testing.T) {
		t.Parallel()
		req := presignTestRequest(t, "us-east-1", 3600)
		m := presignTestMiddleware(t)

		got, hashedPayload, err := m.isReqAuthenticated(req)
		require.NoError(t, err)
		require.Equal(t, presignTestUser, got.User)
		require.Equal(t, presignTestUser, got.Credential)
		require.Equal(t, unsignedPayload, hashedPayload)
	})

	t.Run("request without any credentials is still rejected", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequest(http.MethodGet, "/bucket-test/object.png", nil)
		req.Host = "s3.example.com:9669"
		m := presignTestMiddleware(t)

		_, _, err := m.isReqAuthenticated(req)
		var s3Err mclient.ErrorResponse
		require.ErrorAs(t, err, &s3Err)
		require.Equal(t, "CredentialsNotSupported", s3Err.Code)
	})
}

func TestWrapStripsPresignParams(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequest(http.MethodGet, "/bucket-test/object.png?response-content-disposition=attachment", nil)
	req.Host = "s3.example.com:9669"
	req = signer.PreSignV4(*req, presignTestAccessKey, presignTestSecretKey, "", "us-east-1", 3600)
	m := presignTestMiddleware(t)

	var forwarded *http.Request
	next := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		forwarded = r
	})
	rec := httptest.NewRecorder()
	m.Wrap(next).ServeHTTP(rec, req)

	require.NotNil(t, forwarded, "request should have been forwarded to the next handler")
	query := forwarded.URL.Query()
	for _, param := range []string{
		s3.AmzAlgorithm,
		s3.AmzCredential,
		s3.AmzDate,
		s3.AmzExpires,
		s3.AmzSignedHeaders,
		s3.AmzSignature,
	} {
		require.NotContains(t, query, param)
	}
	// non-auth query params must be preserved for the backend.
	require.Equal(t, "attachment", query.Get("response-content-disposition"))
}

func TestWrapSetsVerifiedPayloadHash(t *testing.T) {
	t.Parallel()

	tests := []signedPayloadCase{
		{
			name: "presigned without payload checksum",
			request: func(t *testing.T) *http.Request {
				return presignTestRequest(t, "us-east-1", 3600)
			},
			want: unsignedPayload,
		},
		{
			name: "presigned with payload checksum in query",
			request: func(t *testing.T) *http.Request {
				req := httptest.NewRequest(http.MethodPut, "/bucket-test/object.png", nil)
				req.Host = "s3.example.com:9669"
				return presignWithQueryPayloadHash(t, req, presignPayloadHash)
			},
			want: presignPayloadHash,
		},
		{
			name: "presigned with payload checksum in header",
			request: func(t *testing.T) *http.Request {
				req := httptest.NewRequest(http.MethodPut, "/bucket-test/object.png", nil)
				req.Host = "s3.example.com:9669"
				req.Header.Set(s3.AmzContentSha256, presignPayloadHash)
				return signer.PreSignV4(*req, presignTestAccessKey, presignTestSecretKey, "", "us-east-1", 3600)
			},
			want: presignPayloadHash,
		},
		{
			// the storage must verify the payload against the hash the proxy
			// verified, not against UNSIGNED-PAYLOAD.
			name: "header signature without payload hash",
			request: func(t *testing.T) *http.Request {
				r := require.New(t)
				req := httptest.NewRequest(http.MethodGet, signatureObject, nil)
				req.Host = signatureHost

				// MinIO uses UNSIGNED-PAYLOAD when the header is absent.
				creds := aws.Credentials{
					AccessKeyID:     presignTestAccessKey,
					SecretAccessKey: presignTestSecretKey,
				}
				err := v4.NewSigner().SignHTTP(t.Context(), creds, req, emptySHA256, "s3", authRegion, time.Now())
				r.NoError(err)
				return req
			},
			want: emptySHA256,
		},
		{
			name: "header signature with payload hash",
			request: func(t *testing.T) *http.Request {
				req := httptest.NewRequest(http.MethodPut, "/bucket-test/object.png", nil)
				req.Host = "s3.example.com:9669"
				req.Header.Set(s3.AmzContentSha256, presignPayloadHash)
				return signer.SignV4(*req, presignTestAccessKey, presignTestSecretKey, "", "us-east-1")
			},
			want: presignPayloadHash,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := require.New(t)

			var forwarded *http.Request
			next := http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				forwarded = req
			})
			rec := httptest.NewRecorder()
			presignTestMiddleware(t).Wrap(next).ServeHTTP(rec, tc.request(t))

			r.NotNil(forwarded, "request should have been forwarded to the next handler")
			r.Equal(tc.want, forwarded.Header.Get(s3.AmzContentSha256))
			r.NotContains(forwarded.URL.Query(), s3.AmzContentSha256)
		})
	}
}
