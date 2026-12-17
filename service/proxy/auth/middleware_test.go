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

package auth

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
)

const (
	testSignedPayload      = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	signatureOwner         = "policy-owner"
	mainOwner              = "main-owner"
	signingStorage         = "signing-storage"
	signatureObject        = "/bucket-test/object.png"
	signatureHost          = "s3.example.com:9669"
	authStorage            = "main"
	storageAlias           = "storage-user"
	customAlias            = "custom-user"
	rotatedCustomID        = "rotated"
	identityFile           = "identity"
	signingFile            = "signing-key"
	identityReference      = "${mounted:/identity}"
	signingReference       = "${mounted:/signing-key}"
	presignLifetimeSeconds = 60
	authRegion             = "us-east-1"
	testCredentialMode     = 0o600
	signatureEndpoint      = "http://s3.example.com:9669"
)

func signatureTestMiddleware(t *testing.T, config *Config, endpoint string) *middleware {
	t.Helper()
	r := require.New(t)
	storage := objstore.Config{
		Main: authStorage,
		Storages: map[string]objstore.Storage{
			authStorage: {
				CommonConfig: objstore.CommonConfig{Type: dom.S3},
				S3:           &s3.Storage{Credentials: config.Custom},
			},
		},
	}
	svc, err := objstore.NewCredsSvc(t.Context(), &storage, nil)
	r.NoError(err)
	return Middleware(config, svc, endpoint)
}

func TestProxyCredentialPrecedence(t *testing.T) {
	r := require.New(t)
	directory := t.TempDir()

	profiles := credentials.Providers{
		"mounted": {
			Type:      credentials.Filesystem,
			Directory: directory,
			CacheTTL:  new(time.Duration),
		},
	}

	storage := &s3.Storage{
		Credentials: map[string]s3.CredentialsV4{
			customAlias: {
				AccessKeyID:     "backend-id",
				SecretAccessKey: "backend-secret",
			},
			storageAlias: {
				AccessKeyID:     presignTestAccessKey,
				SecretAccessKey: signingReference,
			},
		},
	}
	config := &objstore.Config{
		Main: authStorage,
		Storages: map[string]objstore.Storage{
			authStorage: {
				CommonConfig: objstore.CommonConfig{Type: dom.S3},
				S3:           storage,
			},
		},
	}

	service, err := objstore.NewCredsSvcWithProviders(t.Context(), config, nil, profiles)
	r.NoError(err)

	auth := &Config{
		UseStorage: authStorage,
		Custom: map[string]s3.CredentialsV4{
			customAlias: {
				AccessKeyID:     identityReference,
				SecretAccessKey: presignTestSecretKey,
			},
		},
	}

	identityPath := filepath.Join(directory, identityFile)
	r.NoError(os.WriteFile(identityPath, []byte(presignTestAccessKey), testCredentialMode))
	both := Middleware(auth, service, signatureEndpoint)
	handler := both.Wrap(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, err := w.Write([]byte(xctx.GetUser(req.Context())))
		r.NoError(err)
	}))

	t.Log("A matching storage ID with an unreadable key cannot fall through to a valid custom signature")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, presignTestRequest(t, authRegion, presignLifetimeSeconds))
	r.Equal(http.StatusServiceUnavailable, response.Code)
	r.NotContains(response.Body.String(), signingFile)
	r.NotContains(response.Body.String(), presignTestSecretKey)

	t.Log("Restoring the key authorizes the storage alias")
	path := filepath.Join(directory, signingFile)
	r.NoError(os.WriteFile(path, []byte(presignTestSecretKey), testCredentialMode))
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, presignTestRequest(t, authRegion, presignLifetimeSeconds))
	r.Equal(http.StatusOK, response.Code)
	r.Equal(storageAlias, response.Body.String())

	t.Log("Loading the custom ID separately while it still matches the storage account")
	custom := Middleware(&Config{Custom: auth.Custom}, service, signatureEndpoint)
	match, err := custom.getCred(t.Context(), presignTestAccessKey)
	r.NoError(err)
	r.Equal(customAlias, match.identity.User)

	t.Log("The same custom index must see the rotation immediately with caching disabled")
	r.NoError(os.WriteFile(identityPath, []byte(rotatedCustomID), testCredentialMode))
	_, err = custom.getCred(t.Context(), presignTestAccessKey)
	r.ErrorIs(err, authDeniedErr)
	match, err = custom.getCred(t.Context(), rotatedCustomID)
	r.NoError(err)
	r.Equal(customAlias, match.identity.User)

	t.Log("A genuine storage miss permits the rotated custom identity")
	match, err = both.getCred(t.Context(), rotatedCustomID)
	r.NoError(err)
	r.Equal(customAlias, match.identity.User)
}

type signedCallerCase struct {
	name    string
	request *http.Request
}

func TestProxyPolicyIdentity(t *testing.T) {
	r := require.New(t)
	pairs := map[string]s3.CredentialsV4{
		presignTestUser: {
			AccessKeyID:     presignTestAccessKey,
			SecretAccessKey: presignTestSecretKey,
		},
	}
	storage := objstore.Storage{
		CommonConfig: objstore.CommonConfig{Type: dom.S3},
		S3:           &s3.Storage{Credentials: pairs},
	}
	settings := objstore.ProxyConfig{
		Config: objstore.Config{
			Main: authStorage,
			Storages: map[string]objstore.Storage{
				authStorage:    storage,
				signingStorage: storage,
			},
		},
		Owners: map[string]map[string]string{
			authStorage:    {presignTestUser: mainOwner},
			signingStorage: {presignTestUser: signatureOwner},
		},
	}
	service, err := objstore.NewProxyCredsSvc(t.Context(), &settings, nil, nil)
	r.NoError(err)

	v4 := httptest.NewRequest(http.MethodGet, signatureObject, nil)
	v4.Host = signatureHost
	v4.Header.Set(s3.AmzContentSha256, emptySHA256)

	v2 := httptest.NewRequest(http.MethodGet, signatureObject, nil)
	v2.Host = signatureHost

	requests := []signedCallerCase{
		{
			name:    "V4",
			request: signer.SignV4(*v4, presignTestAccessKey, presignTestSecretKey, "", authRegion),
		},
		{
			name:    "V2",
			request: signer.SignV2(*v2, presignTestAccessKey, presignTestSecretKey, false),
		},
		{
			name:    "presigned V4",
			request: presignTestRequest(t, authRegion, presignLifetimeSeconds),
		},
	}

	for _, tc := range requests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			var caller s3.Identity
			next := http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				caller = xctx.GetS3Identity(req.Context())
			})

			t.Log("Authorizing the storage key for its policy owner")
			auth := &Config{
				AllowV2Signature: true,
				UseStorage:       signingStorage,
			}
			response := httptest.NewRecorder()
			Middleware(auth, service, signatureEndpoint).Wrap(next).ServeHTTP(response, tc.request.Clone(t.Context()))
			r.Equal(http.StatusOK, response.Code, response.Body.String())
			r.Equal(signatureOwner, caller.User)
			r.Equal(presignTestUser, caller.Credential)

			t.Log("Custom credentials use the membership on the main storage")
			caller = s3.Identity{}
			auth.UseStorage = ""
			auth.Custom = pairs
			response = httptest.NewRecorder()
			Middleware(auth, service, signatureEndpoint).Wrap(next).ServeHTTP(response, tc.request.Clone(t.Context()))
			r.Equal(http.StatusOK, response.Code, response.Body.String())
			r.Equal(mainOwner, caller.User)
			r.Equal(presignTestUser, caller.Credential)
		})
	}
}

func TestStreamingSignatureSeed(t *testing.T) {
	r := require.New(t)
	handler := presignTestMiddleware(t).Wrap(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.NotNil(xctx.GetS3StreamSigning(req.Context()), "routing needs both signing operations for this upload")
		r.Equal(testSignedPayload, req.Header.Get(s3.AmzContentSha256))
		r.False(req.URL.Query().Has(s3.AmzContentSha256))
		w.WriteHeader(http.StatusNoContent)
	}))

	newUpload := func() *http.Request {
		req := httptest.NewRequest(http.MethodPut, signatureObject, strings.NewReader("signed body"))
		req.Host = signatureHost
		req.Header.Set(s3.AmzDecodedContentLength, "0")
		req.Header.Set(s3.ContentEncoding, "aws-chunked")
		return req
	}

	checkResponse := func(req *http.Request, status int) {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		r.Equal(status, response.Code, response.Body.String())
	}

	t.Log("Signing the streaming declaration in the header")
	req := newUpload()
	req.Header.Set(s3.AmzContentSha256, testSignedPayload)
	signed := signer.SignV4(*req, presignTestAccessKey, presignTestSecretKey, "", authRegion)
	checkResponse(signed, http.StatusNoContent)

	t.Log("Presigning a request that carries the declaration in the header")
	req = newUpload()
	req.Header.Set(s3.AmzContentSha256, testSignedPayload)
	presigned := signer.PreSignV4(*req, presignTestAccessKey, presignTestSecretKey, "", authRegion, presignLifetimeSeconds)
	checkResponse(presigned, http.StatusNoContent)

	t.Log("Presigning a request with the declaration only in the query")
	checkResponse(presignWithQueryPayloadHash(t, newUpload(), testSignedPayload), http.StatusNoContent)

	t.Log("Rejecting an invalid seed before reading the payload")
	req = newUpload()
	req.Header.Set(s3.AmzContentSha256, testSignedPayload)
	invalid := signer.SignV4(*req, presignTestAccessKey, "wrong-key", "", authRegion)
	checkResponse(invalid, http.StatusForbidden)
}
