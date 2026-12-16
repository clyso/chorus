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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
)

const (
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
	svc, err := objstore.NewCredsSvc(t.Context(), &objstore.Config{}, nil)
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
			storageAlias: {
				AccessKeyID:     presignTestAccessKey,
				SecretAccessKey: signingReference,
			},
		},
	}
	config := &objstore.Config{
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
	r.Equal(customAlias, match.user)

	t.Log("The same custom index must see the rotation immediately with caching disabled")
	r.NoError(os.WriteFile(identityPath, []byte(rotatedCustomID), testCredentialMode))
	_, err = custom.getCred(t.Context(), presignTestAccessKey)
	r.ErrorIs(err, authDeniedErr)
	match, err = custom.getCred(t.Context(), rotatedCustomID)
	r.NoError(err)
	r.Equal(customAlias, match.user)

	t.Log("A genuine storage miss permits the rotated custom identity")
	match, err = both.getCred(t.Context(), rotatedCustomID)
	r.NoError(err)
	r.Equal(customAlias, match.user)
}
