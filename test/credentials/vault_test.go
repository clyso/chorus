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
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	vaultapi "github.com/openbao/openbao/api/v2"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
)

const (
	vaultComponent   = "vault"
	openBaoComponent = "openbao"
	readOnlyProfile  = "accounts"
	accountPath      = "departments/cloud:east"
	vaultID          = `${accounts:/departments/cloud\:east:username}`
	vaultKey         = `${accounts:/departments/cloud\:east:signing.current\.key}`
	createOnly       = 0
)

type accountWrite struct {
	Data    vaultAccount `json:"data"`
	Options versionCheck `json:"options"`
}

type vaultAccount struct {
	Username string       `json:"username"`
	Signing  *signingKeys `json:"signing,omitempty"`
}

type versionCheck struct {
	Current int `json:"cas"`
}

func TestVaultCredentials(t *testing.T) {
	r := require.New(t)
	ctx := context.WithoutCancel(t.Context())
	t.Log("Starting independent TLS endpoints for Vault and OpenBao")
	environment, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		vaultComponent:   env.AsVault(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		openBaoComponent: env.AsOpenBao(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	r.NoError(err)
	t.Cleanup(func() {
		r.NoError(environment.Terminate(ctx))
	})

	for _, name := range []string{
		vaultComponent,
		openBaoComponent,
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			access, err := environment.GetVaultAccessConfig(name)
			r.NoError(err)
			verifyReadOnlyAccount(t, access)
		})
	}
}

// KVv2.Put only accepts a dynamic map. The SDK's byte API lets the operator
// write a typed document and enforce compare-and-set on the test mount.
func publishAccount(t *testing.T, admin *vaultapi.Client, account vaultAccount, version int) {
	t.Helper()
	r := require.New(t)
	request := accountWrite{
		Data:    account,
		Options: versionCheck{Current: version},
	}
	data, err := json.Marshal(request)
	r.NoError(err)
	_, err = admin.Logical().WriteBytesWithContext(t.Context(), path.Join(env.CVaultMount, "data", accountPath), data)
	r.NoError(err)
}

func verifyReadOnlyAccount(t *testing.T, access *env.VaultAccessConfig) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	admin, err := access.Client(access.RootToken)
	r.NoError(err)

	t.Log("Granting only read on a single data document, without metadata or listing privileges")
	key := path.Join(env.CVaultMount, "data", accountPath)
	policy := env.VaultPolicy{Name: "chorus-read"}
	policy.Grant(key, "read")
	token, err := policy.CreateToken(ctx, admin)
	r.NoError(err)

	directory := t.TempDir()
	tokenFile := filepath.Join(directory, "token")
	caFile := filepath.Join(directory, "ca.pem")
	r.NoError(os.WriteFile(caFile, access.CAPEM, secretFileMode))
	r.NoError(os.WriteFile(tokenFile, []byte(token), secretFileMode))

	providers := credentials.Providers{
		readOnlyProfile: {
			Type:      credentials.Vault,
			Address:   access.Address(),
			Mount:     env.CVaultMount,
			CAFile:    caFile,
			TokenFile: tokenFile,
			CacheTTL:  new(time.Duration),
		},
	}

	settings := newMigration(t, providers, s3.CredentialsV4{
		AccessKeyID:     vaultID,
		SecretAccessKey: vaultKey,
	})
	deployment := app.SetupChorus(t, settings.worker, settings.proxy)

	t.Log("An existing account without the signing field must fail on use")
	pair := s3.CredentialsV4{
		AccessKeyID:     "cloud-owner",
		SecretAccessKey: "account-signing-key",
	}
	account := vaultAccount{Username: pair.AccessKeyID}
	publishAccount(t, admin, account, createOnly)
	client := signedProxy(t, deployment, pair)
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)

	t.Log("Both services resolve a colon in the document path and a literal dot in the nested signing field")
	account.Signing = &signingKeys{Current: pair.SecretAccessKey}
	publishAccount(t, admin, account, 1)
	settings.requireInitialCopy(t, deployment, client)

	t.Log("A token for a different document cannot keep using a warmed S3 client")
	other := env.VaultPolicy{Name: "different-account"}
	other.Grant(path.Join(env.CVaultMount, "data", "other"), "read")
	replacement, err := other.CreateToken(ctx, admin)
	r.NoError(err)
	r.NoError(os.WriteFile(tokenFile, []byte(replacement), secretFileMode))
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)

	t.Log("Restoring read permission and rotating only the signing key invalidates the old signature")
	r.NoError(os.WriteFile(tokenFile, []byte(token), secretFileMode))
	pair.SecretAccessKey = "rotated-account-key"
	account.Signing.Current = pair.SecretAccessKey
	publishAccount(t, admin, account, 2)
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusForbidden, minio.ToErrorResponse(err).StatusCode)
	_, err = signedProxy(t, deployment, pair).ListBuckets(ctx)
	r.NoError(err)
}
