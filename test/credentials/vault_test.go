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
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/worker/copy"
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

	activeKeyReference   = `${accounts:/departments/cloud\:east:activeKey}`
	retainedKeyReference = `${accounts:/departments/cloud\:east:retainedKey}`
	originalKey          = "example-only-key-32-bytes-long!!"
	rotatedKey           = "example-only-key-32-bytes-long22"

	transitMount     = "team/archive"
	transitName      = "photos"
	transitReference = "${archive:/keys/photos:name}"
	transitKeyType   = "aes256-gcm96"
)

type accountWrite struct {
	Data    vaultAccount `json:"data"`
	Options versionCheck `json:"options"`
}

type vaultAccount struct {
	Username    string       `json:"username"`
	Signing     *signingKeys `json:"signing,omitempty"`
	ActiveKey   string       `json:"activeKey,omitempty"`
	RetainedKey string       `json:"retainedKey,omitempty"`
}

type versionCheck struct {
	Current int `json:"cas"`
}

type transitKeySettings struct {
	Type string `json:"type"`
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
			verifyTransitKeys(t, access)
		})
	}
}

func verifyTransitKeys(t *testing.T, access *env.VaultAccessConfig) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	admin, err := access.Client(access.RootToken)
	r.NoError(err)
	r.NoError(admin.Sys().MountWithContext(ctx, transitMount, &vaultapi.MountInput{Type: "transit"}))
	keyPath := path.Join(transitMount, "keys", transitName)
	keyType, err := json.Marshal(transitKeySettings{Type: transitKeyType})
	r.NoError(err)
	_, err = admin.Logical().WriteBytesWithContext(ctx, keyPath, keyType)
	r.NoError(err)

	dir := t.TempDir()
	cfg := credentials.Config{
		Type:      credentials.Vault,
		Address:   access.Address(),
		Mount:     transitMount,
		CAFile:    filepath.Join(dir, "ca.pem"),
		TokenFile: filepath.Join(dir, "token"),
	}
	r.NoError(os.WriteFile(cfg.CAFile, access.CAPEM, secretFileMode))
	providers := credentials.Providers{"archive": cfg}
	writer := env.VaultPolicy{Name: "archive-writer"}
	writer.Grant(keyPath, "read")
	writer.Grant(path.Join(transitMount, "datakey", "plaintext", transitName), "update")
	token, err := writer.CreateToken(ctx, admin)
	r.NoError(err)
	r.NoError(os.WriteFile(cfg.TokenFile, []byte(token), secretFileMode))

	t.Log("A writer with generation permission alone cannot reopen an object name key")
	resolver, err := credentials.NewResolver(ctx, providers)
	r.NoError(err)
	keys, err := resolver.Lookup().TransitKey(ctx, transitReference)
	r.NoError(err)
	r.NoError(keys.Validate(ctx, credentials.TransitOperations{Generate: true}))
	dataKey, wrappedData, err := keys.Generate(ctx)
	r.NoError(err)
	_, err = keys.Unwrap(ctx, wrappedData)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("An obfuscating writer must also be able to unwrap its separate name key")
	writer.Name = "archive-name-writer"
	decryptPath := path.Join(transitMount, "decrypt", transitName)
	writer.Grant(decryptPath, "update")
	token, err = writer.CreateToken(ctx, admin)
	r.NoError(err)
	r.NoError(os.WriteFile(cfg.TokenFile, []byte(token), secretFileMode))
	r.NoError(keys.Validate(ctx, credentials.TransitOperations{
		Generate: true,
		Unwrap:   true,
	}))
	nameKey, wrappedName, err := keys.Generate(ctx)
	r.NoError(err)
	r.False(bytes.Equal(dataKey, nameKey))
	got, err := keys.Unwrap(ctx, wrappedName)
	r.NoError(err)
	r.True(bytes.Equal(nameKey, got))

	t.Log("Revoking the writer must take effect on its next operation")
	r.NoError(admin.Auth().Token().RevokeTreeWithContext(ctx, token))
	_, _, err = keys.Generate(ctx)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("After rotation a fresh reader can still open both earlier keys")
	_, err = admin.Logical().WriteWithContext(ctx, path.Join(keyPath, "rotate"), nil)
	r.NoError(err)
	reader := env.VaultPolicy{Name: "archive-reader"}
	reader.Grant(keyPath, "read")
	reader.Grant(decryptPath, "update")
	token, err = reader.CreateToken(ctx, admin)
	r.NoError(err)
	r.NoError(os.WriteFile(cfg.TokenFile, []byte(token), secretFileMode))
	fresh, err := credentials.NewResolver(ctx, providers)
	r.NoError(err)
	recovery, err := fresh.Lookup().TransitKey(ctx, "${archive:keys/photos}")
	r.NoError(err)
	r.NoError(recovery.Validate(ctx, credentials.TransitOperations{Unwrap: true}))
	got, err = recovery.Unwrap(ctx, wrappedData)
	r.NoError(err)
	r.True(bytes.Equal(dataKey, got))
	got, err = recovery.Unwrap(ctx, wrappedName)
	r.NoError(err)
	r.True(bytes.Equal(nameKey, got))
	_, _, err = recovery.Generate(ctx)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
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
	account := vaultAccount{
		Username:  pair.AccessKeyID,
		ActiveKey: originalKey,
	}
	publishAccount(t, admin, account, createOnly)
	client := signedProxy(t, deployment, pair)
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)

	t.Log("Both services resolve a colon in the document path and a literal dot in the nested signing field")
	account.Signing = &signingKeys{Current: pair.SecretAccessKey}
	publishAccount(t, admin, account, 1)
	settings.requireInitialCopy(t, deployment, client)

	t.Log("Wrapping a data key with the active value from the same KV document")
	resolver, err := credentials.NewResolver(ctx, providers)
	r.NoError(err)
	active, err := resolver.Lookup().Resolve(ctx, activeKeyReference)
	r.NoError(err)
	keys, err := copy.NewLocalKeys([]byte(active))
	r.NoError(err)
	data, wrapped, err := keys.Generate(ctx)
	r.NoError(err)

	t.Log("A token for a different document cannot keep using a warmed S3 client")
	other := env.VaultPolicy{Name: "different-account"}
	other.Grant(path.Join(env.CVaultMount, "data", "other"), "read")
	replacement, err := other.CreateToken(ctx, admin)
	r.NoError(err)
	r.NoError(os.WriteFile(tokenFile, []byte(replacement), secretFileMode))
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)
	_, err = resolver.Lookup().Resolve(ctx, activeKeyReference)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("Restoring read permission and rotating only the signing key invalidates the old signature")
	r.NoError(os.WriteFile(tokenFile, []byte(token), secretFileMode))
	pair.SecretAccessKey = "rotated-account-key"
	account.Signing.Current = pair.SecretAccessKey
	publishAccount(t, admin, account, 2)
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusForbidden, minio.ToErrorResponse(err).StatusCode)
	_, err = signedProxy(t, deployment, pair).ListBuckets(ctx)
	r.NoError(err)
	deployment.StopServices()

	t.Log("After rotating the active field only the retained value can reopen the old data key")
	account.RetainedKey = account.ActiveKey
	account.ActiveKey = rotatedKey
	publishAccount(t, admin, account, 3)
	active, err = resolver.Lookup().Resolve(ctx, activeKeyReference)
	r.NoError(err)
	changed, err := copy.NewLocalKeys([]byte(active))
	r.NoError(err)
	_, err = changed.Unwrap(ctx, wrapped)
	r.ErrorIs(err, dom.ErrInvalidArg)

	reader, err := credentials.NewResolver(ctx, providers)
	r.NoError(err)
	retained, err := reader.Lookup().Resolve(ctx, retainedKeyReference)
	r.NoError(err)
	recovery, err := copy.NewLocalKeys([]byte(retained))
	r.NoError(err)
	got, err := recovery.Unwrap(ctx, wrapped)
	r.NoError(err)
	r.True(bytes.Equal(data, got))
	r.NoError(admin.KVv2(env.CVaultMount).Delete(ctx, accountPath))
	_, err = reader.Lookup().Resolve(ctx, retainedKeyReference)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}
