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

package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	vaultapi "github.com/openbao/openbao/api/v2"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/worker/copy"
	"github.com/clyso/chorus/service/worker/handler"
)

// Reopen the policy with a fresh Worker to check which inputs survive a
// restart and which changes to the key or provider must stop a transfer.

const (
	backupKeyFile      = "encrypted-backup.key"
	backupKeyReference = "${files:/" + backupKeyFile + "}"
	backupKeyFileMode  = 0o600
	backupKey          = "example-only-key-32-bytes-long!!"
	backupMaster       = "example-only-worker-master"
	backupPassphrase   = "public example ☀ café Δ"
	transitReference   = "${backupKeys:/keys/encrypted-backup:name}"
	transitKeyMetadata = `{"data":{"name":"encrypted-backup","type":"aes256-gcm96","derived":false,"supports_encryption":true,"supports_decryption":true}}`
	retainedNameKey    = "vault:v1:retained"
	transitGenerated   = `{"data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","ciphertext":"vault:v1:example"}}`
	transitMismatched  = `{"data":{"plaintext":"AQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`
	transitUnwrapped   = `{"data":{"plaintext":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`
)

func replicationKeysForTest(t *testing.T, dir, master string) (*replicationKeys, entity.UniversalReplicationID) {
	t.Helper()
	return replicationKeysWithProviders(t, master, credentials.Providers{"files": {
		Type:      credentials.Filesystem,
		Directory: dir,
		CacheTTL:  new(time.Duration(0)),
	}})
}

func replicationKeysWithProviders(t *testing.T, master string, providers credentials.Providers) (*replicationKeys, entity.UniversalReplicationID) {
	t.Helper()
	r := require.New(t)
	cfg := &Config{
		Worker: &handler.Config{BackupPrefix: ".chorus/"},
		Storage: objstore.Config{
			Storages: map[string]objstore.Storage{
				"source": {
					CommonConfig: objstore.CommonConfig{Type: dom.S3},
					S3:           &s3.Storage{},
				},
				"target": {
					CommonConfig: objstore.CommonConfig{Type: dom.S3},
					S3:           &s3.Storage{},
				},
			},
			DynamicCredentials: objstore.DynamicCredentialsConfig{MasterPassword: master},
		},
		CredentialProviders: providers,
	}
	svc, err := objstore.NewCredsSvcWithProviders(t.Context(), &cfg.Storage, nil, cfg.CredentialProviders)
	r.NoError(err)
	noExistingKey := func(context.Context, entity.UniversalReplicationID, *copy.Encryption) (string, error) {
		return "", nil
	}
	keys, err := newReplicationKeys(cfg, svc.CredentialLookup, noExistingKey)
	r.NoError(err)
	id := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("owner", "source", "data", "target", "replica"))
	return keys, id
}

func TestReplicationKeySources(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, backupKeyFile)
	r.NoError(os.WriteFile(path, []byte(backupKey), backupKeyFileMode))

	files, id := replicationKeysForTest(t, dir, "")
	settings := entity.ReplicationEncryption{
		Format:         entity.FormatChorusV1,
		Cipher:         entity.DefaultCipher,
		ObfuscateNames: true,
	}
	r.NoError(files.prepare(ctx, id, entity.ModeMigration, &settings, backupKeyReference))
	r.Equal(backupKeyReference, settings.KeyReference)
	r.NotEmpty(settings.WrappedNameKey)

	enc, err := files.resolve(ctx, id, 1, entity.ModeMigration, &settings)
	r.NoError(err)
	key := enc.Keys
	raw, wrapped, err := key.Generate(ctx)
	r.NoError(err)
	nameKey, err := key.Unwrap(ctx, settings.WrappedNameKey)
	r.NoError(err)
	r.False(bytes.Equal(nameKey, raw))

	literal, _ := replicationKeysForTest(t, dir, backupMaster)
	read := entity.ReplicationEncryption{
		Format:  entity.FormatAuto,
		Decrypt: true,
	}
	r.NoError(literal.prepare(ctx, id, entity.ModeMigration, &read, backupKey))
	r.Empty(read.KeyReference)
	r.Empty(read.WrappedNameKey)
	r.NotEmpty(read.Sealed)

	data, err := read.MarshalBinary()
	r.NoError(err)
	for _, secret := range []string{
		backupMaster,
		backupKey,
		base64.StdEncoding.EncodeToString([]byte(backupKey)),
	} {
		r.NotContains(string(data), secret)
	}

	fresh, _ := replicationKeysForTest(t, dir, backupMaster)
	var restored entity.ReplicationEncryption
	r.NoError(restored.UnmarshalBinary(data))
	enc, err = fresh.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.NoError(err)

	got, err := enc.Keys.Unwrap(ctx, wrapped)
	r.NoError(err)
	r.True(bytes.Equal(raw, got))
	got, err = enc.Keys.Unwrap(ctx, settings.WrappedNameKey)
	r.NoError(err)
	r.True(bytes.Equal(nameKey, got))
	r.Equal(restored, enc.Options)

	policy := entity.NewBucketReplicationPolicy("owner", "source", "data", "target", "other")
	other := entity.UniversalFromBucketReplication(policy)
	_, err = fresh.resolve(ctx, other, 1, entity.ModeMigration, &restored)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	wrong, _ := replicationKeysForTest(t, dir, "different-master-value")
	_, err = wrong.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), backupKey)

	restored.Decrypt = false
	restored.Format = entity.FormatChorusV1
	restored.Cipher = entity.DefaultCipher
	_, err = fresh.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("A changed provider cannot silently start a new encrypted backup, including after a restart")
	r.NoError(os.WriteFile(path, bytes.Repeat([]byte{1}, len(backupKey)), backupKeyFileMode))
	for _, worker := range []*replicationKeys{
		files,
		fresh,
	} {
		_, err = worker.resolve(ctx, id, 1, entity.ModeMigration, &settings)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	}

	r.NoError(os.Remove(path))
	_, err = files.resolve(ctx, id, 1, entity.ModeMigration, &settings)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	r.NoError(os.WriteFile(path, []byte(backupKey), backupKeyFileMode))
	enc, err = files.resolve(ctx, id, 1, entity.ModeMigration, &settings)
	r.NoError(err)
	r.Same(key, enc.Keys, "a hot key does not repeat the credential KDF")
}

func TestReplicationKeySourcesWithPassphrase(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	dir := t.TempDir()
	writer, id := replicationKeysForTest(t, dir, backupMaster)
	settings := entity.ReplicationEncryption{
		Format:         entity.FormatChorusV1,
		Cipher:         entity.DefaultCipher,
		DeriveKey:      true,
		ObfuscateNames: true,
	}
	next := settings
	r.NoError(writer.prepare(ctx, id, entity.ModeMigration, &settings, backupPassphrase))
	r.NotEmpty(settings.SeedSalt)
	r.NotEmpty(settings.WrappedNameKey)
	r.NotEqual(settings.Salt, settings.SeedSalt)

	saved, err := settings.MarshalBinary()
	r.NoError(err)
	r.NotContains(string(saved), backupPassphrase)
	r.NotContains(string(saved), base64.StdEncoding.EncodeToString([]byte(backupPassphrase)))

	t.Log("A restarted writer must keep the original salt")
	var restored entity.ReplicationEncryption
	r.NoError(restored.UnmarshalBinary(saved))
	fresh, _ := replicationKeysForTest(t, dir, backupMaster)
	enc, err := fresh.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.NoError(err)

	raw, wrapped, err := enc.Keys.Generate(ctx)
	r.NoError(err)
	r.Contains(wrapped, "."+settings.SeedSalt+".")
	nameKey, err := enc.Keys.Unwrap(ctx, settings.WrappedNameKey)
	r.NoError(err)
	r.False(bytes.Contains(saved, nameKey))
	r.False(bytes.Contains(saved, []byte(base64.StdEncoding.EncodeToString(nameKey))))

	t.Log("A new replication reuses the naming key returned by destination inspection")
	writer.inspectDestination = func(ctx context.Context, got entity.UniversalReplicationID, enc *copy.Encryption) (string, error) {
		r.Equal(id, got)
		_, err := enc.Keys.Unwrap(ctx, settings.WrappedNameKey)
		return settings.WrappedNameKey, err
	}
	r.NoError(writer.prepare(ctx, id, entity.ModeMigration, &next, backupPassphrase))
	r.NotEqual(settings.SeedSalt, next.SeedSalt)
	r.Equal(settings.WrappedNameKey, next.WrappedNameKey)

	enc, err = fresh.resolve(ctx, id, 1, entity.ModeMigration, &next)
	r.NoError(err)
	keys := enc.Keys
	previous, err := keys.Unwrap(ctx, settings.WrappedNameKey)
	r.NoError(err)
	r.True(bytes.Equal(nameKey, previous))
	previous, err = keys.Unwrap(ctx, wrapped)
	r.NoError(err)
	r.True(bytes.Equal(raw, previous))

	t.Log("A separate reader has the same passphrase in a file and no master password")
	path := filepath.Join(dir, backupKeyFile)
	r.NoError(os.WriteFile(path, []byte(backupPassphrase), backupKeyFileMode))
	reader, _ := replicationKeysForTest(t, dir, "")
	read := entity.ReplicationEncryption{
		Format:    entity.FormatAuto,
		DeriveKey: true,
		Decrypt:   true,
	}
	r.NoError(reader.prepare(ctx, id, entity.ModeMigration, &read, backupKeyReference))
	r.Empty(read.SeedSalt)
	r.Zero(reader.cache.Len(), "an add can still fail before the policy is stored")

	enc, err = reader.resolve(ctx, id, 1, entity.ModeMigration, &read)
	r.NoError(err)
	got, err := enc.Keys.Unwrap(ctx, wrapped)
	r.NoError(err)
	r.True(bytes.Equal(raw, got))
	r.Equal(1, reader.cache.Len())

	r.NoError(os.WriteFile(path, []byte(backupPassphrase+"\n"), backupKeyFileMode))
	_, err = reader.resolve(ctx, id, 1, entity.ModeMigration, &read)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), backupPassphrase)

	t.Log("The saved naming key, salt and derivation choice are authenticated")
	restored.WrappedNameKey = wrapped
	_, err = fresh.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	restored.WrappedNameKey = settings.WrappedNameKey
	restored.SeedSalt = copy.NewSeedSalt()
	_, err = fresh.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	restored.SeedSalt = ""
	restored.DeriveKey = false
	_, err = fresh.resolve(ctx, id, 1, entity.ModeMigration, &restored)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestTransitKeyUsesConfiguredProvider(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		role := req.Header.Get(vaultapi.AuthHeaderName)
		if role == "task" && req.RequestURI != "/v1/transit/decrypt/encrypted-backup" {
			t.Error("a cold task must reuse the saved key without requesting metadata or a new key")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch req.RequestURI {
		case "/v1/transit/keys/encrypted-backup":
			_, _ = io.WriteString(w, transitKeyMetadata)
		case "/v1/transit/datakey/plaintext/encrypted-backup":
			if role == "read-only" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = io.WriteString(w, transitGenerated)
		case "/v1/transit/decrypt/encrypted-backup":
			switch role {
			case "mismatch":
				_, _ = io.WriteString(w, transitMismatched)
			case "generate":
				w.WriteHeader(http.StatusForbidden)
			default:
				_, _ = io.WriteString(w, transitUnwrapped)
			}
		default:
			t.Error("unexpected Vault operation")
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	cfg := credentials.Config{
		Type:      credentials.Vault,
		Address:   server.URL,
		Mount:     "transit",
		TokenFile: filepath.Join(dir, "token"),
		CAFile:    filepath.Join(dir, "ca"),
	}
	ca := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: server.Certificate().Raw,
	})
	r.NoError(os.WriteFile(cfg.CAFile, ca, backupKeyFileMode))
	providers := credentials.Providers{"backupKeys": cfg}
	keys, id := replicationKeysWithProviders(t, "", providers)

	t.Log("The resolver loaded the CA at startup, so creating a replication can reuse the client")
	r.NoError(os.Remove(cfg.CAFile))
	settings := entity.ReplicationEncryption{
		Format:  entity.FormatChorusV1,
		Cipher:  entity.DefaultCipher,
		Transit: true,
	}
	hidden := settings
	hidden.ObfuscateNames = true

	t.Log("Reject an invalid destination before accessing the token or listing objects")
	invalid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("owner", "source", "data", "target", "ab"))
	r.ErrorIs(keys.prepare(ctx, invalid, entity.ModeMigration, &hidden, transitReference), dom.ErrInvalidArg)

	r.NoError(os.WriteFile(cfg.TokenFile, []byte("generate"), backupKeyFileMode))
	r.NoError(keys.prepare(ctx, id, entity.ModeMigration, &settings, transitReference))
	r.Empty(settings.WrappedNameKey)
	backup := settings
	r.ErrorIs(keys.prepare(ctx, id, entity.ModeBackup, &backup, transitReference), dom.ErrCredentialsUnavailable, "even a visible backup must read saved settings")

	t.Log("A recreated Transit replication must check the encrypted bucket again on every Worker")
	resolve := func(generation int64) *copy.Encryption {
		enc, err := keys.resolve(ctx, id, generation, entity.ModeMigration, &settings)
		r.NoError(err)
		return enc
	}
	first := resolve(1)
	r.Same(first, resolve(1))
	r.NotSame(first, resolve(3))

	t.Log("A naming key must unwrap successfully and match the generated bytes")
	r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &hidden, transitReference), dom.ErrCredentialsUnavailable)
	r.Empty(hidden.WrappedNameKey)
	r.NoError(os.WriteFile(cfg.TokenFile, []byte("mismatch"), backupKeyFileMode))
	r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &hidden, transitReference), dom.ErrCredentialsUnavailable)
	r.Empty(hidden.WrappedNameKey)
	r.NoError(os.WriteFile(cfg.TokenFile, []byte("writer"), backupKeyFileMode))
	r.NoError(keys.prepare(ctx, id, entity.ModeMigration, &hidden, transitReference))
	r.Equal("vault:v1:example", hidden.WrappedNameKey)

	t.Log("A recreated backup needs write access even if the naming key already exists")
	keys.inspectDestination = func(context.Context, entity.UniversalReplicationID, *copy.Encryption) (string, error) {
		return retainedNameKey, nil
	}
	backup.ObfuscateNames = true
	r.NoError(os.WriteFile(cfg.TokenFile, []byte("read-only"), backupKeyFileMode))
	r.ErrorIs(keys.prepare(ctx, id, entity.ModeBackup, &backup, transitReference), dom.ErrCredentialsUnavailable)
	r.NoError(os.WriteFile(cfg.TokenFile, []byte("writer"), backupKeyFileMode))
	r.NoError(keys.prepare(ctx, id, entity.ModeBackup, &backup, transitReference))
	r.Equal(retainedNameKey, backup.WrappedNameKey)

	t.Log("Another Worker can reopen the saved envelope with task permissions")
	r.NoError(os.WriteFile(cfg.CAFile, ca, backupKeyFileMode))
	r.NoError(os.WriteFile(cfg.TokenFile, []byte("task"), backupKeyFileMode))
	fresh, _ := replicationKeysWithProviders(t, "", providers)
	cold, err := fresh.resolve(ctx, id, 1, entity.ModeMigration, &hidden)
	r.NoError(err)
	nameKey, err := cold.Keys.Unwrap(ctx, cold.Options.WrappedNameKey)
	r.NoError(err)
	r.True(bytes.Equal(make([]byte, 32), nameKey))
}

func TestTransitProviderAfterRestart(t *testing.T) {
	r := require.New(t)
	dir := t.TempDir()
	settings := entity.ReplicationEncryption{
		Format:       entity.FormatChorusV1,
		Cipher:       entity.DefaultCipher,
		Transit:      true,
		KeyReference: transitReference,
		TransitMount: "https://vault.example.org/transit",
	}
	cfg := credentials.Config{
		Type:      credentials.Vault,
		Address:   "https://vault.example.org/",
		Mount:     "transit",
		TokenFile: filepath.Join(dir, "writer"),
	}
	resolve := func() error {
		keys, id := replicationKeysWithProviders(t, "", credentials.Providers{"backupKeys": cfg})
		_, err := keys.resolve(t.Context(), id, 1, entity.ModeMigration, &settings)
		return err
	}
	r.NoError(resolve())
	cfg.TokenFile = filepath.Join(dir, "new-token")
	r.NoError(resolve())
	cfg.Mount = "replication"
	r.ErrorIs(resolve(), dom.ErrCredentialsUnavailable)
	cfg.Mount = "transit"
	cfg.Address = "https://vault-secondary.example.org"
	r.ErrorIs(resolve(), dom.ErrCredentialsUnavailable)
}

func TestInvalidReplicationKeys(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	dir := t.TempDir()
	keys, id := replicationKeysForTest(t, dir, backupMaster)
	for name, source := range map[string]string{
		"short":   "password",
		"encoded": base64.StdEncoding.EncodeToString([]byte(backupKey)),
		"unknown": "${other:/key}",
		"missing": backupKeyReference,
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			settings := entity.ReplicationEncryption{
				Format: entity.FormatChorusV1,
				Cipher: entity.DefaultCipher,
			}
			err := keys.prepare(t.Context(), id, entity.ModeMigration, &settings, source)
			r.Error(err)
			r.NotContains(err.Error(), source)
			r.Empty(settings.Sealed)
		})
	}
	for _, master := range []string{
		"",
		"too-short",
	} {
		worker, _ := replicationKeysForTest(t, dir, master)
		settings := entity.ReplicationEncryption{
			Format: entity.FormatChorusV1,
			Cipher: entity.DefaultCipher,
		}
		err := worker.prepare(ctx, id, entity.ModeMigration, &settings, backupKey)
		r.ErrorIs(err, dom.ErrInvalidArg)
		r.Contains(err.Error(), "masterPassword")
		r.Empty(settings.Sealed)
		settings.DeriveKey = true
		err = worker.prepare(ctx, id, entity.ModeMigration, &settings, backupPassphrase)
		r.ErrorIs(err, dom.ErrInvalidArg)
		r.Empty(settings.Sealed)
	}
	t.Run("invalid passphrase settings", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		seed := entity.ReplicationEncryption{
			Format:    entity.FormatAuto,
			DeriveKey: true,
			Decrypt:   true,
		}
		r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &seed, ""), dom.ErrInvalidArg)
		empty := seed
		r.NoError(os.WriteFile(filepath.Join(dir, backupKeyFile), nil, backupKeyFileMode))
		r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &empty, backupKeyReference), dom.ErrCredentialsUnavailable)
		seed.Transit = true
		r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &seed, backupKeyReference), dom.ErrInvalidArg)
	})
	for _, source := range []string{
		backupKey,
		backupKeyReference,
		"${files:/keys/example:name}",
	} {
		settings := entity.ReplicationEncryption{
			Format:  entity.FormatChorusV1,
			Cipher:  entity.DefaultCipher,
			Transit: true,
		}
		r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &settings, source), dom.ErrInvalidArg)
	}
	badFormat := entity.ReplicationEncryption{
		Format: "chorus-v2",
		Cipher: entity.DefaultCipher,
	}
	r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &badFormat, backupKey), dom.ErrInvalidArg)
	bad := entity.ReplicationEncryption{
		Format: entity.FormatChorusV1,
		Cipher: "unknown",
	}
	r.ErrorIs(keys.prepare(ctx, id, entity.ModeMigration, &bad, backupKey), dom.ErrInvalidArg)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	bad.Cipher = entity.DefaultCipher
	r.ErrorIs(keys.prepare(cancelled, id, entity.ModeMigration, &bad, strings.Repeat("x", len(backupKey))), context.Canceled)
}

type endpointAlias struct {
	address string
	alias   string
}

func TestReplicationEncryptionValidation(t *testing.T) {
	r := require.New(t)
	stores := map[string]*s3.Storage{
		"main":  {StorageAddress: s3.StorageAddress{Address: "https://objects.example.org"}},
		"alias": {StorageAddress: s3.StorageAddress{Address: "https://OBJECTS.example.org.:443/"}},
		"other": {StorageAddress: s3.StorageAddress{Address: "https://objects.example.org:9000"}},
	}
	validate := func(id entity.UniversalReplicationID) error { return validateEncryptionStores(stores, id) }
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("admin", "main", "other"))
	r.NoError(validate(id))
	id = entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("admin", "main", "swift"))
	r.ErrorIs(validate(id), dom.ErrInvalidArg)
	id = entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("admin", "main", "alias"))
	r.ErrorIs(validate(id), dom.ErrInvalidArg)
	id = entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("admin", "main", "photos", "alias", "photos"))
	r.ErrorIs(validate(id), dom.ErrInvalidArg)
	id = entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("admin", "main", "photos", "alias", "archive"))
	r.NoError(validate(id))

	for _, tc := range []endpointAlias{
		{
			address: "http://[::1]:9000",
			alias:   "http://[0:0:0:0:0:0:0:1]:9000",
		},
		{
			address: "http://127.0.0.1:09000",
			alias:   "http://127.0.0.1:9000",
		},
		{
			address: "http://127.0.0.1:9000",
			alias:   "http://[::ffff:127.0.0.1]:9000",
		},
	} {
		t.Run(tc.alias, func(t *testing.T) {
			r := require.New(t)
			stores["main"].Address = tc.address
			stores["alias"].Address = tc.alias
			r.NoError(validate(id))
			user := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("admin", "main", "alias"))
			r.ErrorIs(validate(user), dom.ErrInvalidArg)
		})
	}
}
