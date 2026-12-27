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
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/url"
	"strings"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/semaphore"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/worker/copy"
)

// The API prepares the replication credentials before storing the policy.
// Workers cache keys by replication, mode and settings. The cache key also
// includes a digest of the resolved input for local keys or the replication
// generation for Transit.

const maxReplicationKeys = 256

type inspectDestinationFunc func(context.Context, entity.UniversalReplicationID, *copy.Encryption) (string, error)

type replicationKeys struct {
	backupPrefix       string
	inspectDestination inspectDestinationFunc
	stores             map[string]*s3.Storage
	lookup             func() *credentials.Lookup
	credentials        objstore.DynamicCredentialsConfig
	cache              *lru.Cache[replicationKeyID, *copy.Encryption]
	derive             *semaphore.Weighted
}

type replicationKeyID struct {
	mode       entity.ReplicationMode
	id         entity.UniversalReplicationID
	settings   entity.ReplicationEncryption
	generation int64
	input      [sha256.Size]byte
}

func newReplicationKeys(cfg *Config, lookup func() *credentials.Lookup, inspectDestination inspectDestinationFunc) (*replicationKeys, error) {
	cache, err := lru.New[replicationKeyID, *copy.Encryption](maxReplicationKeys)
	if err != nil {
		return nil, err
	}

	return &replicationKeys{
		backupPrefix:       cfg.Worker.BackupPrefix,
		inspectDestination: inspectDestination,
		stores:             cfg.Storage.S3Storages(),
		lookup:             lookup,
		credentials:        cfg.Storage.DynamicCredentials,
		cache:              cache,
		derive:             semaphore.NewWeighted(1),
	}, nil
}

func (k *replicationKeys) validate(id entity.UniversalReplicationID, settings *entity.ReplicationEncryption) error {
	if !settings.ValidFormat() {
		return fmt.Errorf("%w: unsupported encryption format", dom.ErrInvalidArg)
	}
	if settings.DeriveKey && settings.Transit {
		return fmt.Errorf("%w: passphrase derivation requires a local key", dom.ErrInvalidArg)
	}
	if settings.SeedSalt != "" && (!settings.DeriveKey || settings.Decrypt) {
		return fmt.Errorf("%w: unexpected replication passphrase salt", dom.ErrInvalidArg)
	}
	if settings.Decrypt && settings.ObfuscateNames || !settings.ObfuscateNames && settings.WrappedNameKey != "" {
		return fmt.Errorf("%w: unexpected replication naming key settings", dom.ErrInvalidArg)
	}
	return validateEncryptionStores(k.stores, id)
}

// prepare runs before the policy is stored. A literal is never passed to
// Redis. A reference is resolved again for each task using the usual cache TTL.
func (k *replicationKeys) prepare(ctx context.Context, id entity.UniversalReplicationID,
	mode entity.ReplicationMode, settings *entity.ReplicationEncryption, key string) error {
	if err := k.validate(id, settings); err != nil {
		return err
	}
	if bucket, ok := id.AsBucketID(); ok {
		if err := s3.ValidateBucketName(bucket.ToBucket); err != nil {
			return fmt.Errorf("invalid encryption destination: %w", err)
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if !settings.Decrypt && !copy.ValidRecordCipher(settings.Cipher) {
		return fmt.Errorf("%w: unsupported encryption cipher", dom.ErrInvalidArg)
	}

	if settings.Transit {
		return k.prepareTransit(ctx, id, mode, settings, key)
	}

	inline, literal := credentials.Literal(key)
	if !literal {
		settings.KeyReference = key
	}
	material, err := k.keyMaterial(ctx, settings.KeyReference)
	if err != nil {
		return err
	}

	// Release the permit before inspecting the destination. An older backup
	// may need another derivation using the salt stored in its records.
	if err := k.derive.Acquire(ctx, 1); err != nil {
		return err
	}
	if settings.DeriveKey && !settings.Decrypt {
		settings.SeedSalt = copy.NewSeedSalt()
	}
	resolved, err := k.openReplicationKeys(ctx, mode, *settings, material, inline)
	if err != nil {
		k.derive.Release(1)
		return err
	}
	aead, salt, err := objstore.NewCredentialCipher(ctx, material, "")
	k.derive.Release(1)
	if err != nil {
		return err
	}

	if err := k.prepareDestination(ctx, id, mode, settings, resolved.Keys); err != nil {
		return err
	}

	settings.Salt = salt
	binding, err := keyBinding(id, *settings)
	if err != nil {
		return err
	}
	settings.Sealed = base64.StdEncoding.EncodeToString(aead.Seal(nil, nil, []byte(inline), binding))

	// Readers and writers that open previous records retain the passphrase for prior salts.
	// Only cache it on first use, after policy creation has succeeded.
	if settings.DeriveKey && (settings.Decrypt || settings.ObfuscateNames || mode == entity.ModeBackup) {
		return nil
	}

	resolved.Options = *settings
	k.cache.Add(replicationKeyID{
		mode:     mode,
		id:       id,
		settings: *settings,
		input:    sha256.Sum256([]byte(material)),
	}, resolved)
	return nil
}

func (k *replicationKeys) prepareTransit(ctx context.Context, id entity.UniversalReplicationID,
	mode entity.ReplicationMode, settings *entity.ReplicationEncryption, key string) error {
	keys, err := k.lookup().TransitKey(ctx, key)
	if err != nil {
		return err
	}

	err = keys.Validate(ctx, credentials.TransitOperations{
		Generate: !settings.Decrypt,
		Unwrap:   settings.Decrypt || settings.ObfuscateNames || mode == entity.ModeBackup,
	})
	if err != nil {
		return err
	}
	if err := k.prepareDestination(ctx, id, mode, settings, keys); err != nil {
		return err
	}

	settings.KeyReference = key
	settings.TransitMount = keys.Mount()
	return nil
}

func (k *replicationKeys) checkRestore(ctx context.Context, id entity.UniversalReplicationID, settings *entity.ReplicationEncryption) error {
	reader, err := k.resolve(ctx, id, 0, entity.ModeRestore, settings)
	if err != nil {
		return err
	}
	_, err = k.inspectDestination(ctx, id, reader)
	return err
}

func (k *replicationKeys) prepareDestination(ctx context.Context, id entity.UniversalReplicationID,
	mode entity.ReplicationMode, settings *entity.ReplicationEncryption, keys copy.DataKeys) error {
	if !settings.ObfuscateNames && mode != entity.ModeBackup {
		return nil
	}

	reader := k.encryption(mode, *settings)
	reader.Keys = keys
	wrapped, err := k.inspectDestination(ctx, id, reader)
	if err != nil {
		return err
	}
	if !settings.Transit && (wrapped != "" || !settings.ObfuscateNames) {
		settings.WrappedNameKey = wrapped
		return nil
	}

	raw, generated, err := keys.Generate(ctx)
	if err != nil {
		return fmt.Errorf("unable to generate a data key: %w", err)
	}
	defer clear(raw)

	// Reading a retained name key only proves that the token can decrypt.
	// A writer also needs to generate new data keys.
	recovered, err := keys.Unwrap(ctx, generated)
	if err != nil {
		return fmt.Errorf("unable to unwrap a data key: %w", err)
	}
	defer clear(recovered)
	if subtle.ConstantTimeCompare(raw, recovered) != 1 {
		return fmt.Errorf("%w: data key verification failed", dom.ErrCredentialsUnavailable)
	}
	if settings.ObfuscateNames {
		settings.WrappedNameKey = cmp.Or(wrapped, generated)
	}
	return nil
}

// Seal a literal under the Worker master password. For a reference, seal
// an empty value under the resolved key so a changed file or KV field
// cannot silently switch keys during replication.
func (k *replicationKeys) keyMaterial(ctx context.Context, reference string) (string, error) {
	if reference != "" {
		return k.lookup().Resolve(ctx, reference)
	}
	if err := k.credentials.ValidateMasterPassword(); err != nil {
		return "", fmt.Errorf("literal keys require storage.dynamicCredentials.masterPassword: %w", err)
	}
	return k.credentials.MasterPassword, nil
}

type replicationKeyBinding struct {
	Replication string
	Options     entity.ReplicationEncryption
}

func keyBinding(id entity.UniversalReplicationID, settings entity.ReplicationEncryption) ([]byte, error) {
	settings.Sealed = ""
	raw, err := json.Marshal(replicationKeyBinding{
		Replication: id.AsString(),
		Options:     settings,
	})
	if err != nil {
		return nil, err
	}

	// Field alignment can reorder Go structs between builds.
	binding := jsontext.Value(raw)
	if err := binding.Canonicalize(); err != nil {
		return nil, err
	}
	return binding, nil
}

func (k *replicationKeys) resolve(ctx context.Context, id entity.UniversalReplicationID, generation int64,
	mode entity.ReplicationMode, settings *entity.ReplicationEncryption) (*copy.Encryption, error) {
	if err := k.validate(id, settings); err != nil {
		return nil, err
	}
	if settings.ObfuscateNames && settings.WrappedNameKey == "" {
		return nil, fmt.Errorf("%w: missing wrapped object name key", dom.ErrCredentialsUnavailable)
	}

	cacheKey := replicationKeyID{
		mode:     mode,
		id:       id,
		settings: *settings,
	}
	if settings.Transit {
		// Transit has no per-policy salt. A recreated policy can have the
		// exact same settings but point at a bucket with different name settings.
		cacheKey.generation = generation
		if found, ok := k.cache.Get(cacheKey); ok {
			return found, nil
		}

		keys, err := k.lookup().TransitKey(ctx, settings.KeyReference)
		if err != nil {
			return nil, err
		}
		if keys.Mount() != settings.TransitMount {
			return nil, fmt.Errorf("%w: Vault Transit address or mount changed", dom.ErrCredentialsUnavailable)
		}

		resolved := k.encryption(mode, *settings)
		resolved.Keys = keys
		k.cache.Add(cacheKey, resolved)
		return resolved, nil
	}

	material, err := k.keyMaterial(ctx, settings.KeyReference)
	if err != nil {
		return nil, err
	}
	cacheKey.input = sha256.Sum256([]byte(material))
	if found, ok := k.cache.Get(cacheKey); ok {
		return found, nil
	}

	// Bound memory for Argon2 on a cold Worker.
	// Tasks with a hot key and all object transfers run independently.
	if err := k.derive.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer k.derive.Release(1)
	if found, ok := k.cache.Get(cacheKey); ok {
		return found, nil
	}

	if settings.Salt == "" || settings.Sealed == "" {
		return nil, fmt.Errorf("%w: missing replication credentials", dom.ErrCredentialsUnavailable)
	}
	aead, _, err := objstore.NewCredentialCipher(ctx, material, settings.Salt)
	if err != nil {
		return nil, err
	}
	binding, err := keyBinding(id, *settings)
	if err != nil {
		return nil, err
	}

	data, err := base64.StdEncoding.Strict().DecodeString(settings.Sealed)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid replication credentials", dom.ErrCredentialsUnavailable)
	}
	plain, err := aead.Open(nil, nil, data, binding)
	if err != nil {
		return nil, fmt.Errorf("%w: replication key or master password changed", dom.ErrCredentialsUnavailable)
	}

	resolved, err := k.openReplicationKeys(ctx, mode, *settings, material, string(plain))
	if err != nil {
		return nil, err
	}
	k.cache.Add(cacheKey, resolved)
	return resolved, nil
}

func (k *replicationKeys) encryption(mode entity.ReplicationMode, settings entity.ReplicationEncryption) *copy.Encryption {
	resolved := &copy.Encryption{
		Options: settings,
		Mode:    mode,
	}
	if mode != entity.ModeMigration {
		resolved.BackupPrefix = k.backupPrefix
	}
	return resolved
}

func (k *replicationKeys) openReplicationKeys(ctx context.Context, mode entity.ReplicationMode,
	settings entity.ReplicationEncryption, material, inline string) (*copy.Encryption, error) {
	resolved := k.encryption(mode, settings)
	key := inline
	if settings.KeyReference != "" {
		key = material
	}

	var err error
	switch {
	case settings.DeriveKey && settings.Decrypt:
		resolved.Keys, err = copy.NewSeedReader(key, k.derive)
	case settings.DeriveKey:
		var readLimit *semaphore.Weighted
		if settings.ObfuscateNames || mode != entity.ModeMigration {
			readLimit = k.derive
		}
		resolved.Keys, err = copy.NewSeedWriter(ctx, key, settings.SeedSalt, readLimit)
	default:
		resolved.Keys, err = copy.NewLocalKeys([]byte(key))
		if err != nil {
			return nil, fmt.Errorf("%w: replication requires a 32-byte key", dom.ErrInvalidArg)
		}
	}
	if err != nil {
		return nil, err
	}
	return resolved, nil
}

// Both API admission and task execution check the local Worker configuration.
// Two storage names can point at the same bucket, making a rescan encrypt its
// own output or overwrite the only encrypted copy during recovery.
func validateEncryptionStores(stores map[string]*s3.Storage, id entity.UniversalReplicationID) error {
	from := stores[id.FromStorage()]
	to := stores[id.ToStorage()]
	if from == nil || to == nil {
		return fmt.Errorf("%w: encryption requires S3 storages", dom.ErrInvalidArg)
	}
	if bucket, ok := id.AsBucketID(); ok && bucket.FromBucket != bucket.ToBucket {
		return nil
	}

	source := storageEndpoint(from)
	target := storageEndpoint(to)
	if source == "" || target == "" || source == target {
		return fmt.Errorf("%w: encryption requires distinct source and destination buckets", dom.ErrInvalidArg)
	}
	return nil
}

func storageEndpoint(storage *s3.Storage) string {
	address, err := url.Parse(storage.Address)
	if err != nil || address.Hostname() == "" {
		return ""
	}

	host := strings.TrimSuffix(strings.ToLower(address.Hostname()), ".")
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}

	port := address.Port()
	if port == "" {
		port = "80"
		if storage.IsSecure || address.Scheme == "https" {
			port = "443"
		}
	}
	return net.JoinHostPort(host, cmp.Or(strings.TrimLeft(port, "0"), "0"))
}
