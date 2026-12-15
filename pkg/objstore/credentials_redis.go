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

package objstore

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"golang.org/x/crypto/argon2"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

const (
	kdfMemoryKiB  = 64 * 1024
	kdfIterations = 3
	kdfKeyBytes   = 32 // AES-256
)

// Each type:storage:alias field holds the original S3 or Swift JSON, either
// in plaintext or as base64(nonce + AES-GCM ciphertext). All bindings share
// one version counter. Encrypted hashes store parallelism:base64(salt) or,
// for older deployments, just base64(salt).
const (
	redisHashKey       = "chorus:dynamic_creds"
	redisHFieldVersion = "version"
	redisHFieldSalt    = "salt"
	redisSaltBytes     = 16

	// Argon2 parallelism is part of the key and must be the same on every host.
	kdfParallelism = 4
)

type redisCredentialScope struct {
	kind   dom.StorageType
	legacy bool
}

type redisCredentialProvider struct {
	lastFullRead time.Time

	client redis.UniversalClient
	scopes map[string]redisCredentialScope

	loads    map[string]*credentialLoad
	salt     string
	key      []byte
	settings RedisCredentialConfig

	// A credentialSource serializes loads and writes.
	version      int64
	fullInterval time.Duration
	incomplete   bool
	hasLegacy    bool

	keyMutex sync.Mutex
}

func (r *redisCredentialProvider) bind(name string, storage Storage, view *credentialView, settings RedisCredentialConfig) {
	// Resolution already checked that all bindings use the same encryption settings.
	if len(r.scopes) == 0 {
		r.settings = settings
	}

	r.settings.PollInterval = min(r.settings.PollInterval, settings.PollInterval)
	r.scopes[name] = redisCredentialScope{
		kind:   storage.Type,
		legacy: !view.managed,
	}

	if view.managed {
		view.maxStale = settings.MaxStale
		if r.fullInterval == 0 || settings.MaxStale < r.fullInterval {
			r.fullInterval = settings.MaxStale
		}
		return
	}

	// Legacy discovery splits at the first colon, unlike direct alias lookup.
	r.hasLegacy = true
	view.discoverRecords = !strings.Contains(name, ":")
	view.configured = make(map[string]*credentialAlias)
	for alias, record := range configuredCredentials(storage) {
		view.configured[alias] = &credentialAlias{pair: record.pair}
	}
}

func (r *redisCredentialProvider) start(ctx context.Context, source *credentialSource) error {
	if len(r.scopes) == 0 {
		return nil
	}
	if r.client == nil {
		return fmt.Errorf("%w: Redis connection is required for Redis credentials", dom.ErrInvalidStorageConfig)
	}

	if r.hasLegacy {
		if err := r.initialize(ctx); err != nil {
			return fmt.Errorf("unable to initialize credential encryption: %w", err)
		}

		// A broken named binding must not prevent a legacy storage from starting.
		reportLegacy := func(_ string, view *credentialView) bool {
			return !view.managed
		}
		if err := source.refreshViews(ctx, reportLegacy); err != nil {
			return fmt.Errorf("unable to load legacy Redis credentials: %w", err)
		}
	}

	if r.settings.DisableEncryption {
		zerolog.Ctx(ctx).Warn().Msg("credential encryption is disabled for Redis")
	}

	go source.poll(ctx, r.settings.PollInterval, !r.hasLegacy)
	return nil
}

func (r *redisCredentialProvider) initialize(ctx context.Context) error {
	if r.settings.DisableEncryption {
		return nil
	}

	stored, err := getOrCreateSalt(ctx, r.client)
	if err != nil {
		return fmt.Errorf("unable to initialize Redis credential salt: %w", err)
	}

	// Legacy replicas derive their key on startup, even when there are no pairs yet.
	_, err = r.keyForSalt(ctx, stored)
	return err
}

func (r *redisCredentialProvider) readPair(ctx context.Context, storage, alias string) (credentialRecord, error) {
	scope, ok := r.scopes[storage]
	if !ok {
		return credentialRecord{}, dom.ErrNotFound
	}

	field := credsToRedisField(scope.kind, storage, alias)
	value, err := r.client.HGet(ctx, redisHashKey, field).Result()
	if errors.Is(err, redis.Nil) {
		return credentialRecord{}, dom.ErrNotFound
	}
	if err != nil {
		return credentialRecord{}, fmt.Errorf("unable to read Redis credential: %w", redisCredentialReadError(err))
	}

	var salt string
	if !r.settings.DisableEncryption {
		salt, err = r.client.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
		if err != nil {
			return credentialRecord{}, fmt.Errorf("unable to read Redis credential salt: %w", redisCredentialReadError(err))
		}
	}

	return r.decode(ctx, scope, value, salt)
}

func (r *redisCredentialProvider) load(ctx context.Context) (map[string]*credentialLoad, error) {
	version, err := r.client.HGet(ctx, redisHashKey, redisHFieldVersion).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("unable to read Redis credential version: %w", redisCredentialReadError(err))
	}

	// A restored backup can have the same version but different credentials.
	fullCheckDue := r.fullInterval > 0 && time.Since(r.lastFullRead) >= r.fullInterval
	if r.loads != nil && r.version == version && !fullCheckDue && !r.incomplete {
		return r.loads, nil
	}

	hash, err := r.client.HGetAll(ctx, redisHashKey).Result()
	if err != nil {
		// Once the version changes, a failed load cannot establish that the old pairs still exist.
		return nil, fmt.Errorf("unable to load Redis credentials: %w", dom.ErrCredentialsUnavailable)
	}

	// Publish the version read with the pairs, even if a writer raced the initial HGET.
	version = 0
	if raw, ok := hash[redisHFieldVersion]; ok {
		version, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid Redis credential version: %w", dom.ErrCredentialsUnavailable)
		}
	}

	loads := make(map[string]*credentialLoad, len(r.scopes))
	for storage := range r.scopes {
		loads[storage] = &credentialLoad{records: make(map[string]credentialRecord)}
	}

	incomplete := false
	for field, value := range hash {
		if field == redisHFieldVersion || field == redisHFieldSalt {
			continue
		}

		kind, remainder, ok := strings.Cut(field, ":")
		if !ok {
			return nil, fmt.Errorf("invalid Redis credential field: %w", dom.ErrCredentialsUnavailable)
		}

		// Both legacy storage names and aliases can contain colons. Try every
		// split so a field like "S3:source:archive:user" keeps both lookups.
		for index, separator := range remainder {
			if separator != ':' {
				continue
			}

			storage := remainder[:index]
			scope, found := r.scopes[storage]
			if !found || string(scope.kind) != kind {
				continue
			}

			alias := remainder[index+1:]
			load := loads[storage]
			r.loadRecord(ctx, load, scope, alias, value, hash[redisHFieldSalt])
			incomplete = incomplete || load.err != nil
		}
	}

	r.version = version
	r.loads = loads
	r.lastFullRead = time.Now()
	r.incomplete = incomplete
	return loads, nil
}

func (r *redisCredentialProvider) loadRecord(
	ctx context.Context, load *credentialLoad, scope redisCredentialScope, alias, value, salt string,
) {
	// Legacy bindings publish the entire storage or retain their previous snapshot.
	if scope.legacy && load.err != nil {
		return
	}

	record, err := r.decode(ctx, scope, value, salt)
	if err == nil {
		load.records[alias] = record
		return
	}

	load.err = err
	if load.unreadable == nil {
		load.unreadable = make(map[string]struct{})
	}
	load.unreadable[alias] = struct{}{}
}

// Expose the retry classification without including the Redis reply in logs.
func redisCredentialReadError(err error) error {
	_, networkError := errors.AsType[net.Error](err)
	if networkError || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded) || redis.IsLoadingError(err) ||
		redis.IsTryAgainError(err) || redis.IsMasterDownError(err) {
		return errCredentialTemporary
	}
	return dom.ErrCredentialsUnavailable
}

func (r *redisCredentialProvider) decode(ctx context.Context, scope redisCredentialScope, value, salt string) (credentialRecord, error) {
	key, err := r.keyForSalt(ctx, salt)
	if err != nil {
		return credentialRecord{}, fmt.Errorf("invalid Redis credential salt: %w", dom.ErrCredentialsUnavailable)
	}

	plaintext, err := decryptCredential(value, key)
	if err != nil {
		return credentialRecord{}, fmt.Errorf("unable to decode Redis credential: %w", dom.ErrCredentialsUnavailable)
	}

	// Released Redis records were decoded without validating the pair.
	var record credentialRecord
	switch scope.kind {
	case dom.S3:
		err = json.Unmarshal(plaintext, &record.pair.s3)
		if err == nil && !scope.legacy {
			err = record.pair.s3.Validate()
		}

	case dom.Swift:
		err = json.Unmarshal(plaintext, &record.pair.swift)
		if err == nil && !scope.legacy {
			err = record.pair.swift.Validate()
		}
	}

	if err != nil {
		return credentialRecord{}, fmt.Errorf("invalid Redis credential record: %w", dom.ErrCredentialsUnavailable)
	}
	return record, nil
}

func (r *redisCredentialProvider) writeKey(ctx context.Context) ([]byte, error) {
	if r.settings.DisableEncryption {
		return nil, nil
	}

	rawSalt, err := r.client.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}

	if errors.Is(err, redis.Nil) {
		rawSalt, err = getOrCreateSalt(ctx, r.client)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, fmt.Errorf("unable to prepare Redis credential salt: %w", redisCredentialWriteError(err))
	}

	key, err := r.keyForSalt(ctx, rawSalt)
	if err != nil {
		return nil, fmt.Errorf("invalid Redis credential salt: %w", dom.ErrCredentialsUnavailable)
	}
	return key, nil
}

func (r *redisCredentialProvider) writePair(
	ctx context.Context, storage, alias string, pair credentialPair, _ int64,
) (credentialRevision, error) {
	scope := r.scopes[storage]
	key, err := r.writeKey(ctx)
	if err != nil {
		return credentialRevision{}, err
	}

	var encoded string
	if scope.kind == dom.Swift {
		encoded, err = encryptCredential(pair.swift, key)
	} else {
		encoded, err = encryptCredential(pair.s3, key)
	}
	if err != nil {
		return credentialRevision{}, fmt.Errorf("unable to encode Redis credential: %w", dom.ErrInternal)
	}

	field := credsToRedisField(scope.kind, storage, alias)
	tx := r.client.TxPipeline()
	tx.HSet(ctx, redisHashKey, field, encoded)
	tx.HIncrBy(ctx, redisHashKey, redisHFieldVersion, 1)

	if err := ctx.Err(); err != nil {
		return credentialRevision{}, err
	}

	// Verify from the hash on the next load. A partial write can change the
	// pair without advancing the version, even if the caller lost the reply.
	r.loads = nil
	commands, err := tx.Exec(ctx)
	if err == nil {
		return credentialRevision{}, nil
	}

	// EXECABORT confirms that nothing ran. The denied command carries the ACL error.
	if redis.IsExecAbortError(err) {
		for _, cmd := range commands {
			if redis.IsPermissionError(cmd.Err()) || redis.IsAuthError(cmd.Err()) {
				return credentialRevision{}, fmt.Errorf("unable to queue Redis %s: %w", cmd.Name(), dom.ErrCredentialsWriteDenied)
			}
		}
	}

	// A refused MULTI can leave the following pipelined commands running individually.
	if redis.IsPermissionError(err) || redis.IsAuthError(err) {
		return credentialRevision{}, errCredentialTransactionDenied
	}
	return credentialRevision{}, fmt.Errorf("unable to execute Redis credential transaction: %w", dom.ErrCredentialsUnavailable)
}

func redisCredentialWriteError(err error) error {
	if redis.IsPermissionError(err) || redis.IsAuthError(err) {
		return dom.ErrCredentialsWriteDenied
	}
	return dom.ErrCredentialsUnavailable
}

func (r *redisCredentialProvider) keyForSalt(ctx context.Context, encoded string) ([]byte, error) {
	if r.settings.DisableEncryption {
		return nil, nil
	}

	r.keyMutex.Lock()
	defer r.keyMutex.Unlock()

	if r.key != nil && r.salt == encoded {
		return r.key, nil
	}

	salt, parallelism, err := parseRedisSalt(ctx, encoded)
	if err != nil {
		return nil, fmt.Errorf("invalid Redis credential salt: %w", err)
	}

	r.key = deriveKey(r.settings.MasterPassword, salt, parallelism)
	r.salt = encoded
	return r.key, nil
}

// getOrCreateSalt is a write operation, used only for a writable binding.
func getOrCreateSalt(ctx context.Context, redisClient redis.UniversalClient) (string, error) {
	salt := make([]byte, redisSaltBytes)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("unable to generate Redis credential salt: %w", err)
	}

	encoded := strconv.Itoa(kdfParallelism) + ":" + base64.StdEncoding.EncodeToString(salt)
	if err := redisClient.HSetNX(ctx, redisHashKey, redisHFieldSalt, encoded).Err(); err != nil {
		return "", fmt.Errorf("unable to set Redis credential salt: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	// Another replica may have initialized the hash first.
	stored, err := redisClient.HGet(ctx, redisHashKey, redisHFieldSalt).Result()
	if err != nil {
		return "", fmt.Errorf("unable to read Redis credential salt: %w", err)
	}
	return stored, nil
}

func parseRedisSalt(ctx context.Context, encoded string) ([]byte, uint8, error) {
	if encoded == "" {
		return nil, 0, fmt.Errorf("%w: missing Redis credential salt", dom.ErrInternal)
	}

	// A salt without a colon predates the stored parallelism value.
	parallelismStr, saltB64, found := strings.Cut(encoded, ":")
	var parallelism uint8
	if found {
		p, err := strconv.ParseUint(parallelismStr, 10, 8)
		if err != nil || p == 0 {
			return nil, 0, fmt.Errorf("%w: invalid KDF parallelism in the Redis credential salt", dom.ErrInternal)
		}
		parallelism = uint8(p)
	} else {
		saltB64 = encoded
		parallelism = legacyKDFParallelism(runtime.NumCPU())
		zerolog.Ctx(ctx).Warn().Uint8("kdf_parallelism", parallelism).
			Msg("dynamic credentials encryption key is derived with host CPU count: hosts with different CPU count cannot decrypt each other's credentials")
	}

	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to decode salt from base64: %w", err)
	}
	return salt, parallelism, nil
}

// Match the old CPU count truncation exactly. A zero value made Argon2 panic,
// so no existing key can depend on it.
func legacyKDFParallelism(numCPU int) uint8 {
	if p := uint8(numCPU); p != 0 {
		return p
	}
	return kdfParallelism
}

func deriveKey(masterPassword string, salt []byte, parallelism uint8) []byte {
	return argon2.IDKey([]byte(masterPassword), salt, kdfIterations, kdfMemoryKiB, parallelism, kdfKeyBytes)
}

func credsToRedisField(kind dom.StorageType, storage, user string) string {
	return string(kind) + ":" + storage + ":" + user
}

// Marshal the domain type directly to preserve the field names in released Redis hashes.
func encryptCredential[T s3.CredentialsV4 | swift.Credentials](credentials T, key []byte) (string, error) {
	plaintext, err := json.Marshal(credentials)
	if err != nil || key == nil {
		return string(plaintext), err
	}

	aesgcm, err := credentialCipher(key)
	if err != nil {
		return "", err
	}

	nonce := make([]byte, aesgcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}

	ciphertext := aesgcm.Seal(nonce, nonce, plaintext, nil)
	return base64.StdEncoding.EncodeToString(ciphertext), nil
}

func decryptCredential(value string, key []byte) ([]byte, error) {
	if key == nil {
		return []byte(value), nil
	}

	ciphertext, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, err
	}

	aesgcm, err := credentialCipher(key)
	if err != nil {
		return nil, err
	}

	nonceSize := aesgcm.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, fmt.Errorf("%w: ciphertext too short", dom.ErrInvalidArg)
	}
	return aesgcm.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], nil)
}

func credentialCipher(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
