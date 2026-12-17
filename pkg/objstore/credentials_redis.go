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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

// Redis stores a single hash in the metadata database. Each credential field
// is type:storage:alias. Its value is the original JSON, optionally encrypted.
// Only the version and salt are needed to check an unchanged hash.
const (
	redisHashKey       = "chorus:dynamic_creds"
	redisHFieldVersion = "version"
	redisHFieldSalt    = "salt"

	// A separate field prefix keeps S3:storage:team:laptop unambiguously
	// owned by the legacy user "team:laptop".
	redisS3Alias = "S3Alias"

	// Bound conflicts between replicas without retrying an uncertain EXEC.
	maxCredentialWriteAttempts = 16
)

type redisCredential struct {
	kind      dom.StorageType
	storage   string
	alias     string
	proxyOnly bool
}

func (key redisCredential) field() string {
	prefix := key.kind
	if key.proxyOnly {
		prefix = redisS3Alias
	}
	return credsToRedisField(prefix, key.storage, key.alias)
}

func credsToRedisField(kind dom.StorageType, storage, alias string) string {
	return fmt.Sprintf("%s:%s:%s", kind, storage, alias)
}

func parseRedisCredential(field string) (redisCredential, error) {
	name, rest, found := strings.Cut(field, ":")
	kind := dom.StorageType(name)
	if name == redisS3Alias {
		kind = dom.S3
	}
	if !found || kind != dom.S3 && kind != dom.Swift {
		return redisCredential{}, fmt.Errorf("%w: invalid Redis credential type", dom.ErrInternal)
	}

	// The published representation reserves the first two colons. Aliases
	// may contain additional colons but storage names cannot be disambiguated.
	storage, alias, found := strings.Cut(rest, ":")
	if !found || storage == "" || alias == "" {
		return redisCredential{}, fmt.Errorf("%w: invalid Redis credential field", dom.ErrInternal)
	}
	return redisCredential{
		kind:      kind,
		storage:   storage,
		alias:     alias,
		proxyOnly: name == redisS3Alias,
	}, nil
}

func (s *credsSvc) sync(ctx context.Context) error {
	return s.reconcile(ctx, false)
}

func (s *credsSvc) refresh(ctx context.Context) error {
	return s.reconcile(ctx, true)
}

func (s *credsSvc) reconcile(ctx context.Context, force bool) error {
	if err := s.writer.Acquire(ctx, 1); err != nil {
		return err
	}
	defer s.writer.Release(1)

	if !force && !s.reload {
		changed, err := s.revisionChanged(ctx)
		if err != nil || !changed {
			return err
		}
	}

	// After an uncertain write, a gap or an invalid snapshot, an equal version
	// alone cannot establish that the previously published aliases are valid.
	s.reload = true
	values, err := s.client.HGetAll(ctx, redisHashKey).Result()
	if err != nil {
		return fmt.Errorf("%w: unable to read the Redis credential hash", dom.ErrInternal)
	}
	next, err := s.decodeSnapshot(ctx, values)
	if err != nil {
		return err
	}

	s.publish(next)
	s.reload = false
	return nil
}

func (s *credsSvc) revisionChanged(ctx context.Context) (bool, error) {
	// A restored hash can have the same version but a different salt.
	// Pipeline HGETs to keep one round trip and the existing Redis read grants.
	pipe := s.client.Pipeline()
	counter := pipe.HGet(ctx, redisHashKey, redisHFieldVersion)
	var salt *redis.StringCmd
	if !s.config.DynamicCredentials.DisableEncryption {
		salt = pipe.HGet(ctx, redisHashKey, redisHFieldSalt)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return false, fmt.Errorf("%w: unable to read the Redis credential revision", dom.ErrInternal)
	}

	current := s.current.Load()
	version, err := counter.Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return false, fmt.Errorf("%w: invalid Redis credential version", dom.ErrInternal)
	}
	if version != current.version {
		return true, nil
	}
	if salt == nil {
		return false, nil
	}

	encoded, err := salt.Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return false, fmt.Errorf("%w: unable to read the Redis credential salt", dom.ErrInternal)
	}
	return encoded != current.encryption.salt, nil
}

func (s *credsSvc) decodeSnapshot(ctx context.Context, values map[string]string) (*credentialSnapshot, error) {
	next := s.configuredCredentials()
	if len(values) == 0 {
		return next, nil
	}

	if raw, ok := values[redisHFieldVersion]; ok {
		version, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || version < 0 {
			return nil, fmt.Errorf("%w: invalid Redis credential version", dom.ErrInternal)
		}
		next.version = version
	}

	encryption, err := s.encryptionFor(ctx, values[redisHFieldSalt])
	if err != nil {
		return nil, err
	}
	next.encryption = encryption

	for field, value := range values {
		if field == redisHFieldVersion || field == redisHFieldSalt {
			continue
		}

		key, err := parseRedisCredential(field)
		if err != nil {
			return nil, err
		}
		plaintext, err := encryption.decode(value)
		if err != nil {
			return nil, err
		}
		if err := s.applyRedisCredential(next, key, plaintext); err != nil {
			return nil, err
		}
	}
	return next, nil
}

// Verify every record before filtering by storage or inline alias. Otherwise
// a replica serving a subset could write with a different master password.
func (s *credsSvc) applyRedisCredential(next *credentialSnapshot, key redisCredential, plaintext []byte) error {
	if key.proxyOnly {
		var record s3AliasRecord
		if err := json.Unmarshal(plaintext, &record); err != nil || !ValidProxyOwner(record.User) || record.Credentials.Validate() != nil {
			return fmt.Errorf("%w: invalid Redis S3 alias record", dom.ErrInternal)
		}
		if current, ok := next.aliases[key]; ok && current.User != record.User {
			return fmt.Errorf("%w: cannot change an existing credential's owner", dom.ErrInvalidArg)
		}
		next.aliases[key] = record
		return nil
	}

	storage := s.config.Storages[key.storage]
	switch key.kind {
	case dom.S3:
		var pair s3.CredentialsV4
		if err := json.Unmarshal(plaintext, &pair); err != nil || pair.Validate() != nil {
			return fmt.Errorf("%w: invalid Redis S3 credential record", dom.ErrInternal)
		}
		if storage.Type == dom.S3 && storage.S3.HasUser(key.alias) {
			return nil
		}

		// Ownership spans the Redis hash even when this replica serves
		// only some storages. Filter the snapshot after validating writes.
		if next.s3[key.storage] == nil {
			next.s3[key.storage] = make(map[string]s3.CredentialsV4)
		}
		next.s3[key.storage][key.alias] = pair

	case dom.Swift:
		var pair swift.Credentials
		if err := json.Unmarshal(plaintext, &pair); err != nil || pair.Validate() != nil {
			return fmt.Errorf("%w: invalid Redis Swift credential record", dom.ErrInternal)
		}
		if storage.Type == dom.Swift && !storage.Swift.HasUser(key.alias) {
			next.swift[key.storage][key.alias] = pair
		}
	default:
		return fmt.Errorf("%w: invalid Redis credential type", dom.ErrInternal)
	}
	return nil
}

func storeCredentials[T s3.CredentialsV4 | swift.Credentials | s3AliasRecord](ctx context.Context, s *credsSvc, key redisCredential, pair T) error {
	if !s.config.DynamicCredentials.Enabled {
		return fmt.Errorf("%w: dynamic credentials are disabled", dom.ErrInvalidArg)
	}
	if s.types[key.storage] != key.kind || key.storage == "" || strings.Contains(key.storage, ":") || key.alias == "" {
		return fmt.Errorf("%w: invalid dynamic credential storage or alias", dom.ErrInvalidArg)
	}
	if !key.proxyOnly && s.config.Exists(key.storage, key.alias) == nil {
		return fmt.Errorf("%w: cannot overwrite existing user %q in config for storage %q", dom.ErrInvalidArg, key.alias, key.storage)
	}

	plaintext, err := json.Marshal(pair)
	if err != nil {
		return fmt.Errorf("%w: unable to encode a Redis credential", dom.ErrInternal)
	}
	return s.store(ctx, key, plaintext)
}

func (s *credsSvc) store(ctx context.Context, key redisCredential, plaintext []byte) error {
	if err := s.writer.Acquire(ctx, 1); err != nil {
		return err
	}
	defer s.writer.Release(1)

	s.reload = true
	for range maxCredentialWriteAttempts {
		var next *credentialSnapshot
		err := s.client.Watch(ctx, func(tx *redis.Tx) error {
			values, err := tx.HGetAll(ctx, redisHashKey).Result()
			if err != nil {
				return err
			}

			next, err = s.decodeSnapshot(ctx, values)
			if err != nil {
				return err
			}
			return s.commit(ctx, tx, next, key, plaintext)
		}, redisHashKey)

		if errors.Is(err, redis.TxFailedErr) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, dom.ErrInternal) || errors.Is(err, dom.ErrInvalidArg) {
				return err
			}
			// Redis transport errors may include command arguments.
			return fmt.Errorf("%w: unable to update the Redis credential hash", dom.ErrInternal)
		}

		s.publish(next)
		s.reload = false
		return nil
	}
	return fmt.Errorf("%w: concurrent changes prevented a Redis credential update", dom.ErrInternal)
}

func (s *credsSvc) commit(ctx context.Context, tx *redis.Tx, next *credentialSnapshot, key redisCredential, plaintext []byte) error {
	if next.version == math.MaxInt64 {
		return fmt.Errorf("%w: the Redis credential version cannot be incremented", dom.ErrInternal)
	}
	if err := s.applyRedisCredential(next, key, plaintext); err != nil {
		return err
	}

	if key.kind == dom.S3 {
		if err := next.validateOwnerChange(key); err != nil {
			return err
		}
	}

	// Startup is read-only. Initialize the salt in the same commit as the
	// first encrypted value, including after a complete Redis reset.
	initialize := !s.config.DynamicCredentials.DisableEncryption && next.encryption.cipher == nil
	if initialize {
		encryption, err := s.encryptionFor(ctx, newSalt())
		if err != nil {
			return err
		}
		next.encryption = encryption
	}

	next.version++
	field := key.field()
	encoded := next.encryption.encode(plaintext)
	// EXEC does not roll back HSET if a separate HINCRBY fails. WATCH
	// protects the checked revision, and a single HSET updates both fields.
	_, err := tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		if initialize {
			pipe.HSet(ctx, redisHashKey, field, encoded, redisHFieldVersion, next.version, redisHFieldSalt, next.encryption.salt)
		} else {
			pipe.HSet(ctx, redisHashKey, field, encoded, redisHFieldVersion, next.version)
		}
		return nil
	})
	return err
}
