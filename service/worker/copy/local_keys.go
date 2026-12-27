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

package copy

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/tink-crypto/tink-go/v2/kwp/subtle"
	"golang.org/x/crypto/argon2"
	"golang.org/x/sync/semaphore"

	"github.com/clyso/chorus/pkg/dom"
)

// A raw key or a key derived from a passphrase wraps a fresh data key
// for each object. Both inputs use the same local wrapping operation.

const (
	localKeyPrefix    = "local-v1."
	localWrappedBytes = dataKeyBytes + 8 // AES-KWP overhead for an aligned input.

	seedKeyPrefix = "seed-v1."
	seedSaltBytes = 16
	maxSeedKeys   = 8
)

type localKeys struct {
	cipher *subtle.KWP
	prefix string
}

func NewLocalKeys(key []byte) (DataKeys, error) {
	if len(key) != dataKeyBytes {
		return nil, fmt.Errorf("%w: expected a %d-byte wrapping key", dom.ErrInvalidStorageConfig, dataKeyBytes)
	}
	return newLocalKeys(key, localKeyPrefix)
}

func newLocalKeys(key []byte, prefix string) (*localKeys, error) {
	cipher, err := subtle.NewKWP(key)
	if err != nil {
		return nil, fmt.Errorf("%w: unable to initialize backup key wrapping", dom.ErrInvalidStorageConfig)
	}
	return &localKeys{
		cipher: cipher,
		prefix: prefix,
	}, nil
}

func (k *localKeys) Generate(ctx context.Context) ([]byte, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	raw := make([]byte, dataKeyBytes)
	rand.Read(raw)
	wrapped, err := k.cipher.Wrap(raw)
	if err != nil {
		return nil, "", fmt.Errorf("%w: unable to wrap backup data key", dom.ErrCredentialsUnavailable)
	}
	return raw, k.prefix + base64.StdEncoding.EncodeToString(wrapped), nil
}

func (k *localKeys) Unwrap(ctx context.Context, wrapped string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	encoded, ok := strings.CutPrefix(wrapped, k.prefix)
	if !ok {
		return nil, fmt.Errorf("%w: invalid local backup key format", dom.ErrInvalidArg)
	}
	ciphertext, err := decodeWrappedKey(encoded)
	if err != nil {
		return nil, err
	}
	return k.unwrap(ciphertext)
}

func decodeWrappedKey(encoded string) ([]byte, error) {
	if len(encoded) != base64.StdEncoding.EncodedLen(localWrappedBytes) {
		return nil, fmt.Errorf("%w: invalid local backup key format", dom.ErrInvalidArg)
	}
	ciphertext, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(ciphertext) != localWrappedBytes {
		return nil, fmt.Errorf("%w: invalid wrapped backup data key", dom.ErrInvalidArg)
	}
	return ciphertext, nil
}

func (k *localKeys) unwrap(ciphertext []byte) ([]byte, error) {
	raw, err := k.cipher.Unwrap(ciphertext)
	if err != nil || len(raw) != dataKeyBytes {
		return nil, fmt.Errorf("%w: unable to unwrap backup data key", dom.ErrInvalidArg)
	}
	return raw, nil
}

// Each record carries the salt so a reader can derive the same key
// without the replication policy.
func NewSeedSalt() string {
	salt := make([]byte, seedSaltBytes)
	rand.Read(salt)
	return base64.StdEncoding.EncodeToString(salt)
}

// NewSeedWriter runs while the Worker holds its key derivation permit.
// Reading a previous backup or reusing its naming key can require a
// different salt. The reader takes its own permit for those derivations.
func NewSeedWriter(ctx context.Context, seed, salt string, readLimit *semaphore.Weighted) (DataKeys, error) {
	if seed == "" {
		return nil, fmt.Errorf("%w: empty replication passphrase", dom.ErrInvalidArg)
	}
	saltBytes, err := decodeSeedSalt(salt)
	if err != nil {
		return nil, err
	}

	keys, err := deriveSeedKeys(ctx, seed, saltBytes)
	if err != nil {
		return nil, err
	}
	if readLimit == nil {
		return keys, nil
	}

	reader, err := NewSeedReader(seed, readLimit)
	if err != nil {
		return nil, err
	}
	return &seedWriter{
		localKeys: keys,
		previous:  reader,
	}, nil
}

type seedWriter struct {
	*localKeys
	previous DataKeys
}

func (w *seedWriter) Unwrap(ctx context.Context, wrapped string) ([]byte, error) {
	if strings.HasPrefix(wrapped, w.prefix) {
		return w.localKeys.Unwrap(ctx, wrapped)
	}
	return w.previous.Unwrap(ctx, wrapped)
}

func decodeSeedSalt(salt string) ([]byte, error) {
	if len(salt) != base64.StdEncoding.EncodedLen(seedSaltBytes) {
		return nil, fmt.Errorf("%w: invalid passphrase salt length", dom.ErrInvalidArg)
	}
	data, err := base64.StdEncoding.Strict().DecodeString(salt)
	if err != nil || len(data) != seedSaltBytes {
		return nil, fmt.Errorf("%w: invalid passphrase salt", dom.ErrInvalidArg)
	}
	return data, nil
}

func deriveSeedKeys(ctx context.Context, seed string, salt []byte) (*localKeys, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// seed-v1 fixes the memory-constrained Argon2id profile from RFC 9106 §4.
	key := argon2.IDKey([]byte(seed), salt, 3, 64*1024, 4, 32)
	defer clear(key)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return newLocalKeys(key, seedKeyPrefix+base64.StdEncoding.EncodeToString(salt)+".")
}

type seedReader struct {
	seed  string
	limit *semaphore.Weighted
	cache *lru.Cache[string, *localKeys]
}

func NewSeedReader(seed string, limit *semaphore.Weighted) (DataKeys, error) {
	if seed == "" {
		return nil, fmt.Errorf("%w: empty replication passphrase", dom.ErrInvalidArg)
	}
	if limit == nil {
		return nil, fmt.Errorf("%w: missing passphrase derivation limit", dom.ErrInvalidArg)
	}
	cache, err := lru.New[string, *localKeys](maxSeedKeys)
	if err != nil {
		return nil, err
	}
	return &seedReader{
		seed:  seed,
		limit: limit,
		cache: cache,
	}, nil
}

func (r *seedReader) Generate(context.Context) ([]byte, string, error) {
	return nil, "", fmt.Errorf("%w: cannot encrypt with a passphrase reader", dom.ErrInvalidArg)
}

func (r *seedReader) Unwrap(ctx context.Context, wrapped string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fields, ok := strings.CutPrefix(wrapped, seedKeyPrefix)
	if !ok {
		return nil, fmt.Errorf("%w: invalid passphrase key format", dom.ErrInvalidArg)
	}
	salt, encoded, ok := strings.Cut(fields, ".")
	if !ok {
		return nil, fmt.Errorf("%w: missing passphrase salt", dom.ErrInvalidArg)
	}
	ciphertext, err := decodeWrappedKey(encoded)
	if err != nil {
		return nil, err
	}
	keys, err := r.wrapper(ctx, salt)
	if err != nil {
		return nil, err
	}
	return keys.unwrap(ciphertext)
}

func (r *seedReader) wrapper(ctx context.Context, salt string) (*localKeys, error) {
	if keys, ok := r.cache.Get(salt); ok {
		return keys, nil
	}
	data, err := decodeSeedSalt(salt)
	if err != nil {
		return nil, err
	}

	if err := r.limit.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer r.limit.Release(1)

	if keys, ok := r.cache.Get(salt); ok {
		return keys, nil
	}

	keys, err := deriveSeedKeys(ctx, r.seed, data)
	if err != nil {
		return nil, err
	}
	r.cache.Add(salt, keys)
	return keys, nil
}
