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
	"fmt"
	"runtime"
	"strconv"
	"strings"

	"github.com/rs/zerolog"
	"golang.org/x/crypto/argon2"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	credentialSaltBytes = 16
	kdfParallelism      = 4
	kdfMemoryKiB        = 64 * 1024
	kdfIterations       = 3
	aesKeyBytes         = 32
)

// The salt and Argon2 parallelism are stored together so different hosts
// derive the same AES-256 key. Legacy hashes stored the base64 salt alone.
type credentialEncryption struct {
	cipher cipher.AEAD
	salt   string
}

func newSalt() string {
	salt := make([]byte, credentialSaltBytes)
	rand.Read(salt)
	return fmt.Sprintf("%d:%s", kdfParallelism, base64.StdEncoding.EncodeToString(salt))
}

func decodeSalt(ctx context.Context, encoded string) ([]byte, uint8, error) {
	prefix, payload, found := strings.Cut(encoded, ":")
	var parallelism uint8
	if found {
		parsed, err := strconv.ParseUint(prefix, 10, 8)
		if err != nil || parsed == 0 {
			return nil, 0, fmt.Errorf("%w: invalid Argon2 parallelism in the Redis credential salt", dom.ErrInternal)
		}
		parallelism = uint8(parsed)
	} else {
		payload = encoded
		parallelism = legacyKDFParallelism(runtime.NumCPU())
		zerolog.Ctx(ctx).Warn().Uint8("kdf_parallelism", parallelism).Msg("legacy Redis credentials require the original host CPU count for key derivation")
	}

	salt, err := base64.StdEncoding.DecodeString(payload)
	if err != nil || len(salt) != credentialSaltBytes {
		return nil, 0, fmt.Errorf("%w: invalid Redis credential salt", dom.ErrInternal)
	}
	return salt, parallelism, nil
}

// Preserve the old CPU-count conversion. Truncation to zero could never
// produce a valid Argon2 key, so prefer the current deployment default.
func legacyKDFParallelism(numCPU int) uint8 {
	if p := uint8(numCPU); p != 0 {
		return p
	}
	return kdfParallelism
}

func deriveKey(masterPassword string, salt []byte, parallelism uint8) []byte {
	return argon2.IDKey([]byte(masterPassword), salt, kdfIterations, kdfMemoryKiB, parallelism, aesKeyBytes)
}

func (s *credsSvc) encryptionFor(ctx context.Context, encoded string) (credentialEncryption, error) {
	if s.config.DynamicCredentials.DisableEncryption {
		return credentialEncryption{}, nil
	}
	if encoded == "" {
		return credentialEncryption{}, fmt.Errorf("%w: invalid Redis credential salt", dom.ErrInternal)
	}
	if current := s.current.Load(); current != nil && current.encryption.salt == encoded && current.encryption.cipher != nil {
		return current.encryption, nil
	}

	aead, _, err := NewCredentialCipher(ctx, s.config.DynamicCredentials.MasterPassword, encoded)
	if err != nil {
		return credentialEncryption{}, err
	}
	return credentialEncryption{
		salt:   encoded,
		cipher: aead,
	}, nil
}

// NewCredentialCipher derives the same credential cipher on each Worker.
// Supply an empty salt when creating an independent encrypted credential.
func NewCredentialCipher(ctx context.Context, password, encoded string) (cipher.AEAD, string, error) {
	if encoded == "" {
		encoded = newSalt()
	}
	salt, parallelism, err := decodeSalt(ctx, encoded)
	if err != nil {
		return nil, "", err
	}
	key := deriveKey(password, salt, parallelism)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, "", fmt.Errorf("unable to initialize the credential cipher: %w", err)
	}

	// Chorus already stores the random 96-bit nonce before the ciphertext.
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, "", fmt.Errorf("unable to initialize credential encryption: %w", err)
	}
	return aead, encoded, nil
}

func (c credentialEncryption) encode(plaintext []byte) string {
	if c.cipher == nil {
		return string(plaintext)
	}
	encrypted := c.cipher.Seal(nil, nil, plaintext, nil)
	return base64.StdEncoding.EncodeToString(encrypted)
}

func (c credentialEncryption) decode(value string) ([]byte, error) {
	if c.cipher == nil {
		return []byte(value), nil
	}

	encrypted, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid encrypted credential encoding", dom.ErrInternal)
	}
	plaintext, err := c.cipher.Open(nil, nil, encrypted, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: unable to decrypt a Redis credential", dom.ErrInternal)
	}
	return plaintext, nil
}
