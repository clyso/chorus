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
	"bytes"
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/clyso/chorus/pkg/dom"
)

// Cross-read AES-KWP values produced with libargon2 and Python cryptography.
// A 31-byte data key has the same wrapped size as a 32-byte key.

const (
	testWrappingKey   = "0123456789abcdef0123456789abcdef"
	testDataKey       = "abcdefgh01234567ABCDEFGH76543210"
	testLocalWrapped  = "local-v1.wwBhOvYbEnrStKh84qBbfGZLom8gbaF/p0PSr44csNpFCE+rCRpuVg=="
	testLocalShort    = "local-v1.2OaWbZCtrTF8f4CmMpKoEDU7m+c0GAC86g2NXLEkgaST4bXJzbdo7Q=="
	testSeed          = "public example ☀ café Δ"
	testSeedSalt      = "AAECAwQFBgcICQoLDA0ODw=="
	testSeedPrefix    = "seed-v1." + testSeedSalt + "."
	testSeedWrapped   = testSeedPrefix + "lxadgzNSIW03040CYvroCFy1YSuU/+O3oRvgJZeUhBCiBU+wcUBGfQ=="
	testSeed32        = "example-only-key-32-bytes-long!!"
	testSeed32Wrapped = testSeedPrefix + "WxJGw/gSR2IeTOESmMwiHTauI0Q2n2y/7wq7FaWOcwMLiJnZVQp9PA=="
)

func TestLocalKeys(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	keys, err := NewLocalKeys([]byte(testWrappingKey))
	r.NoError(err)

	raw, err := keys.Unwrap(ctx, testLocalWrapped)
	r.NoError(err)
	r.True(bytes.Equal([]byte(testDataKey), raw))

	first, wrapped, err := keys.Generate(ctx)
	r.NoError(err)
	r.Len(first, 32)
	r.Len(wrapped, 65)
	encoded, ok := strings.CutPrefix(wrapped, "local-v1.")
	r.True(ok)
	r.Len(encoded, 56)
	ciphertext, err := base64.StdEncoding.Strict().DecodeString(encoded)
	r.NoError(err)
	r.Len(ciphertext, 40)

	second, _, err := keys.Generate(ctx)
	r.NoError(err)
	r.False(bytes.Equal(first, second))
	reader, err := NewLocalKeys([]byte(testWrappingKey))
	r.NoError(err)
	recovered, err := reader.Unwrap(ctx, wrapped)
	r.NoError(err)
	r.True(bytes.Equal(first, recovered))

	t.Log("A 32-byte passphrase still requires derivation")
	seed, err := NewSeedReader(testSeed32, semaphore.NewWeighted(1))
	r.NoError(err)
	raw, err = seed.Unwrap(ctx, testSeed32Wrapped)
	r.NoError(err)
	r.Equal([]byte(testDataKey), raw)
	direct, err := NewLocalKeys([]byte(testSeed32))
	r.NoError(err)
	_, err = direct.Unwrap(ctx, testSeed32Wrapped)
	r.ErrorIs(err, dom.ErrInvalidArg)
}

func TestLocalKeysRejectInvalidInput(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	for _, size := range []int{
		0,
		16,
		31,
		33,
	} {
		_, err := NewLocalKeys(make([]byte, size))
		r.ErrorIs(err, dom.ErrInvalidStorageConfig, "wrapping key size %d", size)
	}

	other, err := NewLocalKeys(bytes.Repeat([]byte{1}, 32))
	r.NoError(err)
	_, err = other.Unwrap(ctx, testLocalWrapped)
	r.ErrorIs(err, dom.ErrInvalidArg)

	keys, err := NewLocalKeys([]byte(testWrappingKey))
	r.NoError(err)
	for name, input := range map[string]string{
		"unknown format":       strings.Replace(testLocalWrapped, "v1", "v2", 1),
		"truncated":            strings.TrimSuffix(testLocalWrapped, "=="),
		"bad alphabet":         strings.Replace(testLocalWrapped, "w", "!", 1),
		"noncanonical padding": strings.Replace(testLocalWrapped, "Vg==", "Vh==", 1),
		"line break":           testLocalWrapped + "\n",
		"altered wrapping":     strings.Replace(testLocalWrapped, "w", "A", 1),
		"short data key":       testLocalShort,
		"transit":              testWrappedKey,
		"passphrase":           testSeedWrapped,
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			raw, err := keys.Unwrap(t.Context(), input)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.Empty(raw)
			r.NotContains(err.Error(), input)
			r.NotContains(err.Error(), testWrappingKey)
		})
	}
}

func TestSeedRecord(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	reader, err := NewSeedReader(testSeed, semaphore.NewWeighted(1))
	r.NoError(err)
	key, err := reader.Unwrap(ctx, testSeedWrapped)
	r.NoError(err)
	r.Equal([]byte(testDataKey), key)

	writer, err := NewSeedWriter(ctx, testSeed, testSeedSalt, nil)
	r.NoError(err)
	direct, err := NewLocalKeys([]byte(testWrappingKey))
	r.NoError(err)
	id := recordID{
		encryptedBucket: "photos",
		storedKey:       testRecordKey,
		cipher:          testCipher,
	}
	body := []byte(testRecordBody)
	first := testRecord(t, id, writer, body)
	second := testRecord(t, id, writer, body)
	raw := testRecord(t, id, direct, body)
	r.Len(first, len(raw)+24)
	r.True(bytes.HasPrefix(raw, []byte("CHRB\x01\x02\x00\x41local-v1.")))
	r.True(bytes.HasPrefix(first, []byte("CHRB\x01\x02\x00\x59"+testSeedPrefix)))
	end := recordPreambleSize + len(testSeedWrapped)
	r.NotEqual(first[recordPreambleSize:end], second[recordPreambleSize:end])

	stream, err := id.decrypt(ctx, reader, int64(len(first)), bytes.NewReader(first))
	r.NoError(err)
	var dst bytes.Buffer
	r.NoError(stream.writeTo(&dst))
	r.Equal(body, dst.Bytes())
}

func TestSeedWriterPreviousSalt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		salt := NewSeedSalt()
		limit := semaphore.NewWeighted(1)
		writer, err := NewSeedWriter(ctx, testSeed, salt, limit)
		r.NoError(err)

		t.Log("A recreated replication can reopen keys from an earlier writer")
		previous, err := writer.Unwrap(ctx, testSeedWrapped)
		r.NoError(err)
		r.True(bytes.Equal([]byte(testDataKey), previous))

		t.Log("New keys still use the current replication salt")
		raw, wrapped, err := writer.Generate(ctx)
		r.NoError(err)
		r.True(strings.HasPrefix(wrapped, "seed-v1."+salt+"."))
		r.True(limit.TryAcquire(1))
		defer limit.Release(1)
		current, err := writer.Unwrap(ctx, wrapped)
		r.NoError(err)
		r.True(bytes.Equal(raw, current))
		previous, err = writer.Unwrap(ctx, testSeedWrapped)
		r.NoError(err)
		r.True(bytes.Equal([]byte(testDataKey), previous))
	})
}

func TestSeedReaderRejectsInvalidInput(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	_, err := NewSeedReader(testSeed, nil)
	r.ErrorIs(err, dom.ErrInvalidArg)
	reader, err := NewSeedReader(testSeed, semaphore.NewWeighted(1))
	r.NoError(err)
	_, _, err = reader.Generate(ctx)
	r.ErrorIs(err, dom.ErrInvalidArg)
	for name, input := range map[string]string{
		"raw key":           testLocalWrapped,
		"unknown version":   strings.Replace(testSeedWrapped, "v1", "v2", 1),
		"missing salt":      strings.Replace(testSeedWrapped, testSeedSalt+".", "", 1),
		"short salt":        strings.Replace(testSeedWrapped, testSeedSalt, "YQ==", 1),
		"noncanonical salt": strings.Replace(testSeedWrapped, "Dw==", "Dx==", 1),
		"changed salt":      strings.Replace(testSeedWrapped, "AAEC", "BAEC", 1),
		"changed key":       strings.Replace(testSeedWrapped, "lxad", "mxad", 1),
		"noncanonical key":  strings.Replace(testSeedWrapped, "fQ==", "fR==", 1),
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			raw, err := reader.Unwrap(t.Context(), input)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.Empty(raw)
			r.NotContains(err.Error(), input)
			r.NotContains(err.Error(), testSeed)
		})
	}
	wrong, err := NewSeedReader(testSeed+"\n", semaphore.NewWeighted(1))
	r.NoError(err)
	_, err = wrong.Unwrap(ctx, testSeedWrapped)
	r.ErrorIs(err, dom.ErrInvalidArg)
}

func TestSeedReaderConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		limit := semaphore.NewWeighted(1)
		keys, err := NewSeedReader(testSeed, limit)
		r.NoError(err)
		reader := keys.(*seedReader)
		r.NoError(limit.Acquire(ctx, 1))

		t.Log("A cancelled wait must release its place without deriving a key")
		wait, cancel := context.WithCancel(ctx)
		var waiting errgroup.Group
		waiting.Go(func() error {
			_, err := reader.Unwrap(wait, testSeedWrapped)
			return err
		})
		synctest.Wait()
		cancel()
		r.ErrorIs(waiting.Wait(), context.Canceled)
		r.Zero(reader.cache.Len())

		t.Log("All cold callers use the same wrapper after the first derivation")
		var results [4]*localKeys
		var calls errgroup.Group
		for i := range results {
			calls.Go(func() error {
				var err error
				results[i], err = reader.wrapper(ctx, testSeedSalt)
				return err
			})
		}
		synctest.Wait()
		limit.Release(1)
		r.NoError(calls.Wait())
		for _, result := range results[1:] {
			r.Same(results[0], result)
		}
		r.True(limit.TryAcquire(1))
		key, err := keys.Unwrap(ctx, testSeedWrapped)
		limit.Release(1)
		r.NoError(err)
		r.Equal([]byte(testDataKey), key)
	})
}

func TestSeedReaderEviction(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	keys, err := NewSeedReader(testSeed, semaphore.NewWeighted(1))
	r.NoError(err)
	reader := keys.(*seedReader)
	_, err = reader.Unwrap(ctx, testSeedWrapped)
	r.NoError(err)
	for range 8 {
		_, err = reader.wrapper(ctx, NewSeedSalt())
		r.NoError(err)
	}
	r.Equal(8, reader.cache.Len())
	r.False(reader.cache.Contains(testSeedSalt))
	key, err := reader.Unwrap(ctx, testSeedWrapped)
	r.NoError(err)
	r.Equal([]byte(testDataKey), key)
}

func TestLocalKeysCancellation(t *testing.T) {
	r := require.New(t)
	keys, err := NewLocalKeys([]byte(testWrappingKey))
	r.NoError(err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, _, err = keys.Generate(ctx)
	r.ErrorIs(err, context.Canceled)
	_, err = keys.Unwrap(ctx, testLocalWrapped)
	r.ErrorIs(err, context.Canceled)

	cancelled, err := NewSeedWriter(ctx, testSeed, testSeedSalt, nil)
	r.ErrorIs(err, context.Canceled)
	r.True(cancelled == nil)
}
