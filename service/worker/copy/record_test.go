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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/secure-io/sio-go"
	"github.com/stretchr/testify/require"
	"github.com/tink-crypto/tink-go/v2/streamingaead/subtle"
	"github.com/tink-crypto/tink-go/v2/tink"
	"golang.org/x/crypto/chacha20poly1305"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
)

// Cross-read the Worker's backup records with Tink and SIO. A fresh reader
// must recover the original properties and body from the record alone and
// reject truncation or changes even at the last byte.

const (
	testWrappedKey    = "vault:v10:wrapped"
	testRecordKey     = "album:1/+ %3A/e\u0301/"
	testSegment       = 1 << 20
	testPrefix        = "CHRB\x01\x02\x00\x11vault:v10:wrapped"
	testCipher        = "aes-256-gcm-hkdf"
	testRecordBody    = "first photo"
	testLargeRecord   = 17 << 20
	testKeyBytes      = 32
	testMaxWrapped    = 4096
	testMaxProperties = 64 << 10
)

type recordExample struct {
	cipher     entity.Cipher
	code       byte
	aesBytes   int
	nonceBytes int
	tagBytes   int
	stored     string
}

// Fixed chorus-v1 samples from Tink's AES primitives and SIO's EncryptReader use
// a 32-byte data key filled with 0x42 and the same bucket and object.
var recordExamples = []recordExample{
	{
		cipher:   testCipher,
		code:     2,
		aesBytes: 32,
		tagBytes: 16,
		stored:   "Q0hSQgECABF2YXVsdDp2MTA6d3JhcHBlZCh1mCdEeWa7xaRbN5SjNkASG2l5erqqy83PdfaknSSR0nnY+0UU2Jq8pbwalloiqlTgKY+7UJpDsATYlhdOOl9iGQbDWpJZqt4OAZXaDZ9X+aHwCxw0TbJzTj0tAvs=",
	},
	{
		cipher:   "aes-128-gcm-hkdf",
		code:     3,
		aesBytes: 16,
		tagBytes: 16,
		stored:   "Q0hSQgEDABF2YXVsdDp2MTA6d3JhcHBlZBjJNUq1AByn+KL4eM4v6EdPPnFM1D02S9XTBpLa04ufU9lPT3zUvHnfp3q4Y4253l9PVJeOeKPKoYZJMBEZvw3cyRcq7NE/03/sXshEEw==",
	},
	{
		cipher:   "aes-256-ctr-hmac-sha256",
		code:     4,
		aesBytes: 32,
		tagBytes: 32,
		stored:   "Q0hSQgEEABF2YXVsdDp2MTA6d3JhcHBlZCiDsFVXHsaHEuvBiRNCooAoSWe6ZOrzreABU5kf+96wo+jkPANzAwAC9PphLYViqvzK2GgGUwsZKsDXFjqxTa5f0CU1lyoZDAHN27XsyzCyO4/9+MCsThfuKk5802I6lCVxm2AjjfRUdyapFMuu",
	},
	{
		cipher:   "aes-128-ctr-hmac-sha256",
		code:     5,
		aesBytes: 16,
		tagBytes: 32,
		stored:   "Q0hSQgEFABF2YXVsdDp2MTA6d3JhcHBlZBiJcdYwAk05LuROfa9Ye/wV8PfR93NS1Oadr86g1f6x+d2iMXlzdxI4JEKVul/eh5NPk7JIL3Qk7DGaiDReUz7Se/MLM37yIABhmOCizPw6hnG4R92GAuqFWrX11rg=",
	},
	{
		cipher:     "chacha20-poly1305",
		code:       6,
		nonceBytes: 8,
		tagBytes:   16,
		stored:     "Q0hSQgEGABF2YXVsdDp2MTA6d3JhcHBlZDEyMzQ1Njc4FUm1xkx/eIk+y+BTsHKcBmxWhECguUBSeUXy5G8gSK/mElwGxNIu3SNJ7OGsibb2XW746mp4",
	},
	{
		cipher:     "xchacha20-poly1305",
		code:       7,
		nonceBytes: 20,
		tagBytes:   16,
		stored:     "Q0hSQgEHABF2YXVsdDp2MTA6d3JhcHBlZDEyMzQ1Njc4OTAxMjM0NTY3ODkwAx2wMfXbHNDZzFwp0Pp5WHPvhbY1phPnT79qd8B3m24nBAxSgDlFZ9N2lC6hVXRMS954JwNn",
	},
}

type testKeys struct {
	key       []byte
	generated int
	opened    []string
}

func (k *testKeys) Generate(context.Context) ([]byte, string, error) {
	k.generated++
	return k.key, testWrappedKey, nil
}

func (k *testKeys) Unwrap(_ context.Context, wrapped string) ([]byte, error) {
	k.opened = append(k.opened, wrapped)
	return k.key, nil
}

func TestEncryptedRecordRoundTrip(t *testing.T) {
	data := bytes.Repeat([]byte{0xab}, testLargeRecord)
	for _, example := range recordExamples {
		for _, size := range []int{
			0,
			1,
			testSegment - 1,
			2*testSegment + 1,
			testLargeRecord,
		} {
			t.Run(fmt.Sprintf("%s/%d", example.cipher, size), func(t *testing.T) {
				r := require.New(t)
				id := recordID{
					cipher:          example.cipher,
					encryptedBucket: "b-01",
					storedKey:       testRecordKey,
				}
				body := data[:size]
				props := objectProperties{
					Key:             id.storedKey,
					Size:            new(int64(len(body))),
					ContentType:     new("text/plain"),
					ContentEncoding: new("gzip"),
					Expires:         new(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)),
					Metadata: map[string]string{
						"content-type":     "user label",
						"x-amz-meta-inner": "nested",
						"empty":            "",
					},
				}

				keys := &testKeys{key: bytes.Repeat([]byte{3}, testKeyBytes)}
				encrypted, err := id.encryptV1(t.Context(), keys, props, bytes.NewReader(body))
				r.NoError(err)

				var stored bytes.Buffer
				stored.Grow(int(*encrypted.properties.Size))
				r.NoError(encrypted.writeTo(&stored))
				r.Equal(*encrypted.properties.Size, int64(stored.Len()))
				r.False(bytes.Contains(stored.Bytes(), []byte("user label")))

				id.cipher = ""
				reader := &testKeys{key: bytes.Clone(keys.key)}
				decoded, err := id.decrypt(t.Context(), reader, int64(stored.Len()), bytes.NewReader(stored.Bytes()))
				r.NoError(err)
				r.Equal([]string{testWrappedKey}, reader.opened)
				r.Equal(props, decoded.properties)

				var restored bytes.Buffer
				restored.Grow(size)
				r.NoError(decoded.writeTo(&restored))
				r.True(bytes.Equal(body, restored.Bytes()))
			})
		}
	}
}

func TestEncryptedRecordObjectNames(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	keys, err := NewLocalKeys(bytes.Repeat([]byte{7}, testKeyBytes))
	r.NoError(err)

	wrapped := "local-v1.sA6tJ7Xbd8w1bXtthC16Ky/kp2AG2x9KIFLFjbVGPCEtUrjEItJUXg=="
	bucket := "photos-archive"
	names, err := openBucketNames(ctx, keys, bucket, wrapped)
	r.NoError(err)
	other, err := openBucketNames(ctx, keys, "other-archive", wrapped)
	r.NoError(err)
	reopened, err := openBucketNames(ctx, keys, bucket, wrapped)
	r.NoError(err)

	r.Equal("ch1.h8yyAMu8pNOHlgf7aqUxJS4Z1NwMlCoMtZtu5C4AJd4/hpl41Capd2qT72AN5QbGwaeHbCbXfct9XaWO71ftKsI", names.stored("trips/a:b"))

	seen := make(map[string]string)
	longest := strings.Repeat("ü", 512)
	r.Len(longest, 1024)
	for _, original := range []string{
		"trips/a:b",
		"trips/a%3Ab",
		"trips/a+b",
		"trips/a b",
		"trips/café",
		"trips/cafe\u0301",
		"trips/",
		longest,
	} {
		stored := names.stored(original)
		r.Len(stored, 91)
		r.NotContains(stored, "trips")
		r.Equal(stored, reopened.stored(original))
		r.NotEqual(stored, other.stored(original))
		r.NotContains(seen, stored)
		seen[stored] = original
	}

	tooLong := longest + "x"
	oversized := recordID{
		encryptedBucket: bucket,
		storedKey:       names.stored(tooLong),
		names:           names,
		cipher:          testCipher,
	}
	_, err = oversized.encryptV1(ctx, keys, objectProperties{
		Key:  tooLong,
		Size: new(int64(0)),
	}, bytes.NewReader(nil))
	r.ErrorIs(err, dom.ErrInvalidArg, "a short stored name cannot make an oversized original recoverable")

	stored := names.stored(longest)
	for _, example := range recordExamples {
		id := recordID{
			encryptedBucket: bucket,
			storedKey:       stored,
			cipher:          example.cipher,
			names:           names,
		}
		props := objectProperties{
			Key:  longest,
			Size: new(int64(0)),
		}

		stream, err := id.encryptV1(ctx, keys, props, bytes.NewReader(nil))
		r.NoError(err)
		r.Equal(stored, stream.properties.Key)
		var object bytes.Buffer
		r.NoError(stream.writeTo(&object))

		reader := recordID{
			encryptedBucket: bucket,
			storedKey:       stored,
		}
		r.Equal(byte(0x80)|example.code, object.Bytes()[5])
		recovered, err := reader.decrypt(ctx, keys, int64(object.Len()), bytes.NewReader(object.Bytes()))
		r.NoError(err)
		r.Equal(longest, recovered.properties.Key)
		r.Equal(wrapped, recovered.properties.NameKey)
		r.NoError(recovered.writeTo(io.Discard))

		changed := bytes.Clone(object.Bytes())
		changed[5] = example.code
		_, err = reader.decrypt(ctx, keys, int64(len(changed)), bytes.NewReader(changed))
		r.Error(err, "the name mode must be authenticated")

		reader.storedKey = names.stored("trips/other")
		_, err = reader.decrypt(ctx, keys, int64(object.Len()), bytes.NewReader(object.Bytes()))
		r.Error(err)

		props.Key = "trips/other"
		_, err = id.encryptV1(ctx, keys, props, bytes.NewReader(nil))
		r.ErrorIs(err, dom.ErrInvalidArg)
	}
}

func TestEncryptedRecordReadSamples(t *testing.T) {
	for _, example := range recordExamples {
		t.Run(string(example.cipher), func(t *testing.T) {
			r := require.New(t)
			id := recordID{
				encryptedBucket: "b-01",
				storedKey:       "x:y",
			}
			keys := &testKeys{key: bytes.Repeat([]byte{0x42}, testKeyBytes)}
			stored, err := base64.StdEncoding.DecodeString(example.stored)
			r.NoError(err)
			decoded, err := id.decrypt(t.Context(), keys, int64(len(stored)), iotest.OneByteReader(bytes.NewReader(stored)))
			r.NoError(err)
			r.Equal([]string{testWrappedKey}, keys.opened)
			r.Equal(id.storedKey, decoded.properties.Key)
			r.Equal(int64(len(testRecordBody)), *decoded.properties.Size)
			var cleartext strings.Builder
			r.NoError(decoded.writeTo(&cleartext))
			r.Equal(testRecordBody, cleartext.String())

			short := &testKeys{key: keys.key[:16]}
			_, err = id.decrypt(t.Context(), short, int64(len(stored)), bytes.NewReader(stored))
			r.ErrorIs(err, dom.ErrInvalidArg)
		})
	}
}

func TestEncryptedRecordWireFormat(t *testing.T) {
	for _, example := range recordExamples {
		t.Run(string(example.cipher), func(t *testing.T) {
			r := require.New(t)
			id := recordID{
				encryptedBucket: "b-01",
				storedKey:       "x:y",
				cipher:          example.cipher,
			}
			keys := &testKeys{key: bytes.Repeat([]byte{0x42}, testKeyBytes)}
			props := objectProperties{
				Key:  id.storedKey,
				Size: new(int64(len(testRecordBody))),
				Backup: &backupProperties{
					ETag: "original",
					ACL: &dom.ObjectACL{
						Owner: "alice",
						Grants: []dom.ObjectGrant{{
							User:       "bob",
							Permission: "READ",
						}},
					},
				},
			}
			stream, err := id.encryptV1(t.Context(), keys, props, strings.NewReader(testRecordBody))
			r.NoError(err)
			var dst bytes.Buffer
			r.NoError(stream.writeTo(&dst))
			stored := dst.Bytes()
			r.Equal(1, keys.generated)
			r.True(ValidRecordCipher(example.cipher))

			prefix := fmt.Sprintf("CHRB\x01%c\x00\x11vault:v10:wrapped", example.code)
			r.GreaterOrEqual(len(stored), len(prefix)+example.nonceBytes)
			r.Equal(prefix, string(stored[:len(prefix)]))
			nonce := stored[len(prefix) : len(prefix)+example.nonceBytes]
			aad := []byte(prefix + string(nonce) + "\x00\x04b-01\x00\x03x:y")

			p := example.read(t, keys.key, nonce, aad, stored[len(prefix)+len(nonce):])
			r.GreaterOrEqual(len(p), 4)
			n := int(binary.BigEndian.Uint32(p))
			r.LessOrEqual(4+n, len(p))
			r.JSONEq(`{
				"key":"x:y",
				"size":11,
				"backup":{
					"etag":"original",
					"acl":{"owner":"alice","acl":[{"u":"bob","p":"READ"}]}
				}
			}`, string(p[4:4+n]))
			r.Equal(testRecordBody, string(p[4+n:]))
		})
	}
}

func (example recordExample) read(t *testing.T, key, nonce, aad, stored []byte) []byte {
	t.Helper()
	r := require.New(t)
	if example.nonceBytes != 0 {
		newCipher := chacha20poly1305.New
		if example.code == 7 {
			newCipher = chacha20poly1305.NewX
		}
		cipher, err := newCipher(key)
		r.NoError(err)
		var dst bytes.Buffer
		writer := sio.NewStream(cipher, testSegment).DecryptWriter(&dst, nonce, aad)
		_, err = writer.Write(stored)
		r.NoError(err)
		r.NoError(writer.Close())
		return dst.Bytes()
	}
	var primitive tink.StreamingAEAD
	var err error
	if example.code == 2 || example.code == 3 {
		primitive, err = subtle.NewAESGCMHKDF(key, "SHA256", example.aesBytes, testSegment, 0)
	} else {
		primitive, err = subtle.NewAESCTRHMAC(key, "SHA256", example.aesBytes, "SHA256", 32, testSegment, 0)
	}
	r.NoError(err)
	reader, err := primitive.NewDecryptingReader(bytes.NewReader(stored), aad)
	r.NoError(err)
	plaintext, err := io.ReadAll(reader)
	r.NoError(err)
	return plaintext
}

func TestEncryptedRecordInvalidCipher(t *testing.T) {
	r := require.New(t)
	keys := &testKeys{key: make([]byte, testKeyBytes)}
	for _, name := range []entity.Cipher{
		"",
		"unknown",
		"AES-256-GCM-HKDF",
		"chacha20-poly1305 ",
	} {
		id := recordID{
			encryptedBucket: "b-01",
			storedKey:       "x",
			cipher:          name,
		}
		props := objectProperties{
			Key:  id.storedKey,
			Size: new(int64(0)),
		}
		_, err := id.encryptV1(t.Context(), keys, props, bytes.NewReader(nil))
		r.ErrorIs(err, dom.ErrInvalidArg, "cipher %q", name)
		r.False(ValidRecordCipher(name))
	}
	r.Zero(keys.generated)
}

func testRecord(t *testing.T, id recordID, keys DataKeys, body []byte) []byte {
	t.Helper()
	r := require.New(t)
	props := objectProperties{
		Key:  id.storedKey,
		Size: new(int64(len(body))),
	}
	stream, err := id.encryptV1(t.Context(), keys, props, bytes.NewReader(body))
	r.NoError(err)
	var dst bytes.Buffer
	dst.Grow(int(*stream.properties.Size))
	r.NoError(stream.writeTo(&dst))
	r.Equal(*stream.properties.Size, int64(dst.Len()))
	return dst.Bytes()
}

type finalErrorReader struct {
	*bytes.Reader
	err error
}

func (src finalErrorReader) Read(p []byte) (int, error) {
	n, err := src.Reader.Read(p)
	if src.Len() == 0 {
		return n, src.err
	}
	return n, err
}

func TestEncryptedRecordInputError(t *testing.T) {
	for _, example := range recordExamples {
		for _, size := range []int{
			0,
			2 * testSegment,
		} {
			t.Run(fmt.Sprintf("%s/%d", example.cipher, size), func(t *testing.T) {
				r := require.New(t)
				id := recordID{
					cipher:          example.cipher,
					encryptedBucket: "a",
					storedKey:       "item",
				}
				keys := &testKeys{key: bytes.Repeat([]byte{9}, testKeyBytes)}
				body := testRecord(t, id, keys, make([]byte, size))
				src := finalErrorReader{
					Reader: bytes.NewReader(body),
					err:    io.ErrUnexpectedEOF,
				}
				stream, err := id.decrypt(t.Context(), keys, int64(len(body)), src)
				if err == nil {
					err = stream.writeTo(io.Discard)
				}
				r.ErrorIs(err, io.ErrUnexpectedEOF)

				stream, err = id.decrypt(t.Context(), keys, int64(len(body)), iotest.DataErrReader(bytes.NewReader(body)))
				r.NoError(err)
				r.NoError(stream.writeTo(io.Discard))
			})
		}
	}
}

func TestEncryptedRecordRejectsChanges(t *testing.T) {
	for _, example := range recordExamples {
		for _, size := range []int{
			0,
			2 * testSegment,
		} {
			t.Run(fmt.Sprintf("%s/%d", example.cipher, size), func(t *testing.T) {
				r := require.New(t)
				id := recordID{
					cipher:          example.cipher,
					encryptedBucket: "b-01",
					storedKey:       "a:b",
				}
				keys := &testKeys{key: bytes.Repeat([]byte{9}, testKeyBytes)}
				wrong := &testKeys{key: bytes.Repeat([]byte{8}, testKeyBytes)}
				body := testRecord(t, id, keys, bytes.Repeat([]byte{42}, size))

				fails := func(binding recordID, k DataKeys, stored []byte) {
					t.Helper()
					stream, err := binding.decrypt(t.Context(), k, int64(len(stored)), bytes.NewReader(stored))
					if err == nil {
						err = stream.writeTo(io.Discard)
					}
					r.Error(err)
				}

				fails(id, wrong, body)
				moved := id
				moved.settings = true
				fails(moved, keys, body)
				moved = id
				moved.storedKey = "a%3Ab"
				fails(moved, keys, body)
				moved = id
				moved.encryptedBucket = "b-02"
				fails(moved, keys, body)

				fails(id, keys, body[:len(body)-1])
				fails(id, keys, append(bytes.Clone(body), 0))
				for _, pos := range []int{
					4,
					5,
					8,
					len(testPrefix),
					len(body) / 2,
					len(body) - 1,
				} {
					body[pos] ^= 1
					fails(id, keys, body)
					body[pos] ^= 1
				}
			})
		}
	}
}

func TestEncryptedRecordInvalidPrefix(t *testing.T) {
	r := require.New(t)
	id := recordID{
		encryptedBucket: "b-01",
		storedKey:       "abc",
	}
	keys := &testKeys{}
	for _, prefix := range []string{
		"",
		"plaintext",
		"BADS\x01\x02\x00\x01x",
		"CHRB\x01\x01\x00\x01w",
		"CHRB\x01\x08\x00\x01w",
		"CHRB\x01\x02\x00\x00",
		"CHRB\x01\x02\x10\x01" + strings.Repeat("x", testMaxWrapped+1),
		"CHRB\x01\x02\x00\x04xx",
		"CHRB\x01\x02\x00\x01\n",
		"CHRB\x01\x06\x00\x01x1234567",
		"CHRB\x01\x07\x00\x01x1234567890123456789",
	} {
		t.Run(fmt.Sprintf("%x", prefix[:min(len(prefix), 8)]), func(t *testing.T) {
			r := require.New(t)
			_, err := id.decrypt(t.Context(), keys, testSegment, strings.NewReader(prefix))
			r.Error(err)
			r.Empty(keys.opened)
		})
	}

	_, err := id.decrypt(t.Context(), keys, testSegment, strings.NewReader("CHRB\x02"))
	r.ErrorContains(err, "unsupported backup format version 2")
	r.Empty(keys.opened)

	_, err = id.decrypt(t.Context(), keys, int64(len(testPrefix)), strings.NewReader(testPrefix))
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.Empty(keys.opened)
}

type finalWriteError struct {
	remaining int64
	err       error
}

func (dst *finalWriteError) Write(p []byte) (int, error) {
	dst.remaining -= int64(len(p))
	if dst.remaining <= 0 {
		return len(p) - 1, dst.err
	}
	return len(p), nil
}

func TestEncryptedRecordWriteErrors(t *testing.T) {
	for _, example := range recordExamples {
		t.Run(string(example.cipher), func(t *testing.T) {
			r := require.New(t)
			id := recordID{
				encryptedBucket: "b-01",
				storedKey:       "test",
				cipher:          example.cipher,
			}
			keys := &testKeys{key: bytes.Repeat([]byte{1}, testKeyBytes)}
			props := objectProperties{
				Key:  id.storedKey,
				Size: new(int64(1)),
			}
			makeStream := func(src io.Reader) *recordStream {
				t.Helper()
				stream, err := id.encryptV1(t.Context(), keys, props, src)
				r.NoError(err)
				return stream
			}

			r.ErrorIs(makeStream(strings.NewReader("")).writeTo(io.Discard), dom.ErrInvalidArg)
			r.ErrorIs(makeStream(strings.NewReader("xx")).writeTo(io.Discard), dom.ErrInvalidArg)
			r.ErrorIs(makeStream(iotest.ErrReader(io.ErrClosedPipe)).writeTo(io.Discard), io.ErrClosedPipe)

			stream := makeStream(strings.NewReader("x"))
			r.ErrorIs(stream.writeTo(&finalWriteError{remaining: *stream.properties.Size}), io.ErrShortWrite)
			stream = makeStream(strings.NewReader("x"))
			failure := errors.New("final write")
			r.ErrorIs(stream.writeTo(&finalWriteError{
				remaining: *stream.properties.Size,
				err:       failure,
			}), failure)
		})
	}
}

func TestEncryptedRecordBadProperties(t *testing.T) {
	r := require.New(t)
	id := recordID{
		cipher:          testCipher,
		encryptedBucket: "b-01",
		storedKey:       "test",
	}
	keys := &testKeys{key: bytes.Repeat([]byte{3}, testKeyBytes)}
	for _, props := range []objectProperties{
		{Key: id.storedKey},
		{
			Key:     id.storedKey,
			NameKey: "unknown",
			Size:    new(int64(0)),
		},
		{
			Key:  id.storedKey,
			Size: new(int64(-1)),
		},
		{
			Key:  "wrong",
			Size: new(int64(0)),
		},
		{
			Key:  id.storedKey,
			Size: new(int64(1 << 62)),
		},
		{
			Key:      id.storedKey,
			Size:     new(int64(0)),
			Metadata: map[string]string{"large": strings.Repeat("x", testMaxProperties)},
		},
		{
			Key:         id.storedKey,
			Size:        new(int64(0)),
			ContentType: new("\xff"),
		},
	} {
		_, err := id.encryptV1(t.Context(), keys, props, bytes.NewReader(nil))
		r.ErrorIs(err, dom.ErrInvalidArg)
	}
	r.Zero(keys.generated)
}

func TestEncryptedRecordSegmentBoundary(t *testing.T) {
	data := bytes.Repeat([]byte{4}, testPartSize)
	for _, example := range recordExamples {
		id := recordID{
			cipher:          example.cipher,
			encryptedBucket: "b-01",
			storedKey:       "x",
		}
		keys := &testKeys{key: bytes.Repeat([]byte{7}, testKeyBytes)}
		prefix := len(testPrefix) + example.nonceBytes
		segment := testSegment
		header := 0
		if example.nonceBytes > 0 {
			segment += example.tagBytes
		} else {
			header = 8 + example.aesBytes
		}

		// Subtract the overhead at each target to find the body size.
		// Both sizes have the same number of digits in the JSON frame.
		for _, segments := range []int{
			1,
			2,
			testPartSize / testSegment,
		} {
			target := min(prefix+segments*segment, testPartSize)
			frame := 4 + len(fmt.Sprintf(`{"key":"x","size":%d}`, target))
			boundary := target - prefix - header - segments*example.tagBytes - frame
			for _, delta := range []int{
				-1,
				0,
				1,
			} {
				t.Run(fmt.Sprintf("%s/%d/%+d", example.cipher, target, delta), func(t *testing.T) {
					r := require.New(t)
					body := data[:boundary+delta]
					stored := testRecord(t, id, keys, body)
					expected := target + delta
					if delta > 0 && target != testPartSize {
						expected += example.tagBytes
					}
					r.Equal(expected, len(stored))

					stream, err := id.decrypt(t.Context(), keys, int64(len(stored)), bytes.NewReader(stored))
					r.NoError(err)
					var decoded bytes.Buffer
					decoded.Grow(len(body))
					r.NoError(stream.writeTo(&decoded))
					r.True(bytes.Equal(body, decoded.Bytes()))
				})
			}
		}
	}
}

func TestEncryptedRecordRejectsInvalidHeader(t *testing.T) {
	r := require.New(t)
	id := recordID{
		encryptedBucket: "b-01",
		storedKey:       "x",
	}
	keys := &testKeys{key: bytes.Repeat([]byte{7}, testKeyBytes)}
	primitive, err := subtle.NewAESGCMHKDF(keys.key, "SHA256", 32, testSegment, 0)
	r.NoError(err)
	aad := []byte(testPrefix + "\x00\x04b-01\x00\x01x")
	for _, raw := range []string{
		"",
		`{"key":"x"}`,
		`{"key":"x","size":null}`,
		`{"key":"x","size":1}`,
		`{"key":"x","size":0,"size":0}`,
		`{"key":"x","size":0,"tags":{}}`,
		`{"key":"x","size":0}{}`,
		"{\xff}",
	} {
		t.Run(raw, func(t *testing.T) {
			r := require.New(t)
			buf := bytes.NewBufferString(testPrefix)
			w, err := primitive.NewEncryptingWriter(buf, aad)
			r.NoError(err)
			r.NoError(binary.Write(w, binary.BigEndian, uint32(len(raw))))
			_, err = io.WriteString(w, raw)
			r.NoError(err)
			r.NoError(w.Close())
			_, err = id.decrypt(t.Context(), keys, int64(buf.Len()), buf)
			r.ErrorIs(err, dom.ErrInvalidArg)
		})
	}
}
