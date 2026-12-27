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
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/objstore"
)

// Copy through the common client in both directions. The S3 requests show
// which headers survive the round trip and whether a failed copy was published.

const (
	testPartSize        = 16 << 20
	testEncryptedBucket = "archive"
	testNonXMLKey       = "\x1f箓㕆ᓞ碌髼蔑渃⡿" // XML 1.0 cannot represent the leading control character.
	testExpiration      = "Tue, 06 May 2036 09:00:00 GMT"
	testSourceETag      = `"snapshot"`
)

type backupRequest struct {
	method  string
	header  http.Header
	data    []byte
	version string
}

func backupEndpoint(t *testing.T, name string, data []byte, headers http.Header, calls chan<- backupRequest) objstore.Common {
	t.Helper()
	client, backend := newFakeS3Client(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path != "/"+name+"/"+testRecordKey && req.URL.Path != "/"+name+"/item" {
				next.ServeHTTP(w, req)
				return
			}
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			select {
			case calls <- backupRequest{
				method:  req.Method,
				header:  req.Header.Clone(),
				data:    body,
				version: req.URL.Query().Get("versionId"),
			}:
			default:
				t.Errorf("unexpected extra %s on %s", req.Method, req.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			if req.Method == http.MethodPut {
				w.Header().Set("ETag", `"published"`)
				return
			}
			w.Header().Set("ETag", testSourceETag)
			for k, v := range headers {
				w.Header()[k] = v
			}

			if r := req.Header.Get("Range"); r != "" {
				var start int
				var end int
				if _, err := fmt.Sscanf(r, "bytes=%d-%d", &start, &end); err != nil || start < 0 || start > end || end >= len(data) {
					t.Errorf("invalid range %q", r)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data[start : end+1])
				return
			}
			_, _ = w.Write(data)
		})
	})
	require.NoError(t, backend.CreateBucket(name))
	return objstore.WrapS3common(client)
}

func backupHeaders() http.Header {
	h := make(http.Header)
	h.Set("Content-Type", "text/plain")
	h.Set("Content-Encoding", "gzip")
	h.Set("Cache-Control", "private, max-age=100")
	h.Set("Content-Disposition", `inline; filename="photo"`)
	h.Set("Content-Language", "de")
	h.Set("Expires", testExpiration)
	h.Set("X-Amz-Meta-Content-Type", "metadata")
	h.Set("X-Amz-Meta-Description", "album 1")
	h.Set("X-Amz-Meta-Empty", "")
	h.Set("X-Amz-Meta-X-Amz-Meta-Inner", "nested")
	return h
}

func TestEncryptedCopyRoundTrip(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var input bytes.Buffer
	writer := gzip.NewWriter(&input)
	_, err := io.WriteString(writer, "an independently compressed representation")
	r.NoError(err)
	r.NoError(writer.Close())

	headers := backupHeaders()
	calls := make(chan backupRequest, 5)
	from := backupEndpoint(t, "source", input.Bytes(), headers, calls)
	dest := backupEndpoint(t, testEncryptedBucket, nil, nil, calls)
	obj := storedObject{
		client: from,
		bucket: "source",
		info: objstore.CommonObjectInfo{
			Key:  testRecordKey,
			Etag: "snapshot",
			Size: uint64(input.Len()),
		},
	}

	enc := encryptedCopy{
		format: entity.FormatChorusV1,
		cipher: entity.DefaultCipher,
		keys:   &testKeys{key: make([]byte, testKeyBytes)},
	}
	_, err = enc.transfer(ctx, obj, dest, NewFile("", testEncryptedBucket, obj.info.Key), func() error { return nil })
	r.NoError(err)

	r.Len(calls, 2)
	get := <-calls
	r.Equal(http.MethodGet, get.method)
	r.Equal(testSourceETag, get.header.Get("If-Match"))
	r.Contains(get.header.Get("Authorization"), "if-match")

	put := <-calls
	r.Equal(http.MethodPut, put.method)
	r.Equal("application/octet-stream", put.header.Get("Content-Type"))
	for name := range headers {
		if name != "Content-Type" {
			r.NotContains(put.header, name)
		}
	}
	r.False(bytes.Contains(put.data, input.Bytes()))
	r.False(bytes.Contains(put.data, []byte("album 1")))

	t.Log("Recovering from the encrypted bytes with no source headers or writer state")
	target := backupEndpoint(t, "target", nil, nil, calls)
	obj.info.Size = uint64(len(put.data))
	obj.info.VersionID = "v/+2"
	versionHeaders := make(http.Header)
	versionHeaders.Set("X-Amz-Version-Id", obj.info.VersionID)
	encryptedClient := backupEndpoint(t, testEncryptedBucket, put.data, versionHeaders, calls)

	dec := encryptedCopy{
		keys:   &testKeys{key: make([]byte, testKeyBytes)},
		format: entity.FormatAuto,
	}
	obj.client = encryptedClient
	obj.bucket = testEncryptedBucket
	_, err = dec.transfer(ctx, obj, target, NewFile("", "target", obj.info.Key), func() error { return nil })
	r.NoError(err)

	r.Len(calls, 2)
	get = <-calls
	r.Equal(obj.info.VersionID, get.version)
	r.Empty(get.header.Get("If-Match"))

	restored := <-calls
	r.Equal(input.Bytes(), restored.data)
	for name, values := range headers {
		r.Equal(values, restored.header.Values(name), name)
	}

	t.Log("An unsupported format must fail before key access or a destination request")
	future := bytes.Clone(put.data)
	future[4] = 2
	obj.client = backupEndpoint(t, testEncryptedBucket, future, versionHeaders, calls)
	keys := &testKeys{}
	dec.keys = keys
	_, err = dec.transfer(ctx, obj, target, NewFile("", "target", obj.info.Key), func() error { return nil })
	r.ErrorContains(err, "unsupported backup format version 2")
	r.True(IsNonRetryableErr(err))
	r.Empty(keys.opened)
	r.Len(calls, 1)
	r.Equal(http.MethodGet, (<-calls).method)
}

func TestEncryptedCopyReadsTagsWithoutCount(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	data := []byte("<Tagging><TagSet><Tag><Key>category</Key><Value>keep</Value></Tag></TagSet></Tagging>")
	headers := make(http.Header)
	headers.Set("X-Amz-Version-Id", "null")
	headers.Set("Last-Modified", testExpiration)
	headers.Set("Content-Length", strconv.Itoa(len(data)))
	calls := make(chan backupRequest, 2)
	client := backupEndpoint(t, "source", data, headers, calls)

	info, err := client.ObjectInfo(ctx, "source", testRecordKey)
	r.NoError(err)
	source := storedObject{
		client: client,
		bucket: "source",
		info:   *info,
	}
	tags, err := source.tags(ctx)
	r.NoError(err)
	r.Equal(map[string]string{"category": "keep"}, tags)
	r.Len(calls, 2)
	r.Equal(http.MethodHead, (<-calls).method)
	r.Equal("null", (<-calls).version)
}

func TestEncryptedCopyTargetBinding(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	calls := make(chan backupRequest, 4)
	keys := &testKeys{key: bytes.Repeat([]byte{7}, testKeyBytes)}
	input := []byte(testRecordBody)
	from := backupEndpoint(t, "source", input, nil, calls)
	to := backupEndpoint(t, testEncryptedBucket, nil, nil, calls)
	src := storedObject{
		client: from,
		bucket: "source",
		info: objstore.CommonObjectInfo{
			Key:  testRecordKey,
			Etag: "snapshot",
			Size: uint64(len(input)),
		},
	}

	enc := encryptedCopy{
		format: entity.FormatChorusV1,
		cipher: testCipher,
		keys:   keys,
	}
	authorize := func() error { return nil }

	dst := NewFile("secondary", testEncryptedBucket, "other")
	_, err := enc.transfer(ctx, src, to, dst, authorize)
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.Zero(keys.generated, "reject a mismatched target before opening a new record")
	r.Empty(calls)

	dst.Name = src.info.Key
	_, err = enc.transfer(ctx, src, to, dst, authorize)
	r.NoError(err)
	r.Len(calls, 2)
	r.Equal(http.MethodGet, (<-calls).method)
	put := <-calls
	r.Equal(http.MethodPut, put.method)

	body := put.data
	src.client = backupEndpoint(t, testEncryptedBucket, body, nil, calls)
	src.bucket = dst.Bucket
	src.info.Size = uint64(len(body))
	dec := encryptedCopy{
		format: entity.FormatAuto,
		keys:   keys,
	}

	dst = NewFile("recovery", "restored", "other")
	_, err = dec.transfer(ctx, src, to, dst, authorize)
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.Empty(calls, "no read or write when the destination does not match the locked name")

	t.Log("An obfuscating writer must never fall back to a visible destination")
	hidden := &Encryption{
		Options: entity.ReplicationEncryption{
			Format:         entity.FormatChorusV1,
			ObfuscateNames: true,
			WrappedNameKey: testWrappedKey,
		},
		Keys: keys,
	}

	service := S3CopySvc{}
	policy := entity.NewBucketReplicationPolicy("user", "primary", "source", "secondary", testEncryptedBucket)
	id := entity.UniversalFromBucketReplication(policy)
	sourceFile := NewFile("primary", "source", testRecordKey)
	targetFile := NewFile("secondary", testEncryptedBucket, testRecordKey)
	err = service.CopyObjectWithOptions(ctx, id, sourceFile, targetFile, Options{Encryption: hidden})
	r.ErrorIs(err, dom.ErrInvalidArg)

	hidden.Keys = nil
	err = service.CopyObjectWithOptions(ctx, id, sourceFile, targetFile, Options{Encryption: hidden})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestEncryptedCopyContentType(t *testing.T) {
	for _, present := range []bool{
		false,
		true,
	} {
		for _, data := range []string{
			"",
			"x",
		} {
			t.Run("present="+strconv.FormatBool(present)+"/size="+strconv.Itoa(len(data)), func(t *testing.T) {
				r := require.New(t)
				headers := make(http.Header)
				headers["Content-Type"] = nil
				if present {
					headers.Set("Content-Type", "")
				}
				calls := make(chan backupRequest, 4)
				from := backupEndpoint(t, "source", []byte(data), headers, calls)
				dest := backupEndpoint(t, testEncryptedBucket, nil, nil, calls)
				obj := storedObject{
					client: from,
					bucket: "source",
					info: objstore.CommonObjectInfo{
						Key:  testRecordKey,
						Etag: "snapshot",
						Size: uint64(len(data)),
					},
				}
				c := encryptedCopy{
					format: entity.FormatChorusV1,
					cipher: entity.DefaultCipher,
					keys:   &testKeys{key: make([]byte, testKeyBytes)},
				}
				authorize := func() error { return nil }
				_, err := c.transfer(t.Context(), obj, dest, NewFile("", testEncryptedBucket, obj.info.Key), authorize)
				r.NoError(err)

				r.Len(calls, 2)
				r.Equal(http.MethodGet, (<-calls).method)
				put := <-calls
				r.Equal(http.MethodPut, put.method)

				encryptedClient := backupEndpoint(t, testEncryptedBucket, put.data, nil, calls)
				target := backupEndpoint(t, "target", nil, nil, calls)
				obj.info.Size = uint64(len(put.data))
				c.format = entity.FormatAuto
				obj.client = encryptedClient
				obj.bucket = testEncryptedBucket
				_, err = c.transfer(t.Context(), obj, target, NewFile("", "target", obj.info.Key), authorize)
				r.NoError(err)

				r.Len(calls, 2)
				r.Equal(http.MethodGet, (<-calls).method)
				restored := <-calls
				r.Equal(http.MethodPut, restored.method)
				r.Equal(headers.Values("Content-Type"), restored.header.Values("Content-Type"))
				r.Equal(data, string(restored.data))
			})
		}
	}
}

type sourceFailure struct {
	name   string
	header string
	value  string
}

func TestEncryptedCopyRejectsUnexpectedMetadata(t *testing.T) {
	for _, tc := range []sourceFailure{
		{
			name:   "oversized",
			header: "X-Amz-Meta-Too-Big",
			value:  strings.Repeat("x", maxProperties),
		},
		{
			name:   "encoded",
			header: "X-Amz-Meta-Private",
			value:  "=?UTF-8?B?cHJpdmF0ZQ==?=",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			data := []byte("hello")
			calls := make(chan backupRequest, 1)
			headers := make(http.Header)
			headers.Set(tc.header, tc.value)
			from := backupEndpoint(t, "source", data, headers, calls)
			target := backupEndpoint(t, "target", nil, nil, calls)
			obj := storedObject{
				client: from,
				bucket: "source",
				info: objstore.CommonObjectInfo{
					Key:  testRecordKey,
					Etag: "snapshot",
					Size: uint64(len(data)),
				},
			}

			enc := encryptedCopy{
				format: entity.FormatChorusV1,
				cipher: entity.DefaultCipher,
				keys:   &testKeys{key: make([]byte, testKeyBytes)},
			}
			_, err := enc.transfer(t.Context(), obj, target, NewFile("", "target", obj.info.Key), func() error {
				t.Error("unexpected publish")
				return nil
			})
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.ErrorContains(err, "unsupported user metadata")
			r.NotContains(err.Error(), "private")
			r.Len(calls, 1)
			r.Equal(http.MethodGet, (<-calls).method)
		})
	}
}

type sourceErrorCase struct {
	name      string
	code      string
	status    int
	want      error
	truncated bool
}

func TestEncryptedCopySourceFailure(t *testing.T) {
	for _, tc := range []sourceErrorCase{
		{
			name:   "missing object",
			code:   "NoSuchKey",
			status: http.StatusNotFound,
			want:   dom.ErrNotFound,
		},
		{
			name:   "missing bucket",
			code:   "NoSuchBucket",
			status: http.StatusNotFound,
			want:   dom.ErrStorageUnavailable,
		},
		{
			name:   "read denied",
			code:   "AccessDenied",
			status: http.StatusForbidden,
			want:   dom.ErrStorageUnavailable,
		},
		{
			name:      "cut body",
			status:    http.StatusOK,
			truncated: true,
			want:      dom.ErrStorageUnavailable,
		},
		{
			name:   "not encrypted",
			status: http.StatusOK,
			want:   dom.ErrInvalidArg,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			client, _ := newFakeS3Client(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path != "/source/item" {
						next.ServeHTTP(w, req)
						return
					}
					if tc.status != http.StatusOK {
						w.WriteHeader(tc.status)
						_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>private</Message></Error>", tc.code)
						return
					}
					w.Header().Set("ETag", testSourceETag)
					w.Header().Set("Content-Length", "64")
					w.WriteHeader(http.StatusOK)
					if !tc.truncated {
						_, _ = w.Write(make([]byte, 64))
					}
				})
			})
			obj := storedObject{
				client: objstore.WrapS3common(client),
				bucket: "source",
				info: objstore.CommonObjectInfo{
					Key:  "item",
					Etag: "snapshot",
					Size: 64,
				},
			}
			dec := encryptedCopy{format: entity.FormatAuto}
			trace := uploadTrace{}
			_, err := dec.transfer(t.Context(), obj, trace.client(t), NewFile("", "target", obj.info.Key), func() error {
				t.Error("unexpected publish")
				return nil
			})
			r.ErrorIs(err, tc.want)
			r.NotContains(err.Error(), "private")
			r.Equal(errors.Is(tc.want, dom.ErrInvalidArg), IsNonRetryableErr(err))

			trace.mu.Lock()
			defer trace.mu.Unlock()
			r.Empty(trace.calls)
		})
	}
}

type failingClose struct {
	objstore.ObjectReader
	closed int
}

func (f *failingClose) Close() error {
	f.closed++
	if err := f.ObjectReader.Close(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

func TestEncryptedCopyChecksSourceClose(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	keys := &testKeys{key: make([]byte, testKeyBytes)}
	id := recordID{
		cipher:          testCipher,
		encryptedBucket: "source",
		storedKey:       "item",
	}
	record := testRecord(t, id, keys, []byte("x"))
	headers := make(http.Header)
	headers.Set("Content-Length", strconv.Itoa(len(record)))
	headers.Set("Last-Modified", "Tue, 06 May 2025 09:00:00 GMT")
	headers.Set("X-Amz-Version-Id", "null")
	calls := make(chan backupRequest, 4)
	client := backupEndpoint(t, id.encryptedBucket, record, headers, calls)
	enc := Encryption{Keys: keys}
	target, err := enc.openRecord(ctx, client, id.encryptedBucket, id.storedKey)
	r.NoError(err)
	body := &failingClose{ObjectReader: target.input}
	target.input = body
	copy := encryptedCopy{
		format: entity.FormatAuto,
		target: target,
		keys:   keys,
	}
	trace := uploadTrace{}
	dst := trace.client(t)
	to := NewFile("", "target", target.Name)
	authorize := func() error {
		t.Error("unexpected publish")
		return nil
	}

	t.Log("A changed revision after waiting for the lock must stop the copy")
	changed := target.source
	changed.info.Etag = "replacement"
	_, err = copy.transfer(ctx, changed, dst, to, authorize)
	r.ErrorIs(err, dom.ErrStorageUnavailable)
	r.Zero(body.closed)

	t.Log("Even a complete transfer must check the prepared reader's close result")
	_, err = copy.transfer(ctx, target.source, dst, to, authorize)
	r.ErrorIs(err, io.ErrUnexpectedEOF)
	r.NoError(target.Close())
	r.Equal(1, body.closed)
	r.Len(calls, 2)
	r.Equal(http.MethodHead, (<-calls).method)
	r.Equal(http.MethodGet, (<-calls).method)
	trace.mu.Lock()
	defer trace.mu.Unlock()
	r.Empty(trace.calls)
}

func TestEncryptedCopyRejectsInvalidMetadata(t *testing.T) {
	for _, name := range []string{
		"",
		"colon:",
		"one two",
		"UPPER",
		"line\n",
	} {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			p := objectProperties{
				Size:     new(int64(1)),
				Metadata: map[string]string{name: "test"},
			}
			r.ErrorIs(p.validateHeaders(), dom.ErrInvalidArg)
		})
	}
}

func TestEncryptedCopyRejectsDamagedFinalSegment(t *testing.T) {
	r := require.New(t)
	id := recordID{
		cipher:          entity.DefaultCipher,
		encryptedBucket: testEncryptedBucket,
		storedKey:       "item",
	}
	keys := &testKeys{key: make([]byte, testKeyBytes)}
	record := testRecord(t, id, keys, make([]byte, 18<<20))
	record[len(record)-1] ^= 1
	headers := make(http.Header)
	headers.Set("Content-Length", strconv.Itoa(len(record)))
	calls := make(chan backupRequest, 4)
	encryptedClient := backupEndpoint(t, id.encryptedBucket, record, headers, calls)
	dst := uploadTrace{}
	obj := storedObject{
		client: encryptedClient,
		bucket: id.encryptedBucket,
		info: objstore.CommonObjectInfo{
			Key:  id.storedKey,
			Etag: "snapshot",
			Size: uint64(len(record)),
		},
	}
	decrypt := encryptedCopy{
		cipher: id.cipher,
		format: entity.FormatAuto,
		keys:   keys,
	}

	t.Log("The first plaintext part is staged before the damaged final segment is read")
	_, err := decrypt.transfer(t.Context(), obj, dst.client(t), NewFile("", "target", obj.info.Key), func() error {
		t.Error("unexpected publish")
		return nil
	})
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.True(IsNonRetryableErr(err))
	r.Len(calls, 2)
	r.Equal("bytes=0-16777215", (<-calls).header.Get("Range"))
	r.Equal(fmt.Sprintf("bytes=16777216-%d", len(record)-1), (<-calls).header.Get("Range"))

	dst.mu.Lock()
	defer dst.mu.Unlock()
	r.Equal("start part1/16777216 abort", strings.Join(dst.calls, " "))
}

func TestEncryptedCopyVerifiesAmbiguousSize(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	keys := &testKeys{key: make([]byte, testKeyBytes)}
	bucket := "target"
	names, err := openBucketNames(ctx, keys, bucket, testWrappedKey)
	r.NoError(err)
	key := names.stored(testRecordKey)
	client, backend := newFakeS3Client(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Query().Get("prefix") == namePrefix {
				_, _ = fmt.Fprintf(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>%s</Key><ETag>"snapshot"</ETag></Contents></ListBucketResult>`, key)
				return
			}
			if req.URL.Path != "/"+bucket+"/"+key {
				next.ServeHTTP(w, req)
				return
			}
			w.Header().Set("ETag", testSourceETag)
			w.Header().Set("Last-Modified", "Tue, 06 May 2025 09:00:00 GMT")
			if req.Method == http.MethodHead {
				w.Header().Set("Content-Length", "128")
				return
			}
			if req.Header.Get("Range") != "bytes=0-5" || req.Header.Get("If-Match") != testSourceETag {
				t.Error("expected a conditional read of the name mode")
			}
			w.Header().Set("Content-Range", "bytes 0-5/128")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "CHRB\x01\x82")
		})
	})
	r.NoError(backend.CreateBucket(bucket))
	enc := Encryption{}
	_, err = enc.PrepareTarget(ctx, objstore.WrapS3common(client), bucket, "visible")
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.ErrorContains(err, "obfuscated names")
}

type restoreErrorCase struct {
	name      string
	wantErr   error
	wantCalls []string
	corrupt   bool
}

func TestEncryptedRestoreChecksExistingObject(t *testing.T) {
	features.Set(&features.Config{})
	t.Cleanup(func() { features.Set(nil) })
	for _, tc := range []restoreErrorCase{
		{
			name:    "missing destination",
			wantErr: dom.ErrStorageUnavailable,
			wantCalls: []string{
				http.MethodHead,
				"verify",
				http.MethodGet,
			},
		},
		{
			name:    "corrupt backup",
			corrupt: true,
			wantErr: dom.ErrInvalidArg,
			wantCalls: []string{
				http.MethodHead,
				"verify",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			calls := make(chan string, len(tc.wantCalls))
			record := func(call string) {
				select {
				case calls <- call:
				default:
					t.Errorf("unexpected extra call %s", call)
				}
			}
			client, backend := newFakeS3Client(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path != "/target/item" {
						next.ServeHTTP(w, req)
						return
					}
					record(req.Method)
					if req.Method == http.MethodHead {
						w.Header().Set("Content-Length", "1")
						w.Header().Set("ETag", testSourceETag)
						w.Header().Set("Last-Modified", testExpiration)
						return
					}
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
				})
			})
			r.NoError(backend.CreateBucket("target"))
			stream := &recordStream{
				properties: objectProperties{
					Size:   new(int64(1)),
					Backup: &backupProperties{ETag: "snapshot"},
				},
				writeTo: func(w io.Writer) error {
					record("verify")
					if tc.corrupt {
						return dom.ErrInvalidArg
					}
					_, err := io.WriteString(w, "a")
					return err
				},
			}
			restore := encryptedCopy{target: &ObjectTarget{stream: stream}}
			err := restore.backupObject(t.Context(), storedObject{}, objstore.WrapS3common(client), NewFile("", "target", "item"), entity.ModeRestore, func() error {
				t.Fatal("neither failure may publish an object")
				return nil
			})
			r.ErrorIs(err, tc.wantErr)
			r.NotErrorIs(err, dom.ErrNotFound, "only a missing source can be skipped")
			r.Equal(errors.Is(tc.wantErr, dom.ErrInvalidArg), IsNonRetryableErr(err))
			r.Len(calls, len(tc.wantCalls))
			for _, want := range tc.wantCalls {
				r.Equal(want, <-calls, "verify the backup before opening the destination object")
			}
		})
	}
}

type uploadTrace struct {
	mu    sync.Mutex
	calls []string
	parts [][]byte
	retry bool
}

func (h *uploadTrace) client(t *testing.T) objstore.Common {
	t.Helper()
	client, backend := newFakeS3Client(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path != "/target/item" {
				next.ServeHTTP(w, req)
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			q := req.URL.Query()
			call := "put"
			switch {
			case q.Has("uploads"):
				call = "start"
			case q.Has("partNumber"):
				call = fmt.Sprintf("part%s/%d", q.Get("partNumber"), req.ContentLength)
			case req.Method == http.MethodDelete:
				call = "abort"
			case req.Method == http.MethodPost:
				call = "complete"
			}
			h.calls = append(h.calls, call)
			if !h.retry || !q.Has("partNumber") {
				next.ServeHTTP(w, req)
				return
			}
			digest := sha256.New()
			req.Body = io.NopCloser(io.TeeReader(req.Body, digest))
			if len(h.parts) == 0 {
				if _, err := io.Copy(io.Discard, req.Body); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			} else {
				next.ServeHTTP(w, req)
			}
			h.parts = append(h.parts, digest.Sum(nil))
		})
	})
	require.NoError(t, backend.CreateBucket("target"))
	return objstore.WrapS3common(client)
}

type emptyBlocks struct{}

func (emptyBlocks) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func uploadStream(size int64) *recordStream {
	return &recordStream{
		properties: objectProperties{
			Key:  "item",
			Size: new(size),
		},
		writeTo: func(w io.Writer) error {
			_, err := io.CopyN(w, emptyBlocks{}, size)
			return err
		},
	}
}

func TestEncryptedUploadRetriesSamePart(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	data := make([]byte, testPartSize+1)
	for i := range data {
		data[i] = byte(i % 251)
	}
	id := recordID{
		encryptedBucket: "target",
		storedKey:       "item",
		cipher:          testCipher,
	}
	props := objectProperties{
		Key:  id.storedKey,
		Size: new(int64(len(data))),
	}

	keys := &testKeys{key: bytes.Repeat([]byte{7}, testKeyBytes)}
	stream, err := id.encryptV1(ctx, keys, props, bytes.NewReader(data))
	r.NoError(err)
	var record bytes.Buffer
	write := stream.writeTo
	stream.writeTo = func(w io.Writer) error {
		return write(io.MultiWriter(w, &record))
	}

	trace := uploadTrace{retry: true}
	result, err := uploadEncrypted(ctx, trace.client(t), id.encryptedBucket, stream, objstore.ObjectWriteOptions{}, func() error { return nil })
	r.NoError(err)
	r.EqualValues(record.Len(), result.Size)
	r.Equal(1, keys.generated)
	first := sha256.Sum256(record.Bytes()[:testPartSize])
	last := sha256.Sum256(record.Bytes()[testPartSize:])

	trace.mu.Lock()
	defer trace.mu.Unlock()
	r.Equal(fmt.Sprintf("start part1/16777216 part1/16777216 part2/%d complete", record.Len()-testPartSize), strings.Join(trace.calls, " "))
	r.Equal([][]byte{
		first[:],
		first[:],
		last[:],
	}, trace.parts)
}

func TestEncryptedUploadXMLKey(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client, backend := newFakeS3Client(t, nil)
	r.NoError(backend.CreateBucket("target"))

	stream := uploadStream(testPartSize + 1)
	stream.properties.Key = testNonXMLKey
	common := objstore.WrapS3common(client)
	_, err := uploadEncrypted(ctx, common, "target", stream, objstore.ObjectWriteOptions{}, func() error { return nil })
	r.ErrorIs(err, dom.ErrInvalidArg)

	uploads, err := listUploads(ctx, client, "target", "")
	r.NoError(err)
	r.Empty(uploads)

	t.Log("Hiding the name allows upload but the original still needs to survive a multipart restore")
	src := storedObject{
		client: common,
		info: objstore.CommonObjectInfo{
			Key:  testNonXMLKey,
			Size: uint64(*stream.properties.Size),
		},
	}
	target := &ObjectTarget{Name: "short"}
	enc := encryptedCopy{
		format: entity.FormatChorusV1,
		target: target,
	}
	_, err = enc.transfer(ctx, src, common, NewFile("", "target", "short"), func() error { return nil })
	r.ErrorIs(err, dom.ErrInvalidArg)
	r.ErrorContains(err, "multipart XML")

	small := uploadStream(1)
	small.properties.Key = testNonXMLKey
	_, err = uploadEncrypted(ctx, common, "target", small, objstore.ObjectWriteOptions{}, func() error { return nil })
	r.NoError(err)
}

type failedUploadCase struct {
	name    string
	size    int64
	writeTo func(io.Writer) error
	cancel  bool
	wantErr error
	calls   string
}

func TestEncryptedUploadCannotPublish(t *testing.T) {
	failAfter := func(size int64) func(io.Writer) error {
		return func(w io.Writer) error {
			if _, err := io.CopyN(w, emptyBlocks{}, size); err != nil {
				return err
			}
			return io.ErrUnexpectedEOF
		}
	}

	for _, tc := range []failedUploadCase{
		{
			name:    "read",
			size:    testPartSize + 1,
			writeTo: failAfter(testPartSize),
			wantErr: dom.ErrInvalidArg,
			calls:   "start part1/16777216 abort",
		},
		{
			name:    "authorize",
			size:    testPartSize + 1,
			wantErr: dom.ErrPolicy,
			calls:   "start part1/16777216 part2/1 abort",
		},
		{
			name:    "cancel",
			size:    testPartSize + 1,
			cancel:  true,
			wantErr: context.Canceled,
			calls:   "start part1/16777216 part2/1 abort",
		},
		{
			name:    "last bytes",
			size:    testPartSize + 1,
			writeTo: failAfter(testPartSize + 1),
			wantErr: dom.ErrInvalidArg,
			calls:   "start part1/16777216 part2/1 abort",
		},
		{
			name:    "zero bytes",
			size:    0,
			writeTo: failAfter(0),
			wantErr: dom.ErrInvalidArg,
			calls:   "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			trace := uploadTrace{}
			client := trace.client(t)
			stream := uploadStream(tc.size)
			if tc.writeTo != nil {
				stream.writeTo = tc.writeTo
			}

			_, err := uploadEncrypted(ctx, client, "target", stream, objstore.ObjectWriteOptions{}, func() error {
				trace.mu.Lock()
				defer trace.mu.Unlock()
				r.Equal("start part1/16777216 part2/1", strings.Join(trace.calls, " "))
				if tc.cancel {
					cancel()
					return nil
				}
				return dom.ErrPolicy
			})
			r.ErrorIs(err, tc.wantErr)

			trace.mu.Lock()
			defer trace.mu.Unlock()
			r.Equal(tc.calls, strings.Join(trace.calls, " "))
		})
	}
}
