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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

// Keep the signed S3 requests visible to the tests. A partial read or a
// rejected part must never publish an object or abort another writer's upload.

const (
	testPartSize      = 16 << 20
	testMaxUploadSize = 10000 * testPartSize
	testNonXMLKey     = "\x1f箓㕆ᓞ碌髼蔑渃⡿" // XML 1.0 cannot represent the leading control character.
	testUploadID      = "owned/+id"
	// RGW's restore budget counts every name as a metadata header, including the grant.
	testColorBytesWithGrant = 8<<10 - len("x-amz-meta-color") - len("x-amz-meta-x-amz-grant-read") - len(`id="reader"`)
	testStartReply          = `<InitiateMultipartUploadResult><Bucket>target</Bucket><Key>item</Key><UploadId>owned/+id</UploadId></InitiateMultipartUploadResult>`
	testEndReply            = `<CompleteMultipartUploadResult><Bucket>target</Bucket><Key>item</Key><ETag>"object"</ETag></CompleteMultipartUploadResult>`
)

func newS3TestClient(t *testing.T, handler http.HandlerFunc) s3client.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/probe-health-test" || req.URL.Path == "/probe-health-test/" {
			_, _ = io.WriteString(w, versioningResponse)
			return
		}
		handler(w, req)
	}))
	t.Cleanup(server.Close)

	client, err := s3client.NewClient(t.Context(), metrics.NewS3Service(false),
		s3.StorageAddress{
			Address:       server.URL,
			DefaultRegion: regionForProbe,
		},
		s3.CredentialsV4{
			AccessKeyID:     referenceAlias,
			SecretAccessKey: fixedSecret,
		}, referenceS3, referenceAlias)
	require.NoError(t, err)
	return client
}

func TestS3ObjectExistsMissingBucket(t *testing.T) {
	r := require.New(t)
	client := newS3TestClient(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("X-Minio-Error-Code", "NoSuchBucket")
		w.WriteHeader(http.StatusNotFound)
	})
	exists, err := WrapS3common(client).ObjectExists(t.Context(), testObjectBucket, testObjectName)
	r.ErrorIs(err, ErrBucketDoesntExist)
	r.False(exists)
}

func TestListObjectsRejectsIncompletePage(t *testing.T) {
	r := require.New(t)
	client := s3Provider.client(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>true</IsTruncated><CommonPrefixes><Prefix>one/</Prefix></CommonPrefixes></ListBucketResult>`)
	})

	var listErr error
	for _, err := range client.ListObjects(t.Context(), testObjectBucket, WithDelimiter("/")) {
		listErr = err
		break
	}
	r.ErrorIs(listErr, dom.ErrStorageUnavailable)
}

func TestListObjectsReportsCanceledScan(t *testing.T) {
	r := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := s3Provider.client(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>item</Key><Size>1</Size></Contents></ListBucketResult>`)
	})

	var listErr error
	var keys []string
	for info, err := range client.ListObjects(ctx, testObjectBucket) {
		if err != nil {
			listErr = err
			break
		}
		keys = append(keys, info.Key)
		cancel()
	}
	r.Equal([]string{testObjectName}, keys)
	r.ErrorIs(listErr, context.Canceled)
}

type sourceFailure struct {
	name        string
	header      string
	value       string
	version     string
	wantErr     error
	duplicate   bool
	omitETag    bool
	wrongLength bool
}

func TestS3GetObjectRejectsUnexpectedSource(t *testing.T) {
	for _, tc := range []sourceFailure{
		{
			name:    "changed",
			header:  "ETag",
			value:   `"another"`,
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:      "duplicate version",
			header:    "X-Amz-Version-Id",
			value:     "v2",
			version:   "v2",
			duplicate: true,
			wantErr:   dom.ErrStorageUnavailable,
		},
		{
			name:    "wrong version",
			header:  "X-Amz-Version-Id",
			value:   "v1",
			version: "v2",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:    "missing version",
			version: "v2",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:    "truncated",
			header:  "Content-Length",
			value:   "6",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:    "metadata omitted",
			header:  "X-Amz-Missing-Meta",
			value:   "1",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:    "invalid date",
			header:  "Expires",
			value:   "not-a-date",
			wantErr: dom.ErrInvalidArg,
		},
		{
			name:    "invalid checksum",
			header:  "X-Amz-Checksum-Crc32",
			value:   "AAAAAA==",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:      "duplicate metadata",
			duplicate: true,
			header:    "X-Amz-Meta-Private",
			value:     "private",
			wantErr:   dom.ErrStorageUnavailable,
		},
		{
			name:    "missing metadata name",
			header:  "X-Amz-Meta-",
			value:   "private",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:    "delete marker",
			header:  "X-Amz-Delete-Marker",
			value:   "true",
			wantErr: dom.ErrStorageUnavailable,
		},
		{
			name:     "missing revision ETag",
			omitETag: true,
			wantErr:  dom.ErrInvalidArg,
		},
		{
			name:        "wrong length",
			wrongLength: true,
			wantErr:     dom.ErrStorageUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			var requests atomic.Int32
			client := s3Provider.client(t, func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.Header().Set("ETag", testObjectETag)
				if tc.header != "" {
					w.Header().Set(tc.header, tc.value)
				}
				if tc.duplicate {
					w.Header().Add(tc.header, "other")
				}
				_, _ = io.WriteString(w, "hello")
			})

			info := CommonObjectInfo{
				Etag:      testObjectETag,
				VersionID: tc.version,
				Size:      uint64(len("hello")),
			}

			wantRequests := int32(1)
			if tc.omitETag {
				info.Etag = ""
				wantRequests = 0
			}
			if tc.wrongLength {
				info.Size++
			}

			reader, err := client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(info))
			if err == nil {
				_, err = io.Copy(io.Discard, reader)
				r.NoError(reader.Close())
			}

			r.ErrorIs(err, tc.wantErr)
			r.Equal(wantRequests, requests.Load())
			r.NotContains(err.Error(), "private")
		})
	}
}

func TestS3GetObjectPinsEveryRange(t *testing.T) {
	r := require.New(t)
	data := make([]byte, objectPartSize+1)
	var calls atomic.Int32

	client := s3Provider.client(t, func(w http.ResponseWriter, req *http.Request) {
		start := int(calls.Add(1)-1) * objectPartSize
		end := min(start+objectPartSize, len(data))
		wantRange := fmt.Sprintf("bytes=%d-%d", start, end-1)
		if start >= end || req.Header.Get("Range") != wantRange || req.Header.Get("If-Match") != testObjectETag {
			t.Error("attempted an unpinned or invalid read")
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		w.Header().Set("ETag", testObjectETag)
		if start > 0 {
			w.Header().Set("ETag", `"replacement"`)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[start:end])
	})

	info := CommonObjectInfo{
		Etag: testObjectETag,
		Size: uint64(len(data)),
	}
	reader, err := client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(info))
	r.NoError(err)

	n, err := io.Copy(io.Discard, reader)
	r.ErrorIs(err, dom.ErrStorageUnavailable)
	r.EqualValues(objectPartSize, n)
	r.EqualValues(2, calls.Load())
	r.NoError(reader.Close())
}

type failingClose struct {
	io.Reader
	closed atomic.Int32
}

func (f *failingClose) Close() error {
	f.closed.Add(1)
	return io.ErrUnexpectedEOF
}

func (f *failingClose) Do(req *http.Request) (*http.Response, error) {
	h := make(http.Header)
	h.Set("ETag", testObjectETag)
	h.Set("Content-Length", "1")
	h.Set("X-Amz-Version-Id", "null")
	if req.Header.Get("If-Match") != testObjectETag {
		return nil, dom.ErrInvalidArg
	}

	return &http.Response{
		Request:       req,
		StatusCode:    http.StatusOK,
		Header:        h,
		ContentLength: 1,
		Body:          f,
	}, nil
}

type closeClient struct {
	s3client.Client
	body *failingClose
}

func (f closeClient) AWS() *awss3.Client {
	return s3client.NewAWSClient(s3.StorageAddress{Address: "https://unused.invalid"}, s3.CredentialsV4{
		AccessKeyID:     "user",
		SecretAccessKey: "key",
	}, func(o *awss3.Options) { o.HTTPClient = f.body })
}

func TestS3GetObjectSourceClose(t *testing.T) {
	r := require.New(t)
	body := &failingClose{Reader: strings.NewReader("x")}
	client := WrapS3common(closeClient{body: body})

	reader, err := client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(CommonObjectInfo{
		Etag:      testObjectETag,
		Size:      1,
		VersionID: "null",
	}))
	r.NoError(err)

	data, err := io.ReadAll(reader)
	r.NoError(err)
	r.Equal("x", string(data))
	r.ErrorIs(reader.Close(), dom.ErrStorageUnavailable)
	r.NoError(reader.Close())
	r.EqualValues(1, body.closed.Load())
}

type uploadTrace struct {
	versioned  bool
	systemUser bool
	intercept  func(http.ResponseWriter, *http.Request, string) bool
	mu         sync.Mutex
	calls      []string
	fail       string
}

func (h *uploadTrace) client(t *testing.T) Common {
	t.Helper()
	client := newS3TestClient(t, func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		if q.Has("versioning") {
			body := versioningResponse
			if h.versioned {
				body = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
			}
			_, _ = io.WriteString(w, body)
			return
		}
		if req.URL.Path != "/target/item" {
			t.Errorf("unexpected upload path %q", req.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		body, err := io.ReadAll(io.LimitReader(req.Body, 4<<10))
		if err != nil {
			t.Error(err)
		}
		if _, err := io.Copy(io.Discard, req.Body); err != nil {
			t.Error(err)
		}

		h.mu.Lock()
		defer h.mu.Unlock()

		op := "put"
		switch {
		case q.Has("uploads"):
			op = "start"
		case q.Has("partNumber"):
			op = "part" + q.Get("partNumber")
		case req.Method == http.MethodDelete:
			op = "abort"
		case req.Method == http.MethodPost:
			op = "complete"
		}
		if op != "start" && op != "put" && q.Get("uploadId") != testUploadID {
			t.Error("wrong upload")
		}
		if (op == "put" || op == "complete") &&
			(req.Header.Get("If-None-Match") != "" || req.Header.Get("If-Match") != "") {
			t.Error("a replication must be able to replace a previous copy")
		}

		call := op
		if req.Method == http.MethodPut {
			call = fmt.Sprintf("%s/%d", op, req.ContentLength)
		}
		h.calls = append(h.calls, call)

		if h.intercept != nil && h.intercept(w, req, op) {
			return
		}
		if h.writeFailure(w, op) {
			return
		}

		w.Header().Set("X-Amz-Version-Id", "written")
		switch op {
		case "start":
			_, _ = io.WriteString(w, testStartReply)
		case "complete":
			if !strings.Contains(string(body), "<PartNumber>1</PartNumber>") || !strings.Contains(string(body), "part1") {
				t.Error("missing part in completion")
			}
			_, _ = io.WriteString(w, testEndReply)
		case "abort":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("ETag", `"`+op+`"`)
		}
	})

	if h.systemUser {
		client = systemUserClient{client}
	}
	return WrapS3common(client)
}

func (h *uploadTrace) writeFailure(w http.ResponseWriter, op string) bool {
	switch h.fail {
	case op + "-metadata":
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `<Error><Code>MetadataTooLarge</Code><Message>private</Message></Error>`)
		return true
	case op:
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `<Error><Code>BadRequest</Code><Message>private</Message></Error>`)
		return true
	case op + "-lost":
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusOK)
		return true
	case op + "-empty":
		return true
	case op + "-accepted":
		w.Header().Set("ETag", `"pending"`)
		w.WriteHeader(http.StatusAccepted)
		return true
	case op + "-busy":
		if len(h.calls) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
	case op + "-embedded":
		_, _ = io.WriteString(w, `<Error><Code>InternalError</Code><Message>private</Message></Error>`)
		return true
	}
	return false
}

func (h *uploadTrace) writer(t *testing.T, ctx context.Context, size uint64) ObjectWriter {
	t.Helper()
	writer, err := h.client(t).NewObjectWriter(ctx, "target", testObjectName, size, ObjectHeaders{}, ObjectWriteOptions{})
	require.NoError(t, err)
	return writer
}

func (h *uploadTrace) requests() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.calls, " ")
}

type emptyBlocks struct{}

func (emptyBlocks) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type uploadCase struct {
	size    int64
	failure string
	calls   string
	wantErr error
}

func TestS3ObjectWriter(t *testing.T) {
	for _, tc := range []uploadCase{
		{
			size:  0,
			calls: "put/0",
		},
		{
			size:  testPartSize - 1,
			calls: "put/16777215",
		},
		{
			size:  testPartSize,
			calls: "put/16777216",
		},
		{
			size:  testPartSize + 1,
			calls: "start part1/16777216 part2/1 complete",
		},
		{
			size:  2 * testPartSize,
			calls: "start part1/16777216 part2/16777216 complete",
		},
		{
			size:    3,
			failure: "put-metadata",
			calls:   "put/3",
			wantErr: dom.ErrInvalidArg,
		},
		{
			size:    testPartSize + 1,
			failure: "start-metadata",
			calls:   "start",
			wantErr: dom.ErrInvalidArg,
		},
		{
			size:    3,
			failure: "put-empty",
			calls:   "put/3",
		},
		{
			size:    3,
			failure: "put-busy",
			calls:   "put/3",
		},
		{
			size:    3,
			failure: "put-accepted",
			calls:   "put/3",
		},
		{
			size:    3,
			failure: "put-lost",
			calls:   "put/3",
		},
		{
			size:    testPartSize + 1,
			failure: "start-empty",
			calls:   "start",
		},
		{
			size:    testPartSize + 1,
			failure: "start-busy",
			calls:   "start",
		},
		{
			size:    testPartSize + 1,
			failure: "part1",
			calls:   "start part1/16777216 abort",
		},
		{
			size:    testPartSize + 1,
			failure: "part2-empty",
			calls:   "start part1/16777216 part2/1 abort",
		},
		{
			size:    testPartSize + 1,
			failure: "complete-embedded",
			calls:   "start part1/16777216 part2/1 complete abort",
		},
		{
			size:    testPartSize + 1,
			failure: "complete-lost",
			calls:   "start part1/16777216 part2/1 complete abort",
		},
		{
			size:    testPartSize + 1,
			failure: "complete-empty",
			calls:   "start part1/16777216 part2/1 complete abort",
		},
	} {
		t.Run(fmt.Sprintf("%d_%s", tc.size, tc.failure), func(t *testing.T) {
			r := require.New(t)
			trace := uploadTrace{fail: tc.failure}
			ctx := t.Context()
			var result CommonObjectInfo

			writer, err := trace.client(t).NewObjectWriter(ctx, "target", "item", uint64(tc.size), ObjectHeaders{}, ObjectWriteOptions{})
			if err == nil {
				_, err = io.CopyN(writer, emptyBlocks{}, tc.size)
				if err == nil {
					result, err = writer.Commit(ctx)
				} else {
					_, retryErr := writer.Commit(ctx)
					r.Error(retryErr)
				}
				r.NoError(writer.Abort(ctx))
			}

			if tc.failure == "" {
				r.NoError(err)
				r.Equal("written", result.VersionID)
				r.EqualValues(tc.size, result.Size)
			} else {
				if tc.wantErr == nil {
					tc.wantErr = dom.ErrStorageUnavailable
				}
				r.ErrorIs(err, tc.wantErr)
				r.NotContains(err.Error(), "private")
			}
			r.Equal(tc.calls, trace.requests())
		})
	}
}

func TestS3ObjectWriterLimits(t *testing.T) {
	r := require.New(t)
	trace := uploadTrace{}
	client := trace.client(t)
	r.ErrorIs(client.ValidateObjectWrite(testObjectName, testMaxUploadSize+1), dom.ErrInvalidArg)
	r.NoError(client.ValidateObjectWrite(testObjectName, testMaxUploadSize))
	r.ErrorIs(client.ValidateObjectWrite(testNonXMLKey, testPartSize+1), dom.ErrInvalidArg)
	r.NoError(client.ValidateObjectWrite(testNonXMLKey, 1))

	t.Run("short", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		trace := uploadTrace{}
		writer := trace.writer(t, ctx, testPartSize+1)

		_, err := writer.Write([]byte{1})
		r.NoError(err)
		_, err = writer.Commit(ctx)
		r.ErrorIs(err, dom.ErrStorageUnavailable)

		r.NoError(writer.Abort(ctx))
		r.NoError(writer.Abort(ctx))
		r.Equal("start abort", trace.requests())
	})

	t.Run("long", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		trace := uploadTrace{}
		writer := trace.writer(t, ctx, testPartSize+1)

		_, err := io.CopyN(writer, emptyBlocks{}, testPartSize+2)
		r.ErrorIs(err, dom.ErrInvalidArg)

		r.NoError(writer.Abort(ctx))
		r.NoError(writer.Abort(ctx))
		r.Equal("start part1/16777216 abort", trace.requests())
	})

	t.Run("cancel", func(t *testing.T) {
		r := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		trace := uploadTrace{}
		writer := trace.writer(t, ctx, testPartSize+1)

		_, err := io.CopyN(writer, emptyBlocks{}, testPartSize+1)
		r.NoError(err)
		cancel()
		_, err = writer.Commit(ctx)
		r.ErrorIs(err, context.Canceled)

		r.NoError(writer.Abort(ctx))
		r.NoError(writer.Abort(ctx))
		r.Equal("start part1/16777216 part2/1 abort", trace.requests())
	})

	t.Run("abort", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		trace := uploadTrace{fail: "abort"}
		writer := trace.writer(t, ctx, testPartSize+1)

		r.Error(writer.Abort(ctx))
		r.NoError(writer.Abort(ctx))
		r.Equal("start abort", trace.requests())
	})

	t.Run("exact limit", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		trace := uploadTrace{}
		writer := trace.writer(t, ctx, testMaxUploadSize)

		r.NoError(writer.Abort(ctx))
		r.NoError(writer.Abort(ctx))
		r.Equal("start abort", trace.requests())
	})
}

func TestS3ObjectWriterAbortsOnlyOwnedUpload(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var requests []string
	var mu sync.Mutex

	client := s3Provider.client(t, func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := req.URL.Query()
		id := q.Get("uploadId")
		switch {
		case q.Has("uploads"):
			id = fmt.Sprintf("owned-%d", len(requests)+1)
			_, _ = io.WriteString(w, strings.Replace(testStartReply, testUploadID, id, 1))
		case req.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case req.Method == http.MethodPut:
			_, _ = io.Copy(io.Discard, req.Body)
			w.Header().Set("ETag", testObjectETag)
		case req.Method == http.MethodPost:
			_, _ = io.WriteString(w, testEndReply)
		}
		requests = append(requests, req.Method+" "+id)
	})
	first, err := client.NewObjectWriter(ctx, "target", "item", testPartSize+1, ObjectHeaders{}, ObjectWriteOptions{})
	r.NoError(err)
	second, err := client.NewObjectWriter(ctx, "target", "item", testPartSize+1, ObjectHeaders{}, ObjectWriteOptions{})
	r.NoError(err)
	r.NoError(first.Abort(ctx))
	_, err = io.CopyN(second, emptyBlocks{}, testPartSize+1)
	r.NoError(err)
	_, err = second.Commit(ctx)
	r.NoError(err)
	r.NoError(second.Abort(ctx))
	mu.Lock()
	defer mu.Unlock()
	r.Equal([]string{
		"POST owned-1",
		"POST owned-2",
		"DELETE owned-1",
		"PUT owned-2",
		"PUT owned-2",
		"POST owned-2",
	}, requests)
}

type systemUserClient struct{ s3client.Client }

func (systemUserClient) Capabilities() s3client.Capabilities {
	return s3client.Capabilities{SystemUser: true}
}

type ownerCase struct {
	unversioned bool
	name        string
	want        string
	size        int64
	rejected    int
	color       string
	keepOwner   bool
	stop        bool
}

func TestS3ObjectWriterOwner(t *testing.T) {
	for _, tc := range []ownerCase{
		{
			name:      "restore fits the reader grant",
			size:      1,
			color:     strings.Repeat("x", testColorBytesWithGrant),
			keepOwner: true,
			want:      "put/alice/reader",
		},
		{
			name:      "restore defers the reader grant",
			size:      1,
			color:     strings.Repeat("x", testColorBytesWithGrant+1),
			keepOwner: true,
			want:      "put/alice/",
		},
		{
			name:      "multipart restore defers the reader grant",
			size:      testPartSize + 1,
			color:     strings.Repeat("x", testColorBytesWithGrant+1),
			keepOwner: true,
			want:      "start/alice/ complete/alice/",
		},
		{
			name:        "backup with unknown owner",
			unversioned: true,
			size:        1,
			rejected:    http.StatusForbidden,
			want:        "put/alice/reader put//",
		},
		{
			name:      "restore with unknown reader",
			size:      1,
			rejected:  http.StatusNotFound,
			keepOwner: true,
			want:      "put/alice/reader put/alice/",
		},
		{
			name:      "mode changed after rejection",
			size:      1,
			rejected:  http.StatusForbidden,
			keepOwner: true,
			stop:      true,
			want:      "put/alice/reader",
		},
		{
			name:      "multipart restore",
			size:      testPartSize + 1,
			rejected:  http.StatusNotFound,
			keepOwner: true,
			want:      "start/alice/reader start/alice/ complete/alice/",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			var attempts []string
			expectedVersion := "v1"
			if tc.unversioned {
				expectedVersion = ""
			}

			trace := uploadTrace{
				systemUser: true,
				versioned:  !tc.unversioned,
				intercept: func(w http.ResponseWriter, req *http.Request, op string) bool {
					if op != "put" && op != "start" && op != "complete" {
						return false
					}

					params := req.URL.Query()
					if version := params.Get(s3.RGWVersionQueryParam); version != expectedVersion {
						t.Errorf("version on %s is %q, want %q", op, version, expectedVersion)
					}

					reader := req.Header.Get("X-Amz-Grant-Read")
					if op != "complete" && req.Header.Get("X-Amz-Meta-Color") != tc.color {
						t.Errorf("%s changed the color metadata", op)
					}
					if reader == `id="reader"` {
						reader = "reader"
					}
					attempts = append(attempts, op+"/"+params.Get(s3.RGWOwnerQueryParam)+"/"+reader)
					if len(attempts) != 1 || tc.rejected == 0 {
						return false
					}

					w.WriteHeader(tc.rejected)
					code := "NoSuchKey"
					if tc.rejected == http.StatusForbidden {
						code = "AccessDenied"
					}
					_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
					return true
				},
			}

			client := trace.client(t)
			options := ObjectWriteOptions{
				VersionID: "v1",
				KeepOwner: tc.keepOwner,
				ACL: &dom.ObjectACL{
					Owner: "alice",
					Grants: []dom.ObjectGrant{{
						User:       "reader",
						Permission: "READ",
					}},
				},
				BeforeRetry: func() error {
					if tc.stop {
						return dom.ErrPolicy
					}
					return nil
				},
			}

			var headers ObjectHeaders
			if tc.color != "" {
				headers.Metadata = map[string]string{"color": tc.color}
			}
			writer, err := client.NewObjectWriter(t.Context(), "target", "item", uint64(tc.size), headers, options)
			r.NoError(err)
			_, err = io.CopyN(writer, emptyBlocks{}, tc.size)
			r.NoError(err)
			_, err = writer.Commit(t.Context())
			if tc.stop {
				r.ErrorIs(err, dom.ErrPolicy)
			} else {
				r.NoError(err)
			}
			r.NoError(writer.Abort(t.Context()))
			trace.mu.Lock()
			defer trace.mu.Unlock()
			r.Equal(tc.want, strings.Join(attempts, " "))
		})
	}
}

func TestS3ObjectTags(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var requests atomic.Int32

	client := s3Provider.client(t, func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		query := req.URL.Query()
		if !query.Has("tagging") {
			t.Error("missing tagging request")
		}
		switch query.Get("versionId") {
		case "forbidden":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
		case "untagged":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchTagSet</Code></Error>`)
		case "source":
			_, _ = io.WriteString(w, `<Tagging><TagSet><Tag><Key>review</Key><Value>canary</Value></Tag></TagSet></Tagging>`)
		case "target":
			data, err := io.ReadAll(req.Body)
			if req.Method != http.MethodPut || err != nil || !strings.Contains(string(data), "<Key>review</Key><Value>canary</Value>") {
				t.Error("missing tag")
			}
		case "clear":
			if req.Method != http.MethodDelete {
				t.Error("expected tag removal")
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Error("missing version")
		}
	})

	_, err := client.ObjectTags(ctx, testObjectBucket, testObjectName, WithVersionID("forbidden"))
	r.Error(err)

	tags, err := client.ObjectTags(ctx, testObjectBucket, testObjectName, WithVersionID("source"))
	r.NoError(err)
	r.Equal(map[string]string{"review": "canary"}, tags)
	r.NoError(client.SetObjectTags(ctx, testObjectBucket, testObjectName, tags, WithVersionID("target")))

	tags, err = client.ObjectTags(ctx, testObjectBucket, testObjectName, WithVersionID("untagged"))
	r.NoError(err)
	r.Empty(tags)
	r.NoError(client.SetObjectTags(ctx, testObjectBucket, testObjectName, tags, WithVersionID("clear")))
	r.EqualValues(5, requests.Load())
}

func TestObjectACLRejectsIncompleteGrant(t *testing.T) {
	r := require.New(t)

	client := s3Provider.client(t, func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.WriteString(w, `<AccessControlPolicy>
			<Owner><ID>alice</ID></Owner><AccessControlList>
			<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>alice</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>
			<Grant><Permission>READ</Permission></Grant>
			</AccessControlList></AccessControlPolicy>`)
	})

	_, err := client.ObjectACL(t.Context(), testObjectBucket, testObjectName)
	r.ErrorIs(err, dom.ErrStorageUnavailable, "a partial grant list must not replace the destination ACL")
}
