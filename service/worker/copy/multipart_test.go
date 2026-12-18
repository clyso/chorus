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
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

func TestSourceCheckETag(t *testing.T) {
	const partETag = "0cc175b9c0f1b6a831c399e269772661"
	multipart := source{etag: testMD5 + "-3"}
	single := source{etag: testMD5}
	cases := []struct {
		name     string
		source   source
		etag     string
		partRead bool
		changed  bool
	}{
		{name: "same ETag", source: single, etag: testMD5},
		{name: "same quoted ETag", source: multipart, etag: `"` + testMD5 + `-3"`},
		{name: "other ETag", source: single, etag: partETag, changed: true},
		{name: "other multipart ETag", source: multipart, etag: partETag + "-3", changed: true},
		{name: "part ETag of a part read", source: multipart, etag: `"` + partETag + `"`, partRead: true},
		{name: "other multipart ETag of a part read", source: multipart, etag: partETag + "-2", partRead: true, changed: true},
		{name: "part ETag of a range read", source: multipart, etag: partETag, changed: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.source.checkETag(c.etag, c.partRead)
			if c.changed {
				require.ErrorIs(t, err, errSourceChanged)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestMultipartCopyCheck(t *testing.T) {
	partSum := func(data string) string {
		sum := md5.Sum([]byte(data))
		return hex.EncodeToString(sum[:])
	}
	objectETag := func(parts ...string) string {
		hash := md5.New()
		for _, p := range parts {
			sum := md5.Sum([]byte(p))
			hash.Write(sum[:])
		}
		return hex.EncodeToString(hash.Sum(nil)) + "-" + strconv.Itoa(len(parts))
	}
	reusedA := copiedPart{etag: partSum("a"), size: 1}
	copiedB := copiedPart{etag: `"` + partSum("b") + `"`, md5: partSum("b"), size: 1}
	reusedB := copiedPart{etag: partSum("b"), size: 1}
	reusedC := copiedPart{etag: partSum("c"), size: 1}
	opaqueB := copiedPart{etag: "opaque-etag", md5: partSum("b"), size: 1}
	otherB := copiedPart{etag: partSum("x"), md5: partSum("b"), size: 1}

	cases := []struct {
		name       string
		srcETag    string
		parts      []copiedPart
		reused     bool
		unverified bool
		changed    bool
	}{
		{name: "new upload", srcETag: objectETag("a", "c"), parts: []copiedPart{reusedA, copiedB}},
		{name: "reused parts of the source", srcETag: objectETag("a", "b"), parts: []copiedPart{reusedA, copiedB}, reused: true},
		{name: "only reused parts of the source", srcETag: objectETag("a", "b"), parts: []copiedPart{reusedA, reusedB}, reused: true},
		{name: "reused part of another source", srcETag: objectETag("a", "b"), parts: []copiedPart{reusedC, copiedB}, reused: true, unverified: true},
		{name: "destination part ETags are not MD5s", srcETag: objectETag("a", "b"), parts: []copiedPart{reusedA, opaqueB}, reused: true, unverified: true},
		{name: "destination part ETag differs from the content MD5", srcETag: objectETag("a", "b"), parts: []copiedPart{reusedA, otherB}, reused: true, unverified: true},
		{name: "source ETag is not an MD5", srcETag: "opaque-2", parts: []copiedPart{reusedA, copiedB}, reused: true, unverified: true},
		{name: "parts of another size", srcETag: objectETag("a", "b"), parts: []copiedPart{reusedA, {etag: partSum("b"), size: 2}}, changed: true},
		{name: "reused parts of another size", srcETag: objectETag("a", "b"), parts: []copiedPart{{etag: partSum("a"), size: 2}, copiedB},
			reused: true, unverified: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := require.New(t)
			mc := multipartCopy{
				src:    source{etag: c.srcETag, size: 2},
				layout: layout{mode: sourceParts, parts: 2, size: 2},
			}
			err := mc.check(c.parts, c.reused)
			switch {
			case c.unverified:
				r.ErrorIs(err, errUploadUnverified)
			case c.changed:
				r.ErrorIs(err, errSourceChanged)
			default:
				r.NoError(err)
			}
		})
	}
}

func TestIsMD5MultipartETag(t *testing.T) {
	r := require.New(t)
	r.True(isMD5MultipartETag(testMD5 + "-2"))
	r.False(isMD5MultipartETag(testMD5), "single-part ETag")
	r.False(isMD5MultipartETag("abc-2"), "short hash")
	r.False(isMD5MultipartETag(testMD5+"-x"), "invalid parts count")
}

func TestPartNumberRejected(t *testing.T) {
	cases := []struct {
		status int
		want   bool
	}{
		{status: http.StatusBadRequest, want: true},
		{status: http.StatusRequestedRangeNotSatisfiable, want: true},
		{status: http.StatusNotImplemented, want: true},
		{status: http.StatusForbidden},
		{status: http.StatusNotFound},
		{status: http.StatusRequestTimeout},
		{status: http.StatusPreconditionFailed},
		{status: http.StatusTooManyRequests},
		{status: http.StatusInternalServerError},
		{status: http.StatusServiceUnavailable},
	}
	for _, c := range cases {
		t.Run(http.StatusText(c.status), func(t *testing.T) {
			require.Equal(t, c.want, partNumberRejected(c.status))
		})
	}
}

func TestMultipartCopyRejectUpload(t *testing.T) {
	cases := []struct {
		name     string
		srcETag  string
		mode     copyMode
		rejected bool
	}{
		{name: "source parts", srcETag: testMD5 + "-2", mode: sourceParts},
		{name: "source parts without an MD5 ETag", srcETag: "opaque-2", mode: sourceParts, rejected: true},
		{name: "ranges", srcETag: testMD5 + "-2", mode: ranges, rejected: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := require.New(t)
			mc := multipartCopy{
				src:    source{etag: c.srcETag},
				layout: layout{mode: c.mode},
			}
			r.Equal(c.rejected, mc.rejectUpload() != "", "rejection reason %q", mc.rejectUpload())
		})
	}
}

func TestMultipartCopyFindUpload(t *testing.T) {
	const bucket, object = "bucket", "obj"
	cases := []struct {
		name          string
		mode          copyMode
		uploads       int
		listErr       *s3Error
		clientsUpload bool
		resumed       bool
		kept          bool
		resumeNever   bool
		failed        bool
	}{
		{name: "source parts", mode: sourceParts, uploads: 1, resumed: true, kept: true},
		{name: "ranges", mode: ranges, uploads: 1},
		{name: "source parts while clients upload to the destination", mode: sourceParts, uploads: 1, clientsUpload: true, kept: true, resumeNever: true},
		{name: "ranges while clients upload to the destination", mode: ranges, uploads: 1, clientsUpload: true, kept: true, resumeNever: true},
		{name: "no upload", mode: sourceParts},
		{name: "several uploads", mode: sourceParts, uploads: 2, kept: true, resumeNever: true},
		{name: "listing not implemented", mode: sourceParts, uploads: 1, listErr: &s3Error{status: http.StatusNotImplemented, code: "NotImplemented"},
			kept: true, resumeNever: true},
		{name: "listing denied", mode: sourceParts, uploads: 1, listErr: &s3Error{status: http.StatusForbidden, code: "AccessDenied"},
			kept: true, resumeNever: true},
		{name: "listing fails", mode: sourceParts, uploads: 1, listErr: &s3Error{status: http.StatusConflict, code: "OperationAborted"},
			kept: true, failed: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			listErr := c.listErr
			client, backend := newFakeS3Client(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if listErr != nil && req.Method == http.MethodGet && req.URL.Query().Has("uploads") {
						listErr.write(w)
						return
					}
					next.ServeHTTP(w, req)
				})
			})
			r.NoError(backend.CreateBucket(bucket))

			existing := make([]string, 0, c.uploads)
			for range c.uploads {
				id, err := client.S3().NewMultipartUpload(ctx, bucket, object, minio.PutObjectOptions{})
				r.NoError(err)
				existing = append(existing, id)
			}
			lookups := 0
			mc := multipartCopy{
				src:    source{etag: testMD5 + "-2"},
				dst:    client,
				bucket: bucket,
				name:   object,
				layout: layout{mode: c.mode, parts: 2},
				clientsUpload: func(context.Context) (bool, error) {
					lookups++
					return c.clientsUpload, nil
				},
			}

			found, err := mc.findUpload(ctx)
			if c.failed {
				r.Error(err)
			} else {
				r.NoError(err)
			}
			if c.resumed {
				r.Equal(existing[0], found.id, "upload resumed")
			} else {
				r.Empty(found.id, "upload not resumed")
			}
			if c.uploads == 1 && c.listErr == nil {
				r.Equal(1, lookups, "replication status lookups")
			} else {
				r.Zero(lookups, "replication status looked up without a single upload")
			}
			if c.resumeNever {
				r.Equal(ResumeNever, mc.resume, "copy does not resume or keep its own upload")
			} else {
				r.Equal(ResumeVerified, mc.resume, "copy keeps its own upload")
			}
			listErr = nil
			uploads, err := listUploads(ctx, client, bucket, object)
			r.NoError(err)
			if c.kept {
				r.Len(uploads, c.uploads, "uploads kept")
			} else {
				r.Empty(uploads, "upload aborted")
			}
		})
	}
}

func TestListingUnavailable(t *testing.T) {
	for code, want := range map[string]bool{
		"NotImplemented":     true,
		"AccessDenied":       true,
		"MethodNotAllowed":   true,
		"SlowDown":           false,
		"InternalError":      false,
		"ServiceUnavailable": false,
	} {
		t.Run(code, func(t *testing.T) {
			require.Equal(t, want, listingUnavailable(minio.ErrorResponse{Code: code}))
		})
	}
	require.False(t, listingUnavailable(io.ErrUnexpectedEOF), "network error")
}

func TestPutSingleSourceErrors(t *testing.T) {
	const bucket, object = "bucket", "obj"
	data := []byte(strings.Repeat("a", 1<<16))
	cases := []struct {
		name string
		// source answers object reads with it
		middleware func(http.ResponseWriter, *http.Request, http.Handler)
		cut        bool
	}{
		{name: "response ends early", cut: true, middleware: func(w http.ResponseWriter, req *http.Request, next http.Handler) {
			next.ServeHTTP(&cutWriter{ResponseWriter: w, left: 100}, req)
		}},
		{name: "request denied", middleware: func(w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			(&s3Error{status: http.StatusForbidden, code: "AccessDenied"}).write(w)
		}},
		{name: "request fails with a server error", middleware: func(w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			(&s3Error{status: http.StatusNotImplemented, code: "NotImplemented"}).write(w)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			var failReads atomic.Bool
			srcClient, srcBackend := newFakeS3Client(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if !failReads.Load() || req.Method != http.MethodGet {
						next.ServeHTTP(w, req)
						return
					}
					c.middleware(w, req, next)
				})
			})
			r.NoError(srcBackend.CreateBucket(bucket))
			uploaded, err := srcClient.S3().PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
			r.NoError(err)
			dstClient, dstBackend := newFakeS3Client(t, nil)
			r.NoError(dstBackend.CreateBucket(bucket))
			failReads.Store(true)

			src := source{client: srcClient, bucket: bucket, name: object, etag: uploaded.ETag, size: int64(len(data))}
			_, err = putSingle(ctx, src, dstClient, bucket, object, minio.PutObjectOptions{DisableMultipart: true})
			r.Error(err)
			r.Equal(c.cut, errors.Is(err, errSourceCut), "copy by ranges for %v", err)
		})
	}
}

type s3Error struct {
	code   string
	status int
}

func (e *s3Error) write(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(e.status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>test</Message></Error>", e.code)
}

type cutWriter struct {
	http.ResponseWriter
	left int
}

func (w *cutWriter) Write(p []byte) (int, error) {
	if len(p) <= w.left {
		w.left -= len(p)
		return w.ResponseWriter.Write(p)
	}
	n, _ := w.ResponseWriter.Write(p[:w.left])
	rc := http.NewResponseController(w.ResponseWriter)
	_ = rc.Flush()
	if conn, _, err := rc.Hijack(); err == nil {
		_ = conn.Close()
	}
	return n, io.ErrClosedPipe
}

func newFakeS3Client(t *testing.T, middleware func(http.Handler) http.Handler) (s3client.Client, *s3mem.Backend) {
	t.Helper()
	backend := s3mem.New()
	handler := gofakes3.New(backend).Server()
	if middleware != nil {
		handler = middleware(handler)
	}
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)
	client, err := s3client.NewClient(t.Context(), metrics.NewS3Service(false), s3.StorageAddress{Address: ts.URL, HttpTimeout: time.Minute},
		s3.CredentialsV4{AccessKeyID: "key", SecretAccessKey: "secret"}, "storage", "user")
	require.NoError(t, err)
	return client, backend
}

func listUploads(ctx context.Context, client s3client.Client, bucket, object string) ([]minio.ObjectMultipartInfo, error) {
	res, err := client.S3().ListMultipartUploads(ctx, bucket, object, "", "", "", listPageSize)
	if s3client.NoUploadsListed(err) {
		return nil, nil
	}
	return res.Uploads, err
}
