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

package test

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const (
	mib      = 1 << 20
	copyUser = "test"
)

func TestCopy_SinglePartSourceClosesResponsesEarly(t *testing.T) {
	cut := &app.CutResponses{Match: app.IsObjectGet, Count: 2, After: mib}
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("main", cut.Middleware))
	e.CreateMainFollowerUserReplications(t)
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "copy-single", "obj"
	r.NoError(e.ProxyClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	r.Eventually(func() bool {
		ok, err := e.F1Client.BucketExists(ctx, bucket)
		return err == nil && ok
	}, e.WaitShort, e.RetryShort)

	data := randomData(t, 20*mib)
	uploaded, err := e.ProxyClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)),
		mclient.PutObjectOptions{DisableMultipart: true, ContentType: "binary/octet-stream"})
	r.NoError(err)

	waitObject(t, e, e.F1Client, bucket, object, data)
	waitObject(t, e, e.F2Client, bucket, object, data)
	r.EqualValues(2, cut.Done.Load(), "source responses closed early")
	for _, client := range []*mclient.Client{e.F1Client, e.F2Client} {
		stat, err := client.StatObject(ctx, bucket, object, mclient.StatObjectOptions{})
		r.NoError(err)
		r.Equal(uploaded.ETag, stat.ETag, "single PUT keeps the source ETag")
	}
}

func TestCopy_SinglePartSourceFallsBackToRanges(t *testing.T) {
	// every attempt to read the whole object fails
	cut := &app.CutResponses{Count: 3, After: mib, Match: func(req *http.Request) bool {
		return app.IsObjectGet(req) && req.Header.Get("Range") == ""
	}}
	uploadedParts := &app.CountResponses{Match: isUploadPart}
	e := app.SetupEmbedded(t, workerConf, proxyConf,
		app.WithStorageMiddleware("main", cut.Middleware),
		app.WithStorageMiddleware("f1", uploadedParts.Middleware))
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "copy-fallback", "obj"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := randomData(t, 20*mib)
	_, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)),
		mclient.PutObjectOptions{DisableMultipart: true})
	r.NoError(err)

	addBucketReplication(t, e, bucket)

	waitObject(t, e, e.F1Client, bucket, object, data)
	r.EqualValues(3, cut.Done.Load(), "source responses closed early")
	r.EqualValues(2, uploadedParts.OK.Load(), "object copied in 16 MiB ranges")
}

func TestCopy_SinglePartSourceRequestErrorsAreRetried(t *testing.T) {
	// every attempt of the first task run to read the whole object fails
	denied := &app.FailResponses{Count: 3, Status: http.StatusForbidden, Code: "AccessDenied", Match: func(req *http.Request) bool {
		return app.IsObjectGet(req) && req.Header.Get("Range") == ""
	}}
	uploadedParts := &app.CountResponses{Match: isUploadPart}
	e := app.SetupEmbedded(t, workerConf, proxyConf,
		app.WithStorageMiddleware("main", denied.Middleware),
		app.WithStorageMiddleware("f1", uploadedParts.Middleware))
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "copy-request-errors", "obj"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := randomData(t, 20*mib)
	uploaded, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)),
		mclient.PutObjectOptions{DisableMultipart: true})
	r.NoError(err)

	addBucketReplication(t, e, bucket)

	waitObject(t, e, e.F1Client, bucket, object, data)
	r.EqualValues(3, denied.Done.Load(), "source requests denied")
	r.Zero(uploadedParts.OK.Load(), "object copied in ranges")
	stat, err := e.F1Client.StatObject(ctx, bucket, object, mclient.StatObjectOptions{})
	r.NoError(err)
	r.Equal(uploaded.ETag, stat.ETag, "single PUT keeps the source ETag")
}

func isUploadPart(req *http.Request) bool {
	return req.Method == http.MethodPut && req.URL.Query().Has("partNumber") && req.URL.Query().Has("uploadId")
}

func TestCopy_MultipartSourceClosesResponsesEarly(t *testing.T) {
	cut := &app.CutResponses{Match: app.IsObjectGet, Count: 2, After: mib}
	source := func(next http.Handler) http.Handler {
		return multipartETag(3, cut.Middleware(next))
	}
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("main", source))
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "copy-multipart", "obj"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := randomData(t, 40*mib)
	_, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.NoError(err)

	addBucketReplication(t, e, bucket)

	waitObject(t, e, e.F1Client, bucket, object, data)
	r.EqualValues(2, cut.Done.Load(), "source responses closed early")
}

func TestCopy_RangeCopyStartsOverAfterFailure(t *testing.T) {
	// range 3 of 16 MiB ranges fails in every attempt of the first task run
	cut := &app.CutResponses{Count: 3, After: mib, Match: func(req *http.Request) bool {
		return app.IsObjectGet(req) && strings.HasPrefix(req.Header.Get("Range"), "bytes=33554432-")
	}}
	source := func(next http.Handler) http.Handler {
		return multipartETag(3, cut.Middleware(next))
	}
	uploadParts := &app.CountResponses{Match: isUploadPart}
	e := app.SetupEmbedded(t, workerConf, proxyConf,
		app.WithStorageMiddleware("main", source),
		app.WithStorageMiddleware("f1", uploadParts.Middleware))
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "copy-range-retry", "obj"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := randomData(t, 40*mib)
	_, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.NoError(err)

	addBucketReplication(t, e, bucket)

	waitObject(t, e, e.F1Client, bucket, object, data)
	r.EqualValues(3, cut.Done.Load(), "source responses closed early")
	r.EqualValues(5, uploadParts.OK.Load(), "ranges 1 and 2 of the failed attempt are uploaded again")
	uploads, err := listUploads(ctx, e.MpF1Client, bucket)
	r.NoError(err)
	r.Empty(uploads, "upload of the failed attempt")
}

func addBucketReplication(t *testing.T, e app.EmbeddedEnv, bucket string) *pb.ReplicationID {
	t.Helper()
	id := &pb.ReplicationID{
		User:        copyUser,
		FromStorage: "main",
		ToStorage:   "f1",
		FromBucket:  &bucket,
		ToBucket:    &bucket,
	}
	_, err := e.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id})
	require.NoError(t, err, "unable to add replication")
	return id
}

func waitObject(t *testing.T, e app.EmbeddedEnv, client *mclient.Client, bucket, object string, data []byte) {
	t.Helper()
	require.Eventually(t, func() bool {
		obj, err := client.GetObject(t.Context(), bucket, object, mclient.GetObjectOptions{})
		if err != nil {
			return false
		}
		defer obj.Close()
		got, err := io.ReadAll(obj)
		return err == nil && bytes.Equal(data, got)
	}, e.WaitLong, e.RetryLong, "object %s/%s was not copied", bucket, object)
}

func randomData(t *testing.T, size int) []byte {
	t.Helper()
	data := make([]byte, size)
	_, err := rand.Read(data)
	require.NoError(t, err)
	return data
}

// multipartETag makes objects look uploaded in the given number of parts.
// gofakes3 answers with the MD5 of the content for every object.
func multipartETag(parts int, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			next.ServeHTTP(w, req)
			return
		}
		ew := &etagWriter{ResponseWriter: w, suffix: "-" + strconv.Itoa(parts)}
		next.ServeHTTP(ew, req)
		// a HEAD response without a body is written after the handler returns
		ew.rewrite()
	})
}

type etagWriter struct {
	http.ResponseWriter
	suffix string
}

func (w *etagWriter) rewrite() {
	if etag := w.Header().Get("ETag"); etag != "" && !strings.Contains(etag, "-") {
		w.Header().Set("ETag", strings.TrimSuffix(etag, `"`)+w.suffix+`"`)
	}
}

func (w *etagWriter) WriteHeader(status int) {
	w.rewrite()
	w.ResponseWriter.WriteHeader(status)
}

func (w *etagWriter) Write(p []byte) (int, error) {
	w.rewrite()
	return w.ResponseWriter.Write(p)
}

func (w *etagWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func TestDeleteReplication_AbortsUploadsOfUnfinishedCopies(t *testing.T) {
	// range 3 never copies, so the copy stays unfinished
	cut := &app.CutResponses{Count: 1000, After: mib, Match: func(req *http.Request) bool {
		return app.IsObjectGet(req) && strings.HasPrefix(req.Header.Get("Range"), "bytes=33554432-")
	}}
	source := func(next http.Handler) http.Handler {
		return multipartETag(3, cut.Middleware(next))
	}
	e := app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware("main", source))
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "delete-uploads", "obj"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := randomData(t, 40*mib)
	_, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.NoError(err)

	id := addBucketReplication(t, e, bucket)
	r.Eventually(func() bool {
		return cut.Done.Load() > 0
	}, e.WaitLong, e.RetryLong, "copy did not fail")
	// as left by a copy that was interrupted before it could abort its upload
	_, err = e.MpF1Client.NewMultipartUpload(ctx, bucket, "leftover", mclient.PutObjectOptions{})
	r.NoError(err)

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	uploads, err := listUploads(ctx, e.MpF1Client, bucket)
	r.NoError(err)
	r.Empty(uploads, "uploads of the deleted replication")
}

func TestDeleteReplication_KeepsUploadsWithoutUnfinishedCopies(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	ctx := t.Context()
	r := require.New(t)

	bucket, object := "delete-keep-uploads", "obj"
	r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	data := randomData(t, mib)
	_, err := e.MainClient.PutObject(ctx, bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.NoError(err)

	id := addBucketReplication(t, e, bucket)
	waitObject(t, e, e.F1Client, bucket, object, data)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone && repl.InitObjDone == repl.InitObjListed
	}, e.WaitShort, e.RetryShort)
	_, err = e.MpF1Client.NewMultipartUpload(ctx, bucket, "client-upload", mclient.PutObjectOptions{})
	r.NoError(err)

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)
	uploads, err := listUploads(ctx, e.MpF1Client, bucket)
	r.NoError(err)
	r.Len(uploads, 1, "upload of a client")
}

func listUploads(ctx context.Context, client *mclient.Core, bucket string) ([]mclient.ObjectMultipartInfo, error) {
	res, err := client.ListMultipartUploads(ctx, bucket, "", "", "", "", 1000)
	return res.Uploads, err
}
