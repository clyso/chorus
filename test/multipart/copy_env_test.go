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

package multipart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
)

const copyTimeout = 3 * time.Minute

// storageHooks is a middleware in front of a storage: it records every request
// and applies the first active rule that matches it.
type storageHooks struct {
	rules    []*hookRule
	requests []hookedRequest
	mu       sync.Mutex
}

type hookRule struct {
	match func(*http.Request) bool
	// before runs before the request is forwarded, e.g. to change the source or to block.
	before func(*http.Request)
	hits   atomic.Int32
	// times limits how many matching requests the rule applies to; 0 is unlimited.
	times int32
	// cutAfter closes the response after so many body bytes; negative forwards it whole.
	cutAfter int
}

type hookedRequest struct {
	query  url.Values
	method string
	bucket string
	key    string
	status int
}

func (h *storageHooks) add(rule *hookRule) *hookRule {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rules = append(h.rules, rule)
	return rule
}

func (h *storageHooks) remove(rule *hookRule) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, x := range h.rules {
		if x == rule {
			h.rules = append(h.rules[:i], h.rules[i+1:]...)
			return
		}
	}
}

func (h *storageHooks) count(match func(hookedRequest) bool) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, req := range h.requests {
		if match(req) {
			n++
		}
	}
	return n
}

func (h *storageHooks) pick(req *http.Request) *hookRule {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rule := range h.rules {
		if !rule.match(req) || rule.times > 0 && rule.hits.Load() >= rule.times {
			continue
		}
		rule.hits.Add(1)
		return rule
	}
	return nil
}

func (h *storageHooks) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		bucket, key := splitPath(req)
		sw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			h.mu.Lock()
			h.requests = append(h.requests, hookedRequest{method: req.Method, bucket: bucket, key: key, query: req.URL.Query(), status: sw.status})
			h.mu.Unlock()
		}()
		rule := h.pick(req)
		if rule == nil {
			next.ServeHTTP(sw, req)
			return
		}
		if rule.before != nil {
			rule.before(req)
		}
		if rule.cutAfter < 0 {
			next.ServeHTTP(sw, req)
			return
		}
		cut := &app.CutResponses{Count: math.MaxInt32, After: rule.cutAfter, Match: func(*http.Request) bool { return true }}
		cut.Middleware(next).ServeHTTP(sw, req)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func splitPath(req *http.Request) (string, string) {
	bucket, key, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
	return bucket, key
}

func objectRequest(bucket, key string) func(*http.Request) bool {
	return func(req *http.Request) bool {
		b, k := splitPath(req)
		return b == bucket && k == key
	}
}

func partGet(bucket, key, part string) func(*http.Request) bool {
	return func(req *http.Request) bool {
		return objectRequest(bucket, key)(req) && app.IsObjectGet(req) && req.URL.Query().Get("partNumber") == part
	}
}

func versionPartGet(bucket, key, version, part string) func(*http.Request) bool {
	return func(req *http.Request) bool {
		return partGet(bucket, key, part)(req) && req.URL.Query().Get("versionId") == version
	}
}

// fullGet matches a GET of the whole object: neither a part nor a range.
func fullGet(bucket, key string) func(*http.Request) bool {
	return func(req *http.Request) bool {
		return objectRequest(bucket, key)(req) && app.IsObjectGet(req) && !req.URL.Query().Has("partNumber") && req.Header.Get("Range") == ""
	}
}

func rangeGet(bucket, key string, start int64) func(*http.Request) bool {
	prefix := "bytes=" + strconv.FormatInt(start, 10) + "-"
	return func(req *http.Request) bool {
		return objectRequest(bucket, key)(req) && app.IsObjectGet(req) && strings.HasPrefix(req.Header.Get("Range"), prefix)
	}
}

// copyEnv runs Worker and Proxy in front of a source and a destination storage
// with hooks between the Worker and the storages.
type copyEnv struct {
	t          *testing.T
	srcHooks   *storageHooks
	dstHooks   *storageHooks
	from       *minio.Client
	fromCore   *minio.Core
	to         *minio.Client
	toCore     *minio.Core
	proxyCore  *minio.Core
	chorus     app.Chorus
	src        s3.Storage
	redisAddr  string
	workerConf *worker.Config
	proxyConf  *proxy.Config
}

func newCopyEnv(t *testing.T, environment *env.TestEnvironment, src, dst s3.Storage) *copyEnv {
	r := require.New(t)
	e := &copyEnv{t: t, src: src, srcHooks: &storageHooks{}, dstHooks: &storageHooks{}}
	e.from, e.fromCore = app.CreateClient(t, src.StorageAddress, src.Credentials[replicationUser])
	e.to, e.toCore = app.CreateClient(t, dst.StorageAddress, dst.Credentials[replicationUser])

	redis, err := environment.GetRedisAccessConfig(redisInstance)
	r.NoError(err)
	e.redisAddr = redis.Host.LocalAddress(redis.Port)

	workerConf, err := worker.GetConfig()
	r.NoError(err)
	workerConf.Api.HttpPort = 0
	workerConf.Redis.Password = redis.Password
	workerConf.Features.ACL = false
	workerConf.Features.Tagging = true
	workerConf.Features.Versioning = true
	workerConf.Log.Level = "warn"
	workerConf.Storage = app.WorkerS3Config(sourceStorage, map[string]s3.Storage{
		sourceStorage:      withMiddleware(t, src, e.srcHooks.middleware),
		destinationStorage: withMiddleware(t, dst, e.dstHooks.middleware),
	})
	e.workerConf = workerConf

	proxyConf, err := proxy.GetConfig()
	r.NoError(err)
	proxyConf.Redis.Password = redis.Password
	proxyConf.Features.ACL = false
	proxyConf.Features.Tagging = true
	proxyConf.Features.Versioning = true
	proxyConf.Log.Level = "warn"
	proxyConf.Storage = app.ProxyS3Config(sourceStorage, map[string]s3.Storage{sourceStorage: src, destinationStorage: dst})
	proxyConf.Auth.UseStorage = sourceStorage
	e.proxyConf = proxyConf

	e.start()
	return e
}

func (e *copyEnv) start() {
	r := require.New(e.t)
	e.chorus = app.SetupChorusWithRedis(e.t, e.redisAddr, e.workerConf, e.proxyConf)
	r.EventuallyWithT(func(c *assert.CollectT) {
		_, err := e.chorus.ChorusClient.GetAppVersion(e.t.Context(), &emptypb.Empty{})
		require.NoError(c, err)
	}, migrationTimeout, migrationPollInterval, "Worker API must become ready")
	_, e.proxyCore = app.CreateClient(e.t, s3.StorageAddress{Address: e.chorus.ProxyAddr}, e.src.Credentials[replicationUser])
}

// restart stops Worker and Proxy and starts them again with the same Redis and storages.
func (e *copyEnv) restart() {
	e.chorus.StopServices()
	e.start()
}

func replicationID(bucket string) *pb.ReplicationID {
	return &pb.ReplicationID{User: replicationUser, FromStorage: sourceStorage, FromBucket: &bucket, ToStorage: destinationStorage, ToBucket: &bucket}
}

func (e *copyEnv) addReplication(t *testing.T, bucket string) *pb.ReplicationID {
	id := replicationID(bucket)
	_, err := e.chorus.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id})
	require.NoError(t, err)
	return id
}

// waitIdle waits until the initial migration is done and every queued event is processed.
func (e *copyEnv) waitIdle(t *testing.T, id *pb.ReplicationID, minEvents int64) *pb.Replication {
	var last *pb.Replication
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		repl, err := e.chorus.PolicyClient.GetReplication(t.Context(), id)
		require.NoError(c, err)
		last = repl
		require.True(c, repl.IsInitDone, "init done")
		require.GreaterOrEqual(c, repl.InitObjDone, repl.InitObjListed, "init objects")
		require.GreaterOrEqual(c, repl.Events, minEvents, "events")
		require.Equal(c, repl.Events, repl.EventsDone, "events done")
	}, copyTimeout, migrationPollInterval, "replication of %s did not become idle", id.GetFromBucket())
	return last
}

func (e *copyEnv) makeBucket(t *testing.T, bucket string, versioned bool) {
	r := require.New(t)
	r.NoError(e.from.MakeBucket(t.Context(), bucket, minio.MakeBucketOptions{Region: e.src.DefaultRegion}))
	if versioned {
		r.NoError(e.from.EnableVersioning(t.Context(), bucket))
	}
}

func (e *copyEnv) pause(t *testing.T, bucket string) {
	_, err := e.chorus.PolicyClient.PauseReplication(context.WithoutCancel(t.Context()), replicationID(bucket))
	assert.NoError(t, err, "pause %s", bucket)
}

func (e *copyEnv) resume(t *testing.T, bucket string) {
	_, err := e.chorus.PolicyClient.ResumeReplication(t.Context(), replicationID(bucket))
	require.NoError(t, err)
}

// failFirstAttempt starts the replication, fails the copy of key "k" on the
// matching request three times and pauses the replication. A failed copy of
// source parts keeps its upload, a failed copy in ranges aborts it.
func (e *copyEnv) failFirstAttempt(t *testing.T, bucket string, match func(*http.Request) bool, uploadsLeft int) {
	t.Helper()
	var cut *hookRule
	cut = e.srcHooks.add(&hookRule{match: match, times: 3, cutAfter: mib, before: func(*http.Request) {
		if cut.hits.Load() == 3 {
			e.pause(t, bucket)
		}
	}})
	e.addReplication(t, bucket)
	waitHits(t, cut, 3)
	require.Len(t, e.uploads(t, bucket, "k"), uploadsLeft, "uploads left by the failed attempt")
}

// waitHits waits until the rule matched n requests, then a little longer for the attempt to end.
func waitHits(t *testing.T, rule *hookRule, n int32) {
	t.Helper()
	require.Eventually(t, func() bool { return rule.hits.Load() >= n }, copyTimeout, 100*time.Millisecond, "rule hits")
	time.Sleep(2 * time.Second)
}

func (e *copyEnv) uploads(t *testing.T, bucket, key string) []minio.ObjectMultipartInfo {
	t.Helper()
	res, err := e.toCore.ListMultipartUploads(t.Context(), bucket, key, "", "", "", 1000)
	require.NoError(t, err)
	var found []minio.ObjectMultipartInfo
	for _, u := range res.Uploads {
		if u.Key == key {
			found = append(found, u)
		}
	}
	return found
}

func (e *copyEnv) uploadedParts(bucket, key string) int {
	return e.dstHooks.count(func(req hookedRequest) bool {
		return req.bucket == bucket && req.key == key && req.method == http.MethodPut &&
			req.query.Has("uploadId") && req.query.Has("partNumber") && req.status == http.StatusOK
	})
}

// foreignUpload starts an upload of key "k" on the destination, as a client would, with parts of the given sizes.
func (e *copyEnv) foreignUpload(t *testing.T, bucket string, sizes []int) {
	r := require.New(t)
	ctx := t.Context()
	err := e.to.MakeBucket(ctx, bucket, minio.MakeBucketOptions{})
	if err != nil {
		r.Equal("BucketAlreadyOwnedByYou", minio.ToErrorResponse(err).Code, err)
	}
	id, err := e.toCore.NewMultipartUpload(ctx, bucket, "k", minio.PutObjectOptions{ContentType: "application/x-foreign"})
	r.NoError(err)
	for i, size := range sizes {
		_, err := e.toCore.PutObjectPart(ctx, bucket, "k", id, i+1, bytes.NewReader(bytes.Repeat([]byte{'x'}, size)), int64(size), minio.PutObjectPartOptions{})
		r.NoError(err)
	}
}

type testObject struct {
	data    []byte
	opts    minio.PutObjectOptions
	key     string
	version string
	parts   []int
}

func objectOpts(tag string) minio.PutObjectOptions {
	return minio.PutObjectOptions{
		ContentType:        "application/x-" + tag,
		CacheControl:       "max-age=" + tag,
		ContentDisposition: "attachment; filename=\"" + tag + "\"",
		ContentLanguage:    "de-" + tag,
		ContentEncoding:    "identity",
		UserMetadata:       map[string]string{"Origin": tag},
		UserTags:           map[string]string{"kind": tag},
	}
}

// putObject writes the object with one PUT if it has no parts, otherwise with parts of the given sizes.
func putObject(t *testing.T, core *minio.Core, bucket string, o testObject) testObject {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	if len(o.parts) == 0 {
		if o.data == nil {
			o.data = []byte{}
		}
		opts := o.opts
		opts.DisableMultipart = true
		// the Proxy rejects streaming signatures, which minio-go uses over http
		opts.DisableContentSha256 = true
		info, err := core.Client.PutObject(ctx, bucket, o.key, bytes.NewReader(o.data), int64(len(o.data)), opts)
		r.NoError(err)
		o.version = info.VersionID
		return o
	}
	if o.data == nil {
		size := 0
		for _, p := range o.parts {
			size += p
		}
		o.data = randomData(t, size)
	}
	uploadID, err := core.NewMultipartUpload(ctx, bucket, o.key, o.opts)
	r.NoError(err)
	complete := make([]minio.CompletePart, 0, len(o.parts))
	offset := 0
	for i, size := range o.parts {
		p, err := core.PutObjectPart(ctx, bucket, o.key, uploadID, i+1, bytes.NewReader(o.data[offset:offset+size]), int64(size), minio.PutObjectPartOptions{DisableContentSha256: true})
		r.NoError(err)
		complete = append(complete, minio.CompletePart{PartNumber: i + 1, ETag: p.ETag})
		offset += size
	}
	info, err := core.CompleteMultipartUpload(ctx, bucket, o.key, uploadID, complete, minio.PutObjectOptions{})
	r.NoError(err)
	o.version = info.VersionID
	return o
}

func checksum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func readObject(t *testing.T, c *minio.Client, bucket, key, version string) []byte {
	t.Helper()
	r := require.New(t)
	o, err := c.GetObject(t.Context(), bucket, key, minio.GetObjectOptions{VersionID: version})
	r.NoError(err)
	defer o.Close()
	b, err := io.ReadAll(o)
	r.NoError(err, "read %s/%s@%s", bucket, key, version)
	return b
}

// requireCopied checks content, size, ETag, headers, user metadata and tags of the
// destination object. Objects copied in ranges get another ETag.
func (e *copyEnv) requireCopied(t *testing.T, bucket string, o testObject, version string, sameETag bool) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	fromStat, err := e.from.StatObject(ctx, bucket, o.key, minio.StatObjectOptions{VersionID: version})
	r.NoError(err, "source %s@%s", o.key, version)
	toStat, err := e.to.StatObject(ctx, bucket, o.key, minio.StatObjectOptions{VersionID: version})
	r.NoError(err, "destination %s@%s", o.key, version)
	r.Equal(checksum(o.data), checksum(readObject(t, e.to, bucket, o.key, version)), "content of %s", o.key)
	r.Equal(fromStat.Size, toStat.Size, "size of %s", o.key)
	if sameETag {
		r.Equal(fromStat.ETag, toStat.ETag, "ETag of %s", o.key)
	} else {
		r.NotEqual(fromStat.ETag, toStat.ETag, "ETag of %s copied in ranges", o.key)
	}
	for _, h := range []string{"Content-Type", "Cache-Control", "Content-Disposition", "Content-Language", "Content-Encoding"} {
		r.Equal(fromStat.Metadata.Get(h), toStat.Metadata.Get(h), "%s of %s", h, o.key)
	}
	fromMeta := map[string]string{}
	for k, v := range fromStat.UserMetadata {
		fromMeta[strings.ToLower(k)] = v
	}
	toMeta := map[string]string{}
	for k, v := range toStat.UserMetadata {
		if !strings.EqualFold(k, "Chorus-Source-Version-Id") {
			toMeta[strings.ToLower(k)] = v
		}
	}
	r.Equal(fromMeta, toMeta, "user metadata of %s", o.key)
	fromTags, err := e.from.GetObjectTagging(ctx, bucket, o.key, minio.GetObjectTaggingOptions{VersionID: version})
	r.NoError(err)
	toTags, err := e.to.GetObjectTagging(ctx, bucket, o.key, minio.GetObjectTaggingOptions{VersionID: version})
	r.NoError(err)
	r.Equal(fromTags.ToMap(), toTags.ToMap(), "tags of %s", o.key)
}

func versionIDs(t *testing.T, c *minio.Client, bucket, key string) []string {
	t.Helper()
	var ids []string
	for o := range c.ListObjects(t.Context(), bucket, minio.ListObjectsOptions{Prefix: key, WithVersions: true}) {
		require.NoError(t, o.Err)
		if o.Key != key {
			continue
		}
		id := o.VersionID
		if o.IsDeleteMarker {
			id = "marker"
		}
		ids = append(ids, id)
	}
	return ids
}
