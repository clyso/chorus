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
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/env"
)

// cephCopySuite copies between two Ceph RGWs. Every test uses its own buckets.
type cephCopySuite struct {
	suite.Suite
	e *copyEnv
}

func TestCephCopy(t *testing.T) {
	suite.Run(t, new(cephCopySuite))
}

func (s *cephCopySuite) SetupSuite() {
	t := s.T()
	environment := startEnvironment(t, map[string]env.ComponentCreationConfig{
		sourceStorage:      env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
		destinationStorage: env.AsCeph(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	src, dst := cephStorages(t, environment)
	s.e = newCopyEnv(t, environment, src, dst)
}

func layoutObjects(t *testing.T) []testObject {
	many := make([]int, 11)
	for i := range many {
		many[i] = 5 * mib
	}
	objects := []testObject{
		{key: "uneven", parts: sourcePartSizes},
		{key: "many-parts", parts: append(many, 1)},
		{key: "one-part", parts: []int{3 * mib}},
		{key: "last-byte", parts: []int{5 * mib, 1}},
		{key: "dir/key with spaces+plus&amp", parts: []int{6 * mib, 2}},
		{key: "empty", data: []byte{}},
		{key: "one-byte", data: randomData(t, 1)},
		{key: "single", data: randomData(t, 16*mib+1)},
	}
	for i := range objects {
		objects[i].opts = objectOpts(strconv.Itoa(i))
	}
	return objects
}

func (s *cephCopySuite) TestMigrationKeepsLayouts() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "migration"
	e.makeBucket(t, b, false)
	objects := layoutObjects(t)
	for i := range objects {
		objects[i] = putObject(t, e.fromCore, b, objects[i])
	}
	e.waitIdle(t, e.addReplication(t, b), 0)
	for _, o := range objects {
		e.requireCopied(t, b, o, "", true)
		r.Equal(len(o.parts), e.uploadedParts(b, o.key), "each part of %s is uploaded once", o.key)
		r.Empty(e.uploads(t, b, o.key), "uploads of %s", o.key)
	}
}

func (s *cephCopySuite) TestEventsKeepLayouts() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "events"
	e.makeBucket(t, b, false)
	id := e.addReplication(t, b)
	e.waitIdle(t, id, 0)
	objects := layoutObjects(t)
	for i := range objects {
		objects[i] = putObject(t, e.proxyCore, b, objects[i])
	}
	e.waitIdle(t, id, int64(len(objects)))
	for _, o := range objects {
		e.requireCopied(t, b, o, "", true)
		r.Empty(e.uploads(t, b, o.key), "uploads of %s", o.key)
	}
}

func (s *cephCopySuite) TestMigrationResumes() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "resume"
	e.makeBucket(t, b, false)
	o := putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("r")})
	cut := e.srcHooks.add(&hookRule{match: partGet(b, "k", "3"), times: 3, cutAfter: mib})
	e.waitIdle(t, e.addReplication(t, b), 0)
	r.EqualValues(3, cut.hits.Load())
	e.requireCopied(t, b, o, "", true)
	r.Equal(len(sourcePartSizes), e.uploadedParts(b, "k"), "each part is uploaded once")
	r.Empty(e.uploads(t, b, "k"))
}

func (s *cephCopySuite) TestSinglePutFallsBackToRangesOnCutBody() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "fallback"
	e.makeBucket(t, b, false)
	objects := []testObject{
		{key: "big", data: randomData(t, 20*mib+5)},
		{key: "one-byte", data: randomData(t, 1)},
	}
	for i := range objects {
		objects[i].opts = objectOpts("f")
		objects[i] = putObject(t, e.fromCore, b, objects[i])
		e.srcHooks.add(&hookRule{match: fullGet(b, objects[i].key), times: 3, cutAfter: len(objects[i].data) / 2})
	}
	e.waitIdle(t, e.addReplication(t, b), 0)
	for _, o := range objects {
		e.requireCopied(t, b, o, "", false)
		r.Empty(e.uploads(t, b, o.key), "uploads of %s", o.key)
	}
}

func (s *cephCopySuite) TestRangeCopyStartsOver() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "ranges"
	e.makeBucket(t, b, false)
	o := putObject(t, e.fromCore, b, testObject{key: "k", data: randomData(t, 20*mib), opts: objectOpts("rr")})
	e.srcHooks.add(&hookRule{match: fullGet(b, "k"), cutAfter: mib})
	e.failFirstAttempt(t, b, rangeGet(b, "k", 16*mib), 0)
	e.resume(t, b)
	e.waitIdle(t, replicationID(b), 0)
	e.requireCopied(t, b, o, "", false)
	r.Equal(3, e.uploadedParts(b, "k"), "the first range is uploaded again")
	r.Empty(e.uploads(t, b, "k"))
}

func (s *cephCopySuite) TestSourceOverwrittenBetweenAttempts() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "overwrite"
	e.makeBucket(t, b, false)
	putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("o1")})
	e.failFirstAttempt(t, b, partGet(b, "k", "3"), 1)
	o := putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("o2")})
	e.resume(t, b)
	e.waitIdle(t, replicationID(b), 0)
	e.requireCopied(t, b, o, "", true)
	r.Empty(e.uploads(t, b, "k"))
}

func (s *cephCopySuite) TestSourceOverwrittenMidCopy() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "overwrite-mid"
	e.makeBucket(t, b, false)
	putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("o1")})
	var o testObject
	e.srcHooks.add(&hookRule{match: partGet(b, "k", "3"), times: 1, cutAfter: -1, before: func(*http.Request) {
		o = putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("o2")})
	}})
	e.waitIdle(t, e.addReplication(t, b), 0)
	e.requireCopied(t, b, o, "", true)
	r.Empty(e.uploads(t, b, "k"))
}

func (s *cephCopySuite) TestSourceDeletedMidCopy() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "deleted"
	e.makeBucket(t, b, false)
	putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("d")})
	e.srcHooks.add(&hookRule{match: partGet(b, "k", "3"), times: 1, cutAfter: -1, before: func(*http.Request) {
		assert.NoError(t, e.from.RemoveObject(t.Context(), b, "k", minio.RemoveObjectOptions{}))
	}})
	repl := e.waitIdle(t, e.addReplication(t, b), 0)
	_, err := e.to.StatObject(t.Context(), b, "k", minio.StatObjectOptions{})
	r.Equal("NoSuchKey", minio.ToErrorResponse(err).Code, "destination object must not exist: %v", err)
	r.Empty(e.uploads(t, b, "k"))
	r.Zero(repl.InitObjFailed)
}

func (s *cephCopySuite) TestWorkerRestartMidCopyResumes() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "restart"
	e.makeBucket(t, b, false)
	o := putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("w")})
	hold := e.srcHooks.add(&hookRule{match: partGet(b, "k", "3"), times: 1, cutAfter: -1, before: func(req *http.Request) {
		<-req.Context().Done()
	}})
	e.addReplication(t, b)
	r.Eventually(func() bool { return hold.hits.Load() == 1 && e.uploadedParts(b, "k") == 3 }, copyTimeout, 100*time.Millisecond)
	e.restart()
	e.waitIdle(t, replicationID(b), 0)
	e.requireCopied(t, b, o, "", true)
	r.Equal(len(sourcePartSizes), e.uploadedParts(b, "k"), "each part is uploaded once")
	r.Empty(e.uploads(t, b, "k"))
}

func (s *cephCopySuite) TestDeleteReplicationAbortsUploads() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "delete-replication"
	e.makeBucket(t, b, false)
	putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("dr")})
	cut := e.srcHooks.add(&hookRule{match: partGet(b, "k", "3"), cutAfter: mib})
	e.addReplication(t, b)
	waitHits(t, cut, 3)
	r.Len(e.uploads(t, b, "k"), 1, "the failed attempt keeps its upload")
	_, err := e.chorus.PolicyClient.DeleteReplication(t.Context(), replicationID(b))
	r.NoError(err)
	e.srcHooks.remove(cut)
	r.Eventually(func() bool { return len(e.uploads(t, b, "k")) == 0 }, 30*time.Second, 500*time.Millisecond, "uploads are aborted")
}

func (s *cephCopySuite) TestVersionedMigrationKeepsVersionsAndResumes() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "versioned"
	e.makeBucket(t, b, true)
	var versions []testObject
	add := func(o testObject) { versions = append(versions, putObject(t, e.fromCore, b, o)) }
	add(testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("a1")})
	add(testObject{key: "k", data: randomData(t, 7*mib), opts: objectOpts("a2")})
	add(testObject{key: "k", parts: []int{5 * mib, 5 * mib, 1}, opts: objectOpts("a3")})
	add(testObject{key: "deleted", data: randomData(t, 1), opts: objectOpts("b1")})
	r.NoError(e.from.RemoveObject(t.Context(), b, "deleted", minio.RemoveObjectOptions{}))
	add(testObject{key: "deleted", parts: []int{5 * mib, 1}, opts: objectOpts("b2")})
	cut := e.srcHooks.add(&hookRule{match: versionPartGet(b, "k", versions[0].version, "3"), times: 3, cutAfter: mib})
	e.waitIdle(t, e.addReplication(t, b), 0)
	r.EqualValues(3, cut.hits.Load())
	for _, o := range versions {
		e.requireCopied(t, b, o, o.version, true)
	}
	r.Equal(len(sourcePartSizes)+3, e.uploadedParts(b, "k"), "each part is uploaded once")
	for _, key := range []string{"k", "deleted"} {
		r.Equal(versionIDs(t, e.from, b, key), versionIDs(t, e.to, b, key), "versions of %s", key)
		r.Empty(e.uploads(t, b, key))
	}
}

func (s *cephCopySuite) TestVersionDeletedBetweenAttempts() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "version-deleted"
	e.makeBucket(t, b, true)
	v1 := putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("v1")})
	v2 := putObject(t, e.fromCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("v2")})
	e.failFirstAttempt(t, b, versionPartGet(b, "k", v1.version, "3"), 1)
	r.NoError(e.from.RemoveObject(t.Context(), b, "k", minio.RemoveObjectOptions{VersionID: v1.version}))
	e.resume(t, b)
	e.waitIdle(t, replicationID(b), 0)
	r.Equal([]string{v2.version}, versionIDs(t, e.to, b, "k"), "destination versions")
	e.requireCopied(t, b, v2, v2.version, true)
	r.Empty(e.uploads(t, b, "k"))
}

// After a zero-downtime switch clients write to the destination. A copy of an
// older write that is still queued must not take over a client's upload there.
func (s *cephCopySuite) TestQueuedCopyLeavesClientUploadDuringSwitch() {
	t, e := s.T(), s.e
	r := require.New(t)
	ctx := t.Context()
	b := "switch"
	e.makeBucket(t, b, false)
	id := e.addReplication(t, b)
	e.waitIdle(t, id, 0)

	release := make(chan struct{})
	held := e.srcHooks.add(&hookRule{match: func(req *http.Request) bool {
		return objectRequest(b, "k")(req) && req.Method == http.MethodHead && len(req.URL.Query()) == 0
	}, times: 1, cutAfter: -1, before: func(*http.Request) { <-release }})
	putObject(t, e.proxyCore, b, testObject{key: "k", parts: sourcePartSizes, opts: objectOpts("old")})
	r.Eventually(func() bool { return held.hits.Load() == 1 }, copyTimeout, 100*time.Millisecond, "the event copy started")

	_, err := e.chorus.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{ReplicationId: id, MultipartTtl: durationpb.New(time.Minute)})
	r.NoError(err)
	r.Eventually(func() bool {
		status, err := e.chorus.PolicyClient.GetSwitchStatus(ctx, id)
		return err == nil && status.LastStatus == pb.ReplicationSwitch_IN_PROGRESS
	}, copyTimeout, 100*time.Millisecond, "switch in progress")

	data := randomData(t, 10*mib)
	uploadID, err := e.proxyCore.NewMultipartUpload(ctx, b, "k", minio.PutObjectOptions{ContentType: "application/x-new"})
	r.NoError(err)
	r.Len(e.uploads(t, b, "k"), 1, "the client's upload is on the destination")
	p1, err := e.proxyCore.PutObjectPart(ctx, b, "k", uploadID, 1, bytes.NewReader(data[:5*mib]), 5*mib, minio.PutObjectPartOptions{DisableContentSha256: true})
	r.NoError(err)

	close(release)
	r.Eventually(func() bool {
		repl, err := e.chorus.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.Events == repl.EventsDone
	}, copyTimeout, 100*time.Millisecond, "the queued copy is done")

	p2, err := e.proxyCore.PutObjectPart(ctx, b, "k", uploadID, 2, bytes.NewReader(data[5*mib:]), 5*mib, minio.PutObjectPartOptions{DisableContentSha256: true})
	r.NoError(err, "the client's upload must still exist")
	_, err = e.proxyCore.CompleteMultipartUpload(ctx, b, "k", uploadID, []minio.CompletePart{{PartNumber: 1, ETag: p1.ETag}, {PartNumber: 2, ETag: p2.ETag}}, minio.PutObjectOptions{})
	r.NoError(err)
	r.Equal(checksum(data), checksum(readObject(t, e.to, b, "k", "")), "the client's object is on the destination")
}

// An upload of the key left on the destination by someone else must not end up
// in a copy in ranges, which cannot be verified.
func (s *cephCopySuite) TestRangeCopyIgnoresForeignUpload() {
	t, e := s.T(), s.e
	r := require.New(t)
	b := "foreign-ranges"
	e.makeBucket(t, b, false)
	o := putObject(t, e.fromCore, b, testObject{key: "k", data: randomData(t, 20*mib), opts: objectOpts("fr")})
	e.foreignUpload(t, b, []int{16 * mib, 4 * mib})
	e.srcHooks.add(&hookRule{match: fullGet(b, "k"), cutAfter: mib})
	e.waitIdle(t, e.addReplication(t, b), 0)
	e.requireCopied(t, b, o, "", false)
	r.Empty(e.uploads(t, b, "k"))
}
