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

package migration

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const kmsBucketConfig = `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>key-1</KMSMasterKeyID></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>`

// fakeBucketEncryption adds bucket encryption, which gofakes3 does not support.
type fakeBucketEncryption struct {
	mu          sync.Mutex
	configs     map[string]string
	unencrypted []string
}

func (f *fakeBucketEncryption) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		bucket, object, _ := strings.Cut(strings.Trim(req.URL.Path, "/"), "/")
		if !req.URL.Query().Has("encryption") {
			if req.Method == http.MethodPut && object != "" && f.configs[bucket] == "" {
				f.unencrypted = append(f.unencrypted, req.URL.Path)
			}
			next.ServeHTTP(w, req)
			return
		}
		if req.Method == http.MethodPut {
			body, _ := io.ReadAll(req.Body)
			f.configs[bucket] = string(body)
			return
		}
		_, _ = io.WriteString(w, f.configs[bucket])
	})
}

func (f *fakeBucketEncryption) config(bucket string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.configs[bucket]
}

func (f *fakeBucketEncryption) setConfig(bucket, config string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.configs[bucket] = config
}

// loseBucket forgets the setting of a deleted bucket and all earlier writes.
func (f *fakeBucketEncryption) loseBucket(bucket string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.configs, bucket)
	f.unencrypted = nil
}

// checkRestored also checks that the bucket was encrypted before the first object.
func (f *fakeBucketEncryption) checkRestored(t *testing.T, bucket string) {
	t.Helper()
	r := require.New(t)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, text := range []string{"<SSEAlgorithm>aws:kms<", "<KMSMasterKeyID>key-1<", "<BucketKeyEnabled>true<"} {
		r.Contains(f.configs[bucket], text)
	}
	r.Empty(f.unencrypted, "objects were restored before the bucket was encrypted")
}

func TestBucketSSE(t *testing.T) {
	const bucket, objects = "sse-bucket", 3
	const sourceConfig = `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`
	r := require.New(t)
	ctx := t.Context()
	source := &fakeBucketEncryption{configs: map[string]string{bucket: sourceConfig}}
	supported := &fakeBucketEncryption{configs: map[string]string{}}
	e := app.SetupEmbedded(t, workerConf, proxyConf,
		app.WithStorageMiddleware("main", source.Middleware), app.WithStorageMiddleware("f1", supported.Middleware))
	insp := newInspector(t)
	fillBucket(t, e.MainClient, bucket, objects, 64)

	t.Log("always: a user replication encrypts the bucket before the first object")
	userRepl := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: userRepl, Opts: &pb.ReplicationOpts{Sse: pb.SSEMode_SSE_MODE_ALWAYS.Enum()}})
	r.NoError(err)
	r.Zero(waitInitDone(t, e, userRepl).InitListFailed)
	r.Equal(objects, countObjs(e.F1Client, bucket))
	supported.mu.Lock()
	r.Contains(supported.configs[bucket], "AES256")
	r.Empty(supported.unencrypted, "objects were written before the bucket was encrypted")
	supported.mu.Unlock()
	_, err = e.PolicyClient.DeleteReplication(ctx, userRepl)
	r.NoError(err)

	// f2 has no bucket encryption
	replicate := func(toBucket string, mode pb.SSEMode) *pb.Replication {
		id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f2", FromBucket: new(bucket), ToBucket: &toBucket}
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Opts: &pb.ReplicationOpts{Sse: mode.Enum()}})
		r.NoError(err)
		return waitInitDone(t, e, id)
	}

	t.Log("copy: a rejected setting does not stop the replication")
	r.Zero(replicate("sse-copy", pb.SSEMode_SSE_MODE_COPY).InitListFailed)
	r.Equal(objects, countObjs(e.F2Client, "sse-copy"))

	t.Log("always: a rejected setting fails the bucket on the first attempt")
	failed := replicate("sse-always", pb.SSEMode_SSE_MODE_ALWAYS)
	r.EqualValues(1, failed.InitListFailed)
	r.Zero(failed.InitObjListed)
	objs, err := listObjects(e.F2Client, "sse-always", "")
	r.NoError(err)
	r.Empty(objs)
	uid := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy(user, "main", bucket, "f2", "sse-always"))
	info, err := insp.GetQueueInfo(tasks.InitMigrationListQueue(uid))
	r.NoError(err)
	r.Zero(info.FailedTotal, "the bucket task was retried")
}
