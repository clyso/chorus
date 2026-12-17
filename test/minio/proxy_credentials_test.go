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

// A caller with access to one MinIO bucket writes through Proxy during
// and after the owner's initial migration. This test pauses a Worker read
// to keep the first write inside the migration, then checks that both
// writes replicate and that the caller cannot write to a private bucket.

package minio

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/minio/madmin-go/v4"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/pkg/v3/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const (
	restrictedCaller      = "uploader"
	existingObjects       = 20
	firstObject           = "existing-0"
	duringCopy            = "during-initial-copy"
	rejectedUpload        = "rejected-upload"
	afterCopy             = "after-initial-copy"
	objectRepetitions     = 128
	accountCleanupTimeout = 10 * time.Second
)

func createBucketUser(t *testing.T, bucket string) s3.CredentialsV4 {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	admin, err := madmin.NewWithOptions(minioEndpoint, &madmin.Options{
		Creds: credentials.NewStaticV4(storageCreds.AccessKeyID, storageCreds.SecretAccessKey, ""),
	})
	r.NoError(err)

	pair := s3.CredentialsV4{
		AccessKeyID:     rand.Text(),
		SecretAccessKey: rand.Text(),
	}
	r.NoError(admin.AddUser(ctx, pair.AccessKeyID, pair.SecretAccessKey))
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), accountCleanupTimeout)
		defer cancel()
		r.NoError(admin.RemoveUser(cleanup, pair.AccessKeyID))
	})

	actions := policy.NewActionSet(policy.AllActions)
	resources := policy.NewResourceStrings(bucket, path.Join(bucket, "*"))
	bucketPolicy := policy.Policy{
		Version: policy.DefaultVersion,
		Statements: []policy.Statement{
			policy.NewStatement("", policy.Allow, actions, resources, nil),
		},
	}
	data, err := json.Marshal(bucketPolicy)
	r.NoError(err)
	r.NoError(admin.AddCannedPolicy(ctx, bucket, data))
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), accountCleanupTimeout)
		defer cancel()
		r.NoError(admin.RemoveCannedPolicy(cleanup, bucket))
	})

	association := madmin.PolicyAssociationReq{
		Policies: []string{bucket},
		User:     pair.AccessKeyID,
	}
	_, err = admin.AttachPolicy(ctx, association)
	r.NoError(err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), accountCleanupTimeout)
		defer cancel()
		_, err := admin.DetachPolicy(cleanup, association)
		r.NoError(err)
	})
	return pair
}

// Hold one Worker GET after the initial listing. Proxy still sends its
// requests directly to MinIO, so the first write cannot race the listing.
func pauseInitialCopy(t *testing.T, address *s3.StorageAddress, bucket string) (<-chan struct{}, func()) {
	t.Helper()
	r := require.New(t)
	target, err := url.Parse(address.Address)
	r.NoError(err)

	started := make(chan struct{})
	paused := sync.OnceFunc(func() { close(started) })
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	objectPath := path.Join("/", bucket, firstObject)

	server := httptest.NewServer(&httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Host = req.In.Host // Keep the host signed by Worker.
			if req.In.Method != http.MethodGet || req.In.URL.Path != objectPath {
				return
			}

			paused()
			select {
			case <-resume:
			case <-req.In.Context().Done():
			}
		},
	})
	t.Cleanup(server.Close)

	address.Address = server.URL
	return started, release
}

func TestProxyRestrictedCallerDuringMigration(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	bucket := bucketName("shared")
	otherBucket := bucketName("private")

	t.Log("Seeding the owner's two buckets and granting the second user access to one")
	r.NoError(minioClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
	r.NoError(minioClient.MakeBucket(ctx, otherBucket, mclient.MakeBucketOptions{}))
	pair := createBucketUser(t, bucket)

	upload := func(client *mclient.Client, key string) {
		t.Helper()
		data := bytes.Repeat([]byte(key), objectRepetitions)
		_, err := client.PutObject(ctx, bucket, key, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
		r.NoError(err)
	}
	for i := range existingObjects {
		upload(minioClient, fmt.Sprintf("existing-%d", i))
	}

	wc, err := app.DeepCopyStruct(workerConf)
	r.NoError(err)
	started, release := pauseInitialCopy(t, &wc.Storage.Storages[minioKey].S3.StorageAddress, bucket)
	defer release()

	pc, err := app.DeepCopyStruct(proxyConf)
	r.NoError(err)
	main := pc.Storage.Storages[minioKey].S3
	main.Credentials[restrictedCaller] = pair
	main.CredentialAliases = map[string][]string{user: {restrictedCaller}}
	deployment := app.SetupChorus(t, wc, pc)

	// A fixed region ensures the denied request reaches PutObject without
	// an intervening GetBucketLocation permission check.
	caller, err := mclient.New(deployment.ProxyAddr, &mclient.Options{
		Creds:      credentials.NewStaticV4(pair.AccessKeyID, pair.SecretAccessKey, ""),
		Region:     "us-east-1",
		MaxRetries: 1,
	})
	r.NoError(err)

	t.Log("Verifying that signing as the caller preserves the bucket restriction")
	_, err = caller.PutObject(ctx, otherBucket, firstObject, bytes.NewReader(nil), 0, mclient.PutObjectOptions{})
	r.Equal("AccessDenied", mclient.ToErrorResponse(err).Code)
	_, err = minioClient.StatObject(ctx, otherBucket, firstObject, mclient.StatObjectOptions{})
	r.Equal("NoSuchKey", mclient.ToErrorResponse(err).Code)

	t.Log("Waiting for the owner's initial copy to start reading the first object")
	id := &pb.ReplicationID{
		User:        user,
		FromStorage: minioKey,
		FromBucket:  &bucket,
		ToStorage:   followerKey,
		ToBucket:    &bucket,
	}
	_, err = deployment.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	select {
	case <-started:
	case <-time.After(deployment.WaitLong):
		t.Fatal("Worker did not start reading the initial object")
	}

	t.Log("Uploading as the second user while the initial copy is outstanding")
	upload(caller, duringCopy)
	replication, err := deployment.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.False(replication.IsInitDone)
	r.EqualValues(1, replication.Events, "the owner should already have the event from the second user")

	release()
	r.EventuallyWithT(func(c *assert.CollectT) {
		replication, err := deployment.PolicyClient.GetReplication(ctx, id)
		require.NoError(c, err)
		require.True(c, replication.IsInitDone)
	}, deployment.WaitLong, deployment.RetryLong)

	t.Log("A broken signed upload must create neither an object nor a replication event")
	transport := newUploadTransport(t)
	transport.damageSignature = true
	broken, err := mclient.New(deployment.ProxyAddr, &mclient.Options{
		Creds:      credentials.NewStaticV4(pair.AccessKeyID, pair.SecretAccessKey, ""),
		Region:     "us-east-1",
		MaxRetries: 1,
		Transport:  transport,
	})
	r.NoError(err)

	data := uploadBytes(t, smallUpload)
	_, err = broken.PutObject(ctx, bucket, rejectedUpload, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
	r.Equal(http.StatusForbidden, mclient.ToErrorResponse(err).StatusCode)
	_, err = minioClient.StatObject(ctx, bucket, rejectedUpload, mclient.StatObjectOptions{})
	r.Equal("NoSuchKey", mclient.ToErrorResponse(err).Code)

	replication, err = deployment.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.EqualValues(1, replication.Events, "only the upload during initial copy should have generated an event")

	t.Log("Uploading after the initial copy and checking both events under the owner")
	upload(caller, afterCopy)
	r.EventuallyWithT(func(c *assert.CollectT) {
		replication, err := deployment.PolicyClient.GetReplication(ctx, id)
		require.NoError(c, err)
		require.EqualValues(c, 2, replication.Events)
		require.Equal(c, replication.Events, replication.EventsDone)
	}, deployment.WaitLong, deployment.RetryLong)

	for _, key := range []string{
		firstObject,
		duringCopy,
		afterCopy,
	} {
		requireSameObject(t, minioClient, followerClient, bucket, key)
	}
}
