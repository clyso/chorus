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

package handler

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/hibiken/asynq"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/service/worker/copy"
)

const (
	aclSource             = "source"
	aclDestination        = "destination"
	aclSourceOwner        = "source-owner"
	aclDestinationOwner   = "destination-owner"
	aclSourceBucket       = "from-bucket"
	aclDestinationBucket  = "to-bucket"
	aclUser               = "replication-user"
	aclObject             = "directory/file"
	aclSourceVersion      = "initial"
	aclDestinationVersion = "replica"
	aclObjectContent      = "object with a custom ACL"
	aclAccessKeyID        = "test-id"
	aclSigningKey         = "test-key"
	aclSigningKeyFile     = "signing-key"
	aclSigningKeyMode     = 0o600
	aclGeneration         = 1
	aclLockOverlap        = 2 * time.Second
	aclTransferDelay      = 1500 * time.Millisecond

	aclResponse = `<AccessControlPolicy>
   <Owner><ID>%s</ID></Owner>
   <AccessControlList><Grant>
     <Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>%s</ID></Grantee>
     <Permission>FULL_CONTROL</Permission>
   </Grant></AccessControlList>
 </AccessControlPolicy>`
)

type aclPolicy struct {
	Owner  types.Owner   `xml:"Owner"`
	Grants []types.Grant `xml:"AccessControlList>Grant"`
}

type aclRequest struct {
	Method  string
	Path    string
	Version string
}

type aclEndpoint struct {
	beforeRead func()
	address    string
	lock       sync.Mutex
	requests   []aclRequest
	policy     aclPolicy
}

func newACLEndpoint(t *testing.T, policy string, objects http.Handler) *aclEndpoint {
	t.Helper()
	endpoint := &aclEndpoint{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !req.URL.Query().Has("acl") {
			objects.ServeHTTP(w, req)
			return
		}

		endpoint.lock.Lock()
		defer endpoint.lock.Unlock()
		endpoint.requests = append(endpoint.requests, aclRequest{
			Method:  req.Method,
			Path:    req.URL.Path,
			Version: req.URL.Query().Get("versionId"),
		})

		w.Header().Set("Content-Type", "application/xml")
		switch req.Method {
		case http.MethodGet:
			if endpoint.beforeRead != nil {
				endpoint.beforeRead()
			}
			if _, err := io.WriteString(w, policy); err != nil {
				t.Errorf("unable to send the test ACL: %v", err)
			}
		case http.MethodPut:
			if err := xml.NewDecoder(req.Body).Decode(&endpoint.policy); err != nil {
				t.Errorf("unable to decode the submitted policy: %v", err)
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	endpoint.address = server.URL
	return endpoint
}

func (endpoint *aclEndpoint) storage(signingKey string) objstore.Storage {
	return objstore.Storage{
		CommonConfig: objstore.CommonConfig{Type: dom.S3},
		S3: &s3.Storage{
			StorageAddress: s3.StorageAddress{Address: endpoint.address},
			Credentials: map[string]s3.CredentialsV4{
				aclUser: {
					AccessKeyID:     aclAccessKeyID,
					SecretAccessKey: signingKey,
				},
			},
		},
	}
}

type aclScenario struct {
	name             string
	sourceOwner      string
	sourceGrantee    string
	destinationOwner string
	expectWrite      bool
	expectError      bool
	emptyPolicy      bool
}

func aclReplication() entity.UniversalReplicationID {
	return entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
		User:        aclUser,
		FromStorage: aclSource,
		FromBucket:  aclSourceBucket,
		ToStorage:   aclDestination,
		ToBucket:    aclDestinationBucket,
	})
}

func newObjectACLTask(t *testing.T, id entity.UniversalReplicationID, object dom.Object) *asynq.Task {
	t.Helper()
	r := require.New(t)

	payload := tasks.ObjSyncACLPayload{Object: object}
	payload.SetReplicationID(id, aclGeneration)
	data, err := json.Marshal(payload)
	r.NoError(err)
	return asynq.NewTask(tasks.TypeObjectSyncACL, data)
}

func TestACLReplication(t *testing.T) {
	features.Set(&features.Config{ACL: true})
	t.Cleanup(func() { features.Set(nil) })

	cases := []aclScenario{
		{
			name:             "remap the source owner",
			sourceOwner:      aclSourceOwner,
			sourceGrantee:    aclSourceOwner,
			destinationOwner: aclDestinationOwner,
			expectWrite:      true,
		},
		{
			name:             "source returns a placeholder",
			destinationOwner: aclDestinationOwner,
		},
		{
			name:          "destination returns a placeholder",
			sourceOwner:   aclSourceOwner,
			sourceGrantee: aclSourceOwner,
		},
		{
			name:             "canonical grant is incomplete",
			sourceOwner:      aclSourceOwner,
			destinationOwner: aclDestinationOwner,
			expectError:      true,
		},
		{
			name:             "an empty source response cannot replace a policy",
			emptyPolicy:      true,
			destinationOwner: aclDestinationOwner,
			expectError:      true,
		},
	}
	for _, tc := range cases {
		t.Run(path.Join("bucket", tc.name), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			transfer := tc.setup(t)
			from, err := transfer.registry.AsS3(ctx, aclSource, aclUser)
			r.NoError(err)
			to, err := transfer.registry.AsS3(ctx, aclDestination, aclUser)
			r.NoError(err)

			handler := svc{versionSvc: meta.NewVersionService(testutil.SetupRedis(t))}

			t.Log("Transferring the bucket ACL between different owners and bucket names")
			err = handler.syncBucketACL(ctx, from, to, aclReplication(), aclSourceBucket)
			transfer.check(t, err, copy.File{Bucket: aclSourceBucket}, copy.File{Bucket: aclDestinationBucket})
		})

		t.Run(path.Join("object", tc.name), func(t *testing.T) {
			transfer := tc.setup(t)
			service := copy.NewS3CopySvc(1, transfer.creds, transfer.registry, nil, nil, "")
			from := copy.NewVersionedFile(aclSource, aclSourceBucket, aclObject, aclSourceVersion)
			to := copy.NewVersionedFile(aclDestination, aclDestinationBucket, aclObject, aclDestinationVersion)

			t.Log("Reading the original version and updating the matching destination version")
			err := service.CopyACLs(t.Context(), aclReplication(), from, to)
			transfer.check(t, err, from, to)
		})

		t.Run(path.Join("queued", tc.name), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			transfer := tc.setup(t)
			client := testutil.SetupRedis(t)
			handler := svc{
				clients:      transfer.registry,
				versionSvc:   meta.NewVersionService(client),
				copySvc:      copy.NewS3CopySvc(1, transfer.creds, transfer.registry, nil, nil, ""),
				limit:        ratelimit.New(nil, nil),
				objectLocker: store.NewObjectLocker(client, aclLockOverlap),
			}

			// Two zero versions mean there is no recorded ACL history yet.
			t.Log("Processing the first ACL task for this object")
			id := aclReplication()
			object := dom.Object{
				Bucket: aclSourceBucket,
				Name:   aclObject,
			}
			err := handler.HandleObjectACL(ctx, newObjectACLTask(t, id, object), copy.Options{})
			r.NotErrorIs(err, asynq.SkipRetry, "an ACL transfer failure must remain retryable")

			from := copy.NewFile(aclSource, aclSourceBucket, aclObject)
			to := copy.NewFile(aclDestination, aclDestinationBucket, aclObject)
			transfer.check(t, err, from, to)

			versions, err := handler.versionSvc.GetACL(ctx, id, object)
			r.NoError(err)
			r.True(versions.IsEmpty(), "a transfer without a source version cannot publish a destination version")

			lockID := entity.NewVersionedObjectLockID(aclDestination, aclDestinationBucket, object.Name, object.Version)
			lock, err := handler.objectLocker.Lock(ctx, lockID)
			r.NoError(err, "the next task must be able to acquire the object lock")
			lock.Release(ctx)
		})
	}
}

func TestObjectCopyKeepsCredentialsThroughACL(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	features.Set(&features.Config{ACL: true})
	t.Cleanup(func() { features.Set(nil) })

	t.Log("Preparing two buckets and a mounted key with no cache")
	source := s3mem.New()
	r.NoError(source.CreateBucket(aclSourceBucket))
	destination := s3mem.New()
	r.NoError(destination.CreateBucket(aclDestinationBucket))

	directory := t.TempDir()
	keyFile := filepath.Join(directory, aclSigningKeyFile)
	r.NoError(os.WriteFile(keyFile, []byte(aclSigningKey), aclSigningKeyMode))
	profiles := credentials.Providers{
		"mounted": {
			Type:      credentials.Filesystem,
			Directory: directory,
			CacheTTL:  new(time.Duration),
		},
	}

	// The upload is already signed. Only a new lookup would need the file.
	objects := gofakes3.New(destination).Server()
	upload := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPut {
			if err := os.Remove(keyFile); err != nil {
				t.Errorf("unable to remove the credential during upload: %v", err)
			}
		}
		objects.ServeHTTP(w, req)
	})

	sourcePolicy := fmt.Sprintf(aclResponse, aclSourceOwner, aclSourceOwner)
	targetPolicy := fmt.Sprintf(aclResponse, aclDestinationOwner, aclDestinationOwner)
	transfer := aclTransfer{
		aclScenario: aclScenario{expectWrite: true},
		source:      newACLEndpoint(t, sourcePolicy, gofakes3.New(source).Server()),
		destination: newACLEndpoint(t, targetPolicy, upload),
	}
	transfer.connect(t, "${mounted:signing-key}", profiles)

	t.Log("Seeding an object with a different owner from the destination bucket")
	client, err := transfer.registry.AsS3(ctx, aclSource, aclUser)
	r.NoError(err)
	data := strings.NewReader(aclObjectContent)
	_, err = client.S3().PutObject(ctx, aclSourceBucket, aclObject, data, data.Size(), minio.PutObjectOptions{})
	r.NoError(err)

	t.Log("The object and its ACL must finish together even if the provider goes offline")
	service := copy.NewS3CopySvc(1, transfer.creds, transfer.registry, metrics.NewS3Service(false), nil, "")
	from := copy.NewFile(aclSource, aclSourceBucket, aclObject)
	to := copy.NewFile(aclDestination, aclDestinationBucket, aclObject)
	copyErr := service.CopyObject(ctx, aclReplication(), from, to, copy.ResumeVerified)
	r.NoFileExists(keyFile, "the destination must receive the upload before the ACL check, got %v", copyErr)

	object, err := destination.GetObject(aclDestinationBucket, aclObject, nil)
	r.NoError(err)
	t.Cleanup(func() { r.NoError(object.Contents.Close()) })
	content, err := io.ReadAll(object.Contents)
	r.NoError(err)
	r.Equal(aclObjectContent, string(content))

	transfer.check(t, copyErr, from, to)

	t.Log("A separate ACL task must still acquire current credentials")
	err = service.CopyACLs(ctx, aclReplication(), from, to)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestEncryptedCopyAppliesACLToNullVersion(t *testing.T) {
	r := require.New(t)
	features.Set(&features.Config{ACL: true})
	t.Cleanup(func() { features.Set(nil) })
	backend := s3mem.New()
	r.NoError(backend.CreateBucket(aclSourceBucket))
	r.NoError(backend.CreateBucket(aclDestinationBucket))
	var reads atomic.Int32
	buckets := gofakes3.New(backend).Server()
	source := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.HasSuffix(req.URL.Path, "/"+aclObject) {
			buckets.ServeHTTP(w, req)
			return
		}
		reads.Add(1)
		w.Header().Set("Content-Length", "4")
		w.Header().Set("ETag", `"source"`)
		w.Header().Set("Last-Modified", "Tue, 06 May 2025 09:00:00 GMT")
		w.Header().Set("x-amz-version-id", "null")
		if req.Method == http.MethodGet {
			_, _ = io.WriteString(w, "body")
		}
	})
	origin := newACLEndpoint(t, fmt.Sprintf(aclResponse, aclSourceOwner, aclSourceOwner), source)
	target := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.HasSuffix(req.URL.Path, "/"+aclObject) {
			buckets.ServeHTTP(w, req)
			return
		}
		origin.lock.Lock()
		hasACL := len(origin.requests) == 1
		origin.lock.Unlock()
		if !hasACL {
			t.Error("the source ACL can change while the destination is writing a previous body")
		}
		_, _ = io.Copy(io.Discard, req.Body)
		w.Header().Set("x-amz-version-id", "null")
		w.Header().Set("ETag", `"target"`)
	})
	transfer := aclTransfer{
		aclScenario: aclScenario{expectWrite: true},
		source:      origin,
		destination: newACLEndpoint(t, fmt.Sprintf(aclResponse, aclDestinationOwner, aclDestinationOwner), target),
	}
	transfer.connect(t, aclSigningKey, nil)
	key, err := copy.NewLocalKeys(make([]byte, 32))
	r.NoError(err)
	id := aclReplication()
	ctx := t.Context()
	options := entity.ReplicationEncryption{
		Format: entity.FormatChorusV1,
		Cipher: entity.DefaultCipher,
	}
	opts := copy.Options{
		Generation: aclGeneration,
		Encryption: &copy.Encryption{
			Options: options,
			Keys:    key,
		},
	}
	status := entity.ReplicationStatus{
		CreatedAt:  entity.TimeNow(),
		Encryption: &options,
	}
	registry := &recordingS3Clients{
		t:          t,
		Clients:    transfer.registry,
		commonOnly: true,
		alias:      aclUser,
		failsAt:    aclDestination,
		err:        dom.ErrNotFound,
	}
	svc := copy.NewS3CopySvc(1, transfer.creds, registry, metrics.NewS3Service(false),
		func(context.Context, entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error) {
			return aclGeneration, status, nil
		}, "")
	from := copy.NewFile(aclSource, aclSourceBucket, aclObject)
	to := copy.NewFile(aclDestination, aclDestinationBucket, aclObject)

	t.Log("A missing destination credential must not skip the source as missing")
	err = svc.CopyObjectWithOptions(ctx, id, from, to, opts)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotErrorIs(err, dom.ErrNotFound)
	r.False(copy.IsNonRetryableErr(err))
	r.Zero(reads.Load())

	t.Log("Retrying after the destination credential is available")
	registry.failsAt = ""
	err = svc.CopyObjectWithOptions(ctx, id, from, to, opts)
	from.Version = "null"
	to.Version = "null"
	r.Equal([]string{
		aclSource,
		aclDestination,
		aclSource,
		aclDestination,
	}, registry.calls)
	transfer.check(t, err, from, to)
}

type aclVersionWriter struct {
	meta.VersionService
	clock    *miniredis.Miniredis
	lockKey  string
	lockHeld bool
}

func (v *aclVersionWriter) UpdateACLIfGreater(ctx context.Context, id entity.UniversalReplicationID, object dom.Object, dest meta.Destination, version int) error {
	// A slow provider or storage can outlast the initial one-second lease.
	v.clock.FastForward(aclTransferDelay)
	v.lockHeld = v.clock.Exists(v.lockKey)
	return v.VersionService.UpdateACLIfGreater(ctx, id, object, dest, version)
}

func TestObjectACLTaskRetriesAndPublishesOnce(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	features.Set(&features.Config{})
	t.Cleanup(func() { features.Set(nil) })

	t.Log("Preparing an ACL change that has not reached the destination")
	id := aclReplication()
	object := dom.Object{
		Bucket: aclSourceBucket,
		Name:   aclObject,
	}

	task := newObjectACLTask(t, id, object)

	clock := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: clock.Addr()})
	t.Cleanup(func() { r.NoError(client.Close()) })

	locker := store.NewObjectLocker(client, aclLockOverlap)
	lockID := entity.NewVersionedObjectLockID(aclDestination, aclDestinationBucket, object.Name, object.Version)
	key, err := locker.MakeKey(lockID)
	r.NoError(err)

	versions := &aclVersionWriter{
		VersionService: meta.NewVersionService(client),
		clock:          clock,
		lockKey:        key,
	}

	origin := meta.Destination{
		Storage: aclSource,
		Bucket:  aclSourceBucket,
	}
	change, err := versions.IncrementACL(ctx, id, object, origin)
	r.NoError(err)

	transfer := aclScenario{
		sourceOwner:      aclSourceOwner,
		sourceGrantee:    aclSourceOwner,
		destinationOwner: aclDestinationOwner,
		expectWrite:      true,
	}.setup(t)
	registry := &recordingS3Clients{
		Clients: transfer.registry,
		t:       t,
		alias:   aclUser,
	}

	handler := svc{
		credsSvc:     transfer.creds,
		clients:      registry,
		versionSvc:   versions,
		copySvc:      copy.NewS3CopySvc(1, transfer.creds, registry, nil, nil, ""),
		limit:        ratelimit.New(nil, nil),
		objectLocker: locker,
	}

	t.Log("With ACL replication disabled, a pending change needs no storage clients")
	r.NoError(handler.HandleObjectACL(ctx, task, copy.Options{}))
	r.Empty(registry.calls)

	t.Log("An unknown source user needs operator action")
	features.Set(&features.Config{ACL: true})
	registry.failsAt = aclSource
	registry.err = dom.ErrNotFound

	err = handler.HandleObjectACL(ctx, task, copy.Options{})
	r.ErrorIs(err, dom.ErrNotFound)
	r.ErrorIs(err, asynq.SkipRetry)
	r.Equal([]string{aclSource}, registry.calls)

	t.Log("An unavailable destination credential must leave the change pending")
	registry.calls = nil
	registry.failsAt = aclDestination
	registry.err = dom.ErrCredentialsUnavailable

	err = handler.HandleObjectACL(ctx, task, copy.Options{})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotErrorIs(err, asynq.SkipRetry)

	wantLookups := []string{
		aclSource,
		aclDestination,
	}
	r.Equal(wantLookups, registry.calls)

	pending, err := versions.GetACL(ctx, id, object)
	r.NoError(err)
	r.NotEqual(change, pending.To)
	r.False(clock.Exists(key), "a failed copy must release its lock for the retry")

	t.Log("Retry with one client per storage and keep the lock through version publication")
	registry.calls = nil
	registry.failsAt = ""

	err = handler.HandleObjectACL(ctx, task, copy.Options{})
	r.NoError(err)
	r.Equal(wantLookups, registry.calls)
	r.True(versions.lockHeld, "the object lock expired before the ACL version was published")
	r.False(clock.Exists(key), "the handler must release the object lock on return")

	recorded, err := versions.GetACL(ctx, id, object)
	r.NoError(err)
	r.Equal(change, recorded.To)

	t.Log("A duplicate delivery after publication needs neither credentials nor another ACL write")
	registry.calls = nil
	registry.failsAt = aclSource

	err = handler.HandleObjectACL(ctx, task, copy.Options{})
	r.Empty(registry.calls)

	from := copy.NewFile(aclSource, aclSourceBucket, aclObject)
	to := copy.NewFile(aclDestination, aclDestinationBucket, aclObject)
	transfer.check(t, err, from, to)

	t.Log("A new PUT during the ACL read must not change the previous object's permissions")
	registry.failsAt = ""
	body, err := versions.IncrementObj(ctx, id, object, origin)
	r.NoError(err)
	dest := meta.Destination{
		Storage: aclDestination,
		Bucket:  aclDestinationBucket,
	}
	r.NoError(versions.UpdateIfGreater(ctx, id, object, dest, body))
	_, err = versions.IncrementACL(ctx, id, object, origin)
	r.NoError(err)
	transfer.source.lock.Lock()
	transfer.source.beforeRead = func() {
		if _, err := versions.IncrementObj(ctx, id, object, origin); err != nil {
			t.Errorf("unable to record the next PUT: %v", err)
		}
	}
	transfer.source.lock.Unlock()
	enc := &copy.Encryption{Options: entity.ReplicationEncryption{
		Format:  entity.FormatAuto,
		Decrypt: true,
	}}
	r.NoError(handler.HandleObjectACL(ctx, task, copy.Options{Encryption: enc}))
	after, err := versions.GetObj(ctx, id, object)
	r.NoError(err)
	r.Equal(body+1, after.From)
	r.Equal(body, after.To)
	recorded, err = versions.GetACL(ctx, id, object)
	r.NoError(err)
	r.Greater(recorded.From, recorded.To)
	r.Equal(change, recorded.To)
	transfer.destination.lock.Lock()
	defer transfer.destination.lock.Unlock()
	r.Len(transfer.destination.requests, 2, "only the GET and PUT for the earlier ACL should have reached the destination")
}

type aclTransfer struct {
	aclScenario
	source      *aclEndpoint
	destination *aclEndpoint
	creds       objstore.CredsService
	registry    objstore.Clients
}

func (tc aclScenario) setup(t *testing.T) aclTransfer {
	t.Helper()
	sourcePolicy := fmt.Sprintf(aclResponse, tc.sourceOwner, tc.sourceGrantee)
	if tc.emptyPolicy {
		sourcePolicy = "<AccessControlPolicy/>"
	}
	destinationPolicy := fmt.Sprintf(aclResponse, tc.destinationOwner, tc.destinationOwner)

	transfer := aclTransfer{
		aclScenario: tc,
		source:      newACLEndpoint(t, sourcePolicy, gofakes3.New(s3mem.New()).Server()),
		destination: newACLEndpoint(t, destinationPolicy, gofakes3.New(s3mem.New()).Server()),
	}
	transfer.connect(t, aclSigningKey, nil)
	return transfer
}

func (transfer *aclTransfer) connect(t *testing.T, signingKey string, profiles credentials.Providers) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	config := objstore.Config{
		Storages: map[string]objstore.Storage{
			aclSource:      transfer.source.storage(signingKey),
			aclDestination: transfer.destination.storage(signingKey),
		},
	}
	creds, err := objstore.NewCredsSvcWithProviders(ctx, &config, nil, profiles)
	r.NoError(err)

	registry, err := objstore.NewRegistry(ctx, creds, metrics.NewS3Service(false))
	r.NoError(err)

	transfer.creds = creds
	transfer.registry = registry
}

func (transfer aclTransfer) check(t *testing.T, err error, original, replica copy.File) {
	t.Helper()
	r := require.New(t)
	if transfer.expectError {
		r.Error(err)
	} else {
		r.NoError(err)
	}

	from := aclRequest{
		Method:  http.MethodGet,
		Path:    path.Join("/", original.Bucket, original.Name),
		Version: original.Version,
	}
	to := aclRequest{
		Method:  http.MethodGet,
		Path:    path.Join("/", replica.Bucket, replica.Name),
		Version: replica.Version,
	}

	source := transfer.source
	source.lock.Lock()
	defer source.lock.Unlock()
	r.Equal([]aclRequest{from}, source.requests)

	destination := transfer.destination
	destination.lock.Lock()
	defer destination.lock.Unlock()
	if !transfer.expectWrite {
		r.Equal([]aclRequest{to}, destination.requests, "an unsupported or malformed ACL must not be written")
		return
	}

	put := to
	put.Method = http.MethodPut
	r.Equal([]aclRequest{
		to,
		put,
	}, destination.requests)

	r.Equal(aclDestinationOwner, aws.ToString(destination.policy.Owner.ID))
	r.Len(destination.policy.Grants, 1)
	grant := destination.policy.Grants[0]
	r.NotNil(grant.Grantee)
	r.Equal(aclDestinationOwner, aws.ToString(grant.Grantee.ID))
	r.Equal(types.PermissionFullControl, grant.Permission)
}
