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
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/hibiken/asynq"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

const (
	migrationSource       = "source"
	migrationDestination  = "destination"
	migrationAlias        = "migration-user"
	migrationGeneration   = 1
	migrationSourceBucket = "source-bucket"
)

const (
	denySourceHead int32 = iota + 1
	expireDestinationLock
	removeSourceVersion
)

type migrationClientOperation struct {
	name      string
	failsAt   string
	wantCalls []string
	run       func(context.Context, *svc) error
}

type migrationClientFailure struct {
	name      string
	err       error
	skipRetry bool
}

// A transient provider failure can occur on either storage before the migration reaches S3.
func TestMigrationRetriesUnavailableCredentials(t *testing.T) {
	r := require.New(t)

	t.Log("Encode user and bucket migration tasks for the same source and destination")
	userID := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
		User:        migrationAlias,
		FromStorage: migrationSource,
		ToStorage:   migrationDestination,
	})

	userPayload := &tasks.MigrateS3UserPayload{}
	userPayload.SetReplicationID(userID, migrationGeneration)
	userJSON, err := json.Marshal(userPayload)
	r.NoError(err)

	bucketID := entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
		User:        migrationAlias,
		FromStorage: migrationSource,
		ToStorage:   migrationDestination,
		FromBucket:  migrationSourceBucket,
		ToBucket:    "destination-bucket",
	})

	bucketPayload := &tasks.MigrateBucketListObjectsPayload{Bucket: migrationSourceBucket}
	bucketPayload.SetReplicationID(bucketID, migrationGeneration)
	bucketJSON, err := json.Marshal(bucketPayload)
	r.NoError(err)

	acquireBoth := func(ctx context.Context, s *svc) error {
		_, _, err := s.getClients(ctx, migrationAlias, migrationSource, migrationDestination)
		return err
	}

	operations := []migrationClientOperation{
		{
			name:      "userListing",
			failsAt:   migrationSource,
			wantCalls: []string{migrationSource},
			run: func(ctx context.Context, s *svc) error {
				return s.HandleMigrationS3User(ctx, asynq.NewTask("user-list", userJSON))
			},
		},
		{
			name:      "bucketObjectListing",
			failsAt:   migrationSource,
			wantCalls: []string{migrationSource},
			run: func(ctx context.Context, s *svc) error {
				return s.HandleMigrationBucketListObj(ctx, asynq.NewTask("bucket-list", bucketJSON), copy.Options{})
			},
		},
		{
			name:      "sharedSource",
			failsAt:   migrationSource,
			wantCalls: []string{migrationSource},
			run:       acquireBoth,
		},
		{
			name:    "sharedDestination",
			failsAt: migrationDestination,
			wantCalls: []string{
				migrationSource,
				migrationDestination,
			},
			run: acquireBoth,
		},
	}

	failures := []migrationClientFailure{
		{
			name: "unavailable",
			err:  dom.ErrCredentialsUnavailable,
		},
		{
			name: "unreachableStorage",
			err:  dom.ErrStorageUnavailable,
		},
		{
			name: "canceled",
			err:  context.Canceled,
		},
		{
			name: "deadline",
			err:  context.DeadlineExceeded,
		},
		{
			name:      "invalidClientSettings",
			err:       dom.ErrInvalidStorageConfig,
			skipRetry: true,
		},
		{
			name:      "unknownLegacyUser",
			err:       dom.ErrNotFound,
			skipRetry: true,
		},
	}

	for _, op := range operations {
		for _, failure := range failures {
			t.Run(path.Join(op.name, failure.name), func(t *testing.T) {
				r := require.New(t)

				registry := &recordingS3Clients{
					t:       t,
					alias:   migrationAlias,
					failsAt: op.failsAt,
					err:     failure.err,
				}
				handler := &svc{
					limit:   ratelimit.New(nil, nil),
					clients: registry,
				}

				t.Logf("Run the migration with client acquisition failing at the %s storage", op.failsAt)
				err := op.run(t.Context(), handler)

				t.Log("Verify client acquisition order, the original error and the queue retry decision")
				r.ErrorIs(err, failure.err)
				r.Equal(op.wantCalls, registry.calls, "client acquisition stops at the failed storage")

				if failure.skipRetry {
					r.ErrorIs(err, asynq.SkipRetry)
				} else {
					r.NotErrorIs(err, asynq.SkipRetry, "the migration must remain retryable")
				}
			})
		}
	}
}

func TestVersionedMigrationPreservesDestinationOnSourceLookupFailure(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	features.Set(&features.Config{Versioning: true})
	t.Cleanup(func() { features.Set(nil) })

	id := aclReplication()
	policy, ok := id.AsBucketID()
	r.True(ok)
	object := entity.NewVersionedObjectID(id, policy.FromBucket, aclObject)

	clock := miniredis.RunT(t)
	source := s3mem.New()
	objects := gofakes3.New(source).Server()
	var nextHead atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		version := req.URL.Query().Get("versionId")
		if req.Method == http.MethodHead && version != "" {
			switch nextHead.Swap(0) {
			case denySourceHead:
				w.WriteHeader(http.StatusForbidden)
				return
			case expireDestinationLock:
				clock.FastForward(time.Minute)
			case removeSourceVersion:
				_, err := source.DeleteObjectVersion(policy.FromBucket, object.Name, gofakes3.VersionID(version))
				if err != nil {
					t.Errorf("unable to remove source version: %v", err)
				}
			}
		}
		objects.ServeHTTP(w, req)
	})
	transfer := aclTransfer{
		source:      newACLEndpoint(t, "", handler),
		destination: newACLEndpoint(t, "", gofakes3.New(s3mem.New()).Server()),
	}
	transfer.connect(t, aclSigningKey, nil)
	from, err := transfer.registry.AsS3(ctx, policy.FromStorage, policy.User)
	r.NoError(err)
	to, err := transfer.registry.AsS3(ctx, policy.ToStorage, policy.User)
	r.NoError(err)

	t.Log("List two source versions while the destination is empty")
	for bucket, client := range map[string]s3client.Client{
		policy.FromBucket: from,
		policy.ToBucket:   to,
	} {
		r.NoError(client.S3().MakeBucket(ctx, bucket, minio.MakeBucketOptions{}))
		r.NoError(client.S3().EnableVersioning(ctx, bucket))
	}
	put := func(client s3client.Client, bucket, body string) minio.UploadInfo {
		t.Helper()
		data := strings.NewReader(body)
		info, err := client.S3().PutObject(ctx, bucket, object.Name, data, data.Size(), minio.PutObjectOptions{})
		r.NoError(err)
		r.NotEmpty(info.VersionID)
		r.NotEmpty(info.ETag)
		return info
	}
	first := put(from, policy.FromBucket, "first")
	second := put(from, policy.FromBucket, "second")

	registry := &recordingS3Clients{
		Clients: transfer.registry,
		t:       t,
		alias:   policy.User,
	}
	copier := copy.NewS3CopySvc(1, transfer.creds, registry, metrics.NewS3Service(false), nil, "")
	client := redis.NewClient(&redis.Options{Addr: clock.Addr()})
	t.Cleanup(func() { r.NoError(client.Close()) })
	versions := store.NewObjectVersionInfoStore(client)
	migration := NewVersionedMigrationSvc(copier, versions, store.NewObjectLocker(client, 0))
	r.NoError(migration.ListVersions(ctx, object, policy))

	t.Log("The source account is missing when the copy starts")
	registry.failsAt = policy.FromStorage
	registry.err = dom.ErrNotFound
	r.ErrorIs(migration.MigrateVersions(ctx, policy, object), dom.ErrNotFound)

	original := put(to, policy.ToBucket, "original")
	onlyVersion := func(client s3client.Client, bucket string) minio.ObjectInfo {
		t.Helper()
		list := minio.ListObjectsOptions{
			Recursive:    true,
			WithVersions: true,
		}
		rows := slices.Collect(client.S3().ListObjectsIter(ctx, bucket, list))
		r.Len(rows, 1)
		r.NoError(rows[0].Err)
		r.NotEmpty(rows[0].ETag)
		return rows[0]
	}
	requirePending := func() {
		t.Helper()
		r.Equal(original.VersionID, onlyVersion(to, policy.ToBucket).VersionID)
		pending, err := versions.GetAll(ctx, object)
		r.NoError(err)
		r.Len(pending, 2)
		r.ElementsMatch([]string{
			first.VersionID,
			second.VersionID,
		}, []string{
			pending[0].Version,
			pending[1].Version,
		})
	}
	requirePending()

	t.Log("The source credentials are unavailable when relisting before replacement")
	registry.err = dom.ErrCredentialsUnavailable
	r.ErrorIs(migration.MigrateVersions(ctx, policy, object), dom.ErrCredentialsUnavailable)
	requirePending()
	registry.failsAt = ""

	t.Log("Reject HEAD for the requested source version")
	nextHead.Store(denySourceHead)
	var denied minio.ErrorResponse
	r.ErrorAs(migration.MigrateVersions(ctx, policy, object), &denied)
	r.Equal(http.StatusForbidden, denied.StatusCode)
	requirePending()

	t.Log("Expire the destination lock during the source HEAD")
	nextHead.Store(expireDestinationLock)
	var busy *dom.ErrRateLimitExceeded
	r.ErrorAs(migration.MigrateVersions(ctx, policy, object), &busy)
	requirePending()

	t.Log("Remove the first requested version during the retry and copy the survivor")
	nextHead.Store(removeSourceVersion)
	r.NoError(migration.MigrateVersions(ctx, policy, object))
	r.Equal(onlyVersion(from, policy.FromBucket).ETag, onlyVersion(to, policy.ToBucket).ETag)
	pending, err := versions.GetAll(ctx, object)
	r.NoError(err)
	r.Empty(pending)
}

type recordingS3Clients struct {
	objstore.Clients
	t          *testing.T
	alias      string
	failsAt    string
	err        error
	calls      []string
	commonOnly bool
}

func (registry *recordingS3Clients) AsS3(ctx context.Context, storage, user string) (s3client.Client, error) {
	registry.t.Helper()
	if registry.commonOnly {
		registry.t.Errorf("unexpected S3 lookup for storage %q", storage)
	}
	if err := registry.record(storage, user); err != nil || registry.Clients == nil {
		return nil, err
	}
	return registry.Clients.AsS3(ctx, storage, user)
}

func (registry *recordingS3Clients) AsCommon(ctx context.Context, storage, user string) (objstore.Common, error) {
	registry.t.Helper()
	if err := registry.record(storage, user); err != nil || registry.Clients == nil {
		return nil, err
	}
	return registry.Clients.AsCommon(ctx, storage, user)
}

func (registry *recordingS3Clients) record(storage, user string) error {
	registry.t.Helper()
	if user != registry.alias {
		registry.t.Errorf("unexpected S3 user for storage %q", storage)
	}

	registry.calls = append(registry.calls, storage)
	if storage == registry.failsAt {
		return fmt.Errorf("unable to acquire S3 client for %q: %w", storage, registry.err)
	}
	return nil
}
