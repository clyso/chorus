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
	"path"
	"testing"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/s3client"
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
