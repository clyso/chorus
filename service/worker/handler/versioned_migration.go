// Copyright 2025 Clyso GmbH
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

	"github.com/hibiken/asynq"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

func (s *svc) HandleObjectVersionList(ctx context.Context, t *asynq.Task) error {
	var listVersionsPayload tasks.ListObjectVersionsPayload
	if err := json.Unmarshal(t.Payload(), &listVersionsPayload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	user := listVersionsPayload.ID.User()
	fromBucket, toBucket := listVersionsPayload.ID.FromToBuckets(listVersionsPayload.Bucket)

	objectVersionID := entity.NewVersionedObjectID(listVersionsPayload.ID, fromBucket, listVersionsPayload.Prefix)
	replicationID := entity.NewBucketReplicationPolicy(user, listVersionsPayload.ID.FromStorage(), fromBucket, listVersionsPayload.ID.ToStorage(), toBucket)

	if err := s.versionedSvc.ListVersions(ctx, objectVersionID, replicationID); err != nil {
		return fmt.Errorf("unable to list object versions: %w", err)
	}

	migratePayload := tasks.MigrateVersionedObjectPayload(listVersionsPayload)
	err := s.queueSvc.EnqueueTask(ctx, migratePayload)
	if err != nil {
		return fmt.Errorf("migration bucket list obj: unable to enqueue copy obj task: %w", err)
	}

	return nil
}

func (s *svc) HandleVersionedObjectMigration(ctx context.Context, t *asynq.Task) error {
	var migratePayload tasks.MigrateVersionedObjectPayload
	if err := json.Unmarshal(t.Payload(), &migratePayload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}
	ctx = log.WithBucket(ctx, migratePayload.Bucket)
	ctx = log.WithUser(ctx, migratePayload.ID.User())
	user := migratePayload.ID.User()
	fromBucket, toBucket := migratePayload.ID.FromToBuckets(migratePayload.Bucket)
	objectVersionID := entity.NewVersionedObjectID(migratePayload.ID, fromBucket, migratePayload.Prefix)
	replicationID := entity.NewBucketReplicationPolicy(user, migratePayload.ID.FromStorage(), fromBucket, migratePayload.ID.ToStorage(), toBucket)

	if err := checkVersionCopyLimits(ctx, s.limit, replicationID); err != nil {
		return err
	}

	if err := s.versionedSvc.MigrateVersions(ctx, replicationID, objectVersionID); err != nil {
		if copy.IsNonRetryableErr(err) {
			return fmt.Errorf("unable to migrate object version: %w: %w", err, asynq.SkipRetry)
		}
		return fmt.Errorf("unable to migrate object version: %w", err)
	}

	return nil
}

type VersionedMigrationSvc struct {
	copySvc                copy.CopySvc
	objectVersionInfoStore *store.ObjectVersionInfoStore
	objectLocker           *store.ObjectLocker
}

func NewVersionedMigrationSvc(copySvc copy.CopySvc,
	objectVersionInfoStore *store.ObjectVersionInfoStore, objectLocker *store.ObjectLocker) *VersionedMigrationSvc {
	return &VersionedMigrationSvc{
		copySvc:                copySvc,
		objectVersionInfoStore: objectVersionInfoStore,
		objectLocker:           objectLocker,
	}
}

func (r *VersionedMigrationSvc) ListVersions(ctx context.Context, objectID entity.VersionedObjectID, replicationID entity.BucketReplicationPolicy) error {
	tx := r.objectVersionInfoStore.TxExecutor()
	inTx := r.objectVersionInfoStore.WithExecutor(tx)
	return listVersions(ctx, r.copySvc, replicationID, objectID, tx, &inTx.RedisIDKeyList, objectID)
}

func (r *VersionedMigrationSvc) MigrateVersions(ctx context.Context, replicationID entity.BucketReplicationPolicy, objectID entity.VersionedObjectID) error {
	return copyVersions(ctx, r.copySvc, r.objectLocker, replicationID, objectID, &r.objectVersionInfoStore.RedisIDKeyList, objectID)
}
