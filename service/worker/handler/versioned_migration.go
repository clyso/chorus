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
	"errors"
	"fmt"
	"time"

	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

const (
	CMaxBufferedMoveObjectVersions = 100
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
		return fmt.Errorf("unable to list obejct versions: %w", err)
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
	logger := zerolog.Ctx(ctx)
	// check rate limit before proceeding the task to avoid rollback in the middle of the operation
	if err := s.limit.StorReq(ctx, migratePayload.ID.FromStorage()); err != nil {
		logger.Debug().Err(err).Str(log.Storage, migratePayload.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.limit.StorReq(ctx, migratePayload.ID.ToStorage()); err != nil {
		logger.Debug().Err(err).Str(log.Storage, migratePayload.ID.ToStorage()).Msg("rate limit error")
		return err
	}

	user := migratePayload.ID.User()
	fromBucket, toBucket := migratePayload.ID.FromToBuckets(migratePayload.Bucket)
	objectVersionID := entity.NewVersionedObjectID(migratePayload.ID, fromBucket, migratePayload.Prefix)
	replicationID := entity.NewBucketReplicationPolicy(user, migratePayload.ID.FromStorage(), fromBucket, migratePayload.ID.ToStorage(), toBucket)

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
	// An invalid list key queues no Redis commands, so the transaction alone cannot report it.
	if err := objectID.ReplicationID.Validate(); err != nil {
		return fmt.Errorf("invalid replication ID: %w", err)
	}

	toFile := copy.NewFile(replicationID.FromStorage, objectID.Bucket, objectID.Name)
	versionInfoList, err := r.copySvc.GetVersionInfo(ctx, replicationID.User, toFile)
	if err != nil {
		return fmt.Errorf("unable to get version info: %w", err)
	}

	// Replace the list: it is still stored if the object was listed before and its versions were not copied yet.
	tx := r.objectVersionInfoStore.TxExecutor()
	inTx := r.objectVersionInfoStore.WithExecutor(tx)
	_ = inTx.DropOp(ctx, objectID)
	if len(versionInfoList) > 0 {
		_ = inTx.AddLeftOp(ctx, objectID, versionInfoList...)
	}
	if err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("unable to store version info list: %w", err)
	}

	return nil
}

func (r *VersionedMigrationSvc) MigrateVersions(ctx context.Context, replicationID entity.BucketReplicationPolicy, versionedObjectID entity.VersionedObjectID) error {
	toFile := copy.File{
		Storage: replicationID.ToStorage,
		Bucket:  replicationID.ToBucket,
		Name:    versionedObjectID.Name,
	}

	var destinationIsEmpty bool
	var shouldClearDestination bool
	migratedObjectVersionInfo, err := r.copySvc.GetLastMigratedVersionInfo(ctx, replicationID.User, toFile)
	switch {
	case errors.Is(err, dom.ErrNotFound):
		destinationIsEmpty = true
	case errors.Is(err, dom.ErrInvalidArg):
		shouldClearDestination = true
	case err != nil:
		return fmt.Errorf("unable to get migrated object version info: %w", err)
	}

	firstVersionToMigrateIdx := uint64(0)
	if !destinationIsEmpty {
		if migratedObjectVersionInfo.Version == "" {
			shouldClearDestination = true
		} else {
			versionIdx, err := r.objectVersionInfoStore.Find(ctx, versionedObjectID, migratedObjectVersionInfo)
			if errors.Is(err, dom.ErrNotFound) {
				shouldClearDestination = true
			} else if err != nil {
				return fmt.Errorf("unable to get object version index: %w", err)
			}

			firstVersionToMigrateIdx = uint64(versionIdx) + 1
		}
	}

	if shouldClearDestination {
		if err := r.copySvc.ClearDestination(ctx, replicationID.User, toFile, true); err != nil {
			return fmt.Errorf("unable to delete destination object: %w", err)
		}
	}

	// Not providing version to lock id, since migration should be performed in particular order
	objectLockID := entity.NewObjectLockID(replicationID.ToStorage, replicationID.ToBucket, versionedObjectID.Name)
	lock, err := r.objectLocker.Lock(ctx, objectLockID)
	if err != nil {
		return fmt.Errorf("unable to acquire object lock: %w", err)
	}
	defer lock.Release(ctx)

	pager := store.NewPager(firstVersionToMigrateIdx, CMaxBufferedMoveObjectVersions)
	for {
		objectVersionInfoList, err := r.objectVersionInfoStore.GetPage(ctx, versionedObjectID, pager)
		if err != nil {
			return fmt.Errorf("unable to get object version info list: %w", err)
		}

		for _, info := range objectVersionInfoList {
			fromFile := copy.NewVersionedFile(replicationID.FromStorage, replicationID.FromBucket, versionedObjectID.Name, info.Version)
			toFile := copy.NewVersionedFile(replicationID.ToStorage, replicationID.ToBucket, versionedObjectID.Name, info.Version)

			if err = lock.Do(ctx, time.Second*2, func() error {
				return r.copySvc.CopyObject(ctx, versionedObjectID.ReplicationID, fromFile, toFile, copy.ResumeVerified)
			}); err != nil {
				if errors.Is(err, dom.ErrNotFound) {
					zerolog.Ctx(ctx).Warn().Str(log.ObjectVer, info.Version).Msg("versioned migration: skip object version copy: version missing in source")
					continue
				}
				return fmt.Errorf("unable to copy object: %w", err)
			}
		}

		if len(objectVersionInfoList) < CMaxBufferedMoveObjectVersions {
			break
		}

		pager.From += CMaxBufferedMoveObjectVersions
	}

	if _, err := r.objectVersionInfoStore.Drop(ctx, versionedObjectID); err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("unable to drop object version list")
	}

	return nil
}
