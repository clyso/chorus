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

	"github.com/hibiken/asynq"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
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

	id := direction(ctx, listVersionsPayload.ID)
	user := id.User()
	fromBucket, toBucket := id.FromToBuckets(listVersionsPayload.Bucket)

	objectVersionID := entity.NewVersionedObjectID(listVersionsPayload.ID, fromBucket, listVersionsPayload.Prefix)
	replicationID := entity.NewBucketReplicationPolicy(user, id.FromStorage(), fromBucket, id.ToStorage(), toBucket)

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
	id := direction(ctx, migratePayload.ID)
	user := id.User()
	fromBucket, toBucket := id.FromToBuckets(migratePayload.Bucket)
	objectVersionID := entity.NewVersionedObjectID(migratePayload.ID, fromBucket, migratePayload.Prefix)
	replicationID := entity.NewBucketReplicationPolicy(user, id.FromStorage(), fromBucket, id.ToStorage(), toBucket)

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
	ctx = log.WithObjName(ctx, objectID.Name)
	lock, err := lockVersions(ctx, r.objectLocker, replicationID, objectID.Name)
	if err != nil {
		return err
	}
	defer lock.Release(ctx)

	versions := &r.objectVersionInfoStore.RedisIDKeyList
	var resume versionResume
	var pending bool
	err = lock.Do(ctx, objectLockRefreshInterval, func() error {
		// A completed copy can be redelivered after its version list has been removed.
		var err error
		pending, err = r.hasPendingVersions(ctx, objectID)
		if err != nil || !pending {
			return err
		}

		mode := xctx.GetReplicationMode(ctx)
		if mode == entity.ModeBackup {
			resume, err = r.backupResumePoint(ctx, replicationID, objectID, false)
		} else {
			resume, err = resumePoint(ctx, r.copySvc, replicationID, objectID.Name, versions, objectID, mode == entity.ModeRestore)
		}
		if err != nil || mode == entity.ModeRestore {
			return err
		}
		if resume.replace {
			// An event can copy a newer version between the listing and this attempt.
			if err := r.ListVersions(ctx, objectID, replicationID); err != nil {
				return err
			}
			pending, err = r.hasPendingVersions(ctx, objectID)
			if err != nil || !pending {
				return err
			}
		}
		if mode == entity.ModeBackup {
			resume, err = r.prepareBackup(ctx, replicationID, objectID, resume)
		}
		return err
	})
	if err != nil || !pending {
		return err
	}
	return copyVersionsFrom(ctx, r.copySvc, lock, replicationID, objectID, versions, objectID, resume)
}

func (r *VersionedMigrationSvc) hasPendingVersions(ctx context.Context, objectID entity.VersionedObjectID) (bool, error) {
	_, err := r.objectVersionInfoStore.GetLeft(ctx, objectID)
	if errors.Is(err, dom.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("unable to check pending object versions: %w", err)
	}
	return true, nil
}

// A backup can have versions copied by events or before a restore.
func (r *VersionedMigrationSvc) prepareBackup(ctx context.Context, replicationID entity.BucketReplicationPolicy,
	objectID entity.VersionedObjectID, resume versionResume) (versionResume, error) {
	if resume.replace {
		var err error
		resume, err = r.backupResumePoint(ctx, replicationID, objectID, false)
		if err != nil {
			return versionResume{}, err
		}
	}
	if !resume.replace {
		if resume.first == 0 {
			return resume, nil
		}
		_, err := r.objectVersionInfoStore.GetOne(ctx, objectID, resume.first)
		if errors.Is(err, dom.ErrNotFound) {
			return resume, nil
		}
		if err != nil {
			return versionResume{}, fmt.Errorf("unable to get next object version: %w", err)
		}
	}
	versioned, err := r.copySvc.IsBucketVersioned(ctx, replicationID.User, copy.NewBucket(replicationID.ToStorage, replicationID.ToBucket))
	if err != nil {
		return versionResume{}, fmt.Errorf("unable to get backup bucket versioning: %w", err)
	}
	if !resume.replace && versioned {
		return resume, nil
	}
	// a restore can create the same versions with new IDs
	byContent, err := r.backupResumePoint(ctx, replicationID, objectID, true)
	if err != nil {
		return versionResume{}, err
	}
	if !byContent.replace {
		return byContent, nil
	}
	// Without versioning, the copy overwrites the only version.
	resume.replace = versioned
	return resume, nil
}

// backupResumePoint also reports a different history if the backup misses older versions.
func (r *VersionedMigrationSvc) backupResumePoint(ctx context.Context, replicationID entity.BucketReplicationPolicy, objectID entity.VersionedObjectID,
	byContent bool) (versionResume, error) {
	resume, err := resumePoint(ctx, r.copySvc, replicationID, objectID.Name, &r.objectVersionInfoStore.RedisIDKeyList, objectID, byContent)
	// nothing is older than the first version
	if err != nil || resume.replace || resume.first <= 1 {
		return resume, err
	}
	backup := copy.NewFile(replicationID.ToStorage, replicationID.ToBucket, objectID.Name)
	incomplete, err := missesOlderVersions(ctx, r.copySvc, replicationID.User, backup, resume.first)
	if err != nil || incomplete {
		return versionResume{replace: incomplete}, err
	}
	return resume, nil
}

// Events copy only the current version, so a backup can miss older ones.
func missesOlderVersions(ctx context.Context, copier copy.CopySvc, user string, backup copy.File, sourceVersions uint64) (bool, error) {
	versions, listErr := copier.GetVersionInfo(ctx, user, backup)
	if listErr == nil && uint64(len(versions)) >= sourceVersions {
		return false, nil
	}
	// a bucket without enabled versioning cannot keep older versions, and its storage may not support the listing
	versioned, err := copier.IsBucketVersioned(ctx, user, copy.NewBucket(backup.Storage, backup.Bucket))
	if err != nil {
		return false, fmt.Errorf("unable to get backup bucket versioning: %w", err)
	}
	if versioned && listErr != nil {
		return false, fmt.Errorf("unable to get backup versions: %w", listErr)
	}
	return versioned, nil
}
