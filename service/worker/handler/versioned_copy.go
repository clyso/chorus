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

// Initial migration and diff repair each keep a pending list of source
// versions. Both workers copy the list oldest first and resume after the
// last version recorded at the destination.

package handler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/service/worker/copy"
)

const CMaxBufferedMoveObjectVersions = 100

func checkVersionCopyLimits(ctx context.Context, limit ratelimit.RPM, replicationID entity.BucketReplicationPolicy) error {
	logger := zerolog.Ctx(ctx)
	// check rate limit before proceeding the task to avoid rollback in the middle of the operation
	if err := limit.StorReq(ctx, replicationID.FromStorage); err != nil {
		logger.Debug().Err(err).Str(log.Storage, replicationID.FromStorage).Msg("rate limit error")
		return err
	}
	if err := limit.StorReq(ctx, replicationID.ToStorage); err != nil {
		logger.Debug().Err(err).Str(log.Storage, replicationID.ToStorage).Msg("rate limit error")
		return err
	}

	return nil
}

func listVersions[ID any](ctx context.Context, copier copy.CopySvc, replicationID entity.BucketReplicationPolicy, objectID entity.VersionedObjectID,
	tx *store.RedisExecutor, versions *store.RedisIDKeyList[ID, entity.ObjectVersionInfo], key ID) error {
	// An invalid list key queues no Redis commands, so the transaction alone cannot report it.
	if err := objectID.ReplicationID.Validate(); err != nil {
		return fmt.Errorf("invalid replication ID: %w", err)
	}

	fromFile := copy.NewFile(replicationID.FromStorage, objectID.Bucket, objectID.Name)
	versionInfoList, err := copier.GetVersionInfo(ctx, replicationID.User, fromFile)
	if err != nil {
		return fmt.Errorf("unable to get version info: %w", err)
	}

	// Replace the list: it is still stored if the object was listed before and its versions were not copied yet.
	_ = versions.DropOp(ctx, key)
	if len(versionInfoList) > 0 {
		_ = versions.AddLeftOp(ctx, key, versionInfoList...)
	}
	if err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("unable to store version info list: %w", err)
	}

	return nil
}

func copyVersions[ID any](ctx context.Context, copier copy.CopySvc, locker *store.ObjectLocker, replicationID entity.BucketReplicationPolicy,
	objectID entity.VersionedObjectID, versions *store.RedisIDKeyList[ID, entity.ObjectVersionInfo], key ID) error {
	toFile := copy.NewFile(replicationID.ToStorage, replicationID.ToBucket, objectID.Name)

	var destinationIsEmpty bool
	var shouldClearDestination bool
	migratedObjectVersionInfo, err := copier.GetLastMigratedVersionInfo(ctx, replicationID.User, toFile)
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
			versionIdx, err := versions.Find(ctx, key, migratedObjectVersionInfo)
			if errors.Is(err, dom.ErrNotFound) {
				shouldClearDestination = true
			} else if err != nil {
				return fmt.Errorf("unable to get object version index: %w", err)
			}

			firstVersionToMigrateIdx = uint64(versionIdx) + 1
		}
	}

	if shouldClearDestination {
		if err := copier.ClearDestination(ctx, replicationID.User, toFile, true); err != nil {
			return fmt.Errorf("unable to delete destination object: %w", err)
		}
	}

	// Not providing version to lock id, since migration should be performed in particular order
	objectLockID := entity.NewObjectLockID(replicationID.ToStorage, replicationID.ToBucket, objectID.Name)
	lock, err := locker.Lock(ctx, objectLockID)
	if err != nil {
		return fmt.Errorf("unable to acquire object lock: %w", err)
	}
	defer lock.Release(ctx)

	pager := store.NewPager(firstVersionToMigrateIdx, CMaxBufferedMoveObjectVersions)
	for {
		objectVersionInfoList, err := versions.GetPage(ctx, key, pager)
		if err != nil {
			return fmt.Errorf("unable to get object version info list: %w", err)
		}

		for _, info := range objectVersionInfoList {
			fromFile := copy.NewVersionedFile(replicationID.FromStorage, replicationID.FromBucket, objectID.Name, info.Version)
			toFile := copy.NewVersionedFile(replicationID.ToStorage, replicationID.ToBucket, objectID.Name, info.Version)

			if err = lock.Do(ctx, time.Second*2, func() error {
				return copier.CopyObject(ctx, objectID.ReplicationID, fromFile, toFile, copy.ResumeVerified)
			}); err != nil {
				if errors.Is(err, dom.ErrNotFound) {
					zerolog.Ctx(ctx).Info().Str(log.ObjectVer, info.Version).Msg("skip object version copy: version missing in source")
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

	if _, err := versions.Drop(ctx, key); err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("unable to drop object version list")
	}

	return nil
}
