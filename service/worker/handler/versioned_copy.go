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

	xctx "github.com/clyso/chorus/pkg/ctx"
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

// resumePoint returns the index of the version after the last copied one, and whether the destination has another history.
// The last copied version is the one that is recorded at the destination or, with byContent, the last one with the same content on both sides.
func resumePoint[ID any](ctx context.Context, copier copy.CopySvc, replicationID entity.BucketReplicationPolicy, objectName string,
	versions *store.RedisIDKeyList[ID, entity.ObjectVersionInfo], key ID, byContent bool) (first uint64, isDifferent bool, err error) {
	fromFile := copy.NewFile(replicationID.FromStorage, replicationID.FromBucket, objectName)
	toFile := copy.NewFile(replicationID.ToStorage, replicationID.ToBucket, objectName)
	var lastCopied entity.ObjectVersionInfo
	if byContent {
		lastCopied, err = copier.MatchVersions(ctx, replicationID.User, fromFile, toFile)
	} else {
		lastCopied, err = copier.GetLastMigratedVersionInfo(ctx, replicationID.User, toFile)
	}
	switch {
	case errors.Is(err, dom.ErrNotFound):
		return 0, false, nil
	case errors.Is(err, dom.ErrInvalidArg):
		return 0, true, nil
	case err != nil:
		return 0, false, fmt.Errorf("unable to get migrated object version info: %w", err)
	}
	if lastCopied.Version == "" {
		return 0, true, nil
	}
	versionIdx, err := versions.Find(ctx, key, lastCopied)
	if errors.Is(err, dom.ErrNotFound) {
		return 0, true, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("unable to get object version index: %w", err)
	}
	return uint64(versionIdx) + 1, false, nil
}

// prepareDestination returns the index of the first version to copy after it cleared a destination with another history.
// The caller must hold the object lock. See resumePoint for byContent.
func prepareDestination[ID any](ctx context.Context, copier copy.CopySvc, replicationID entity.BucketReplicationPolicy, objectName string,
	versions *store.RedisIDKeyList[ID, entity.ObjectVersionInfo], key ID, byContent bool) (uint64, error) {
	first, isDifferent, err := resumePoint(ctx, copier, replicationID, objectName, versions, key, byContent)
	if err != nil || !isDifferent {
		return first, err
	}
	return 0, clearDestination(ctx, copier, replicationID, objectName)
}

func clearDestination(ctx context.Context, copier copy.CopySvc, replicationID entity.BucketReplicationPolicy, objectName string) error {
	zerolog.Ctx(ctx).Info().Msg("copying all object versions again: the destination has a different history")
	toFile := copy.NewFile(replicationID.ToStorage, replicationID.ToBucket, objectName)
	if err := copier.ClearDestination(ctx, replicationID.User, toFile, true); err != nil {
		return fmt.Errorf("unable to delete destination object: %w", err)
	}
	return nil
}

func lockVersions(ctx context.Context, locker *store.ObjectLocker, replicationID entity.BucketReplicationPolicy, objectName string) (*store.Lock, error) {
	// Not providing version to lock id, since migration should be performed in particular order
	lock, err := locker.Lock(ctx, entity.NewObjectLockID(replicationID.ToStorage, replicationID.ToBucket, objectName))
	if err != nil {
		return nil, fmt.Errorf("unable to acquire object lock: %w", err)
	}
	return lock, nil
}

func copyVersions[ID any](ctx context.Context, copier copy.CopySvc, locker *store.ObjectLocker, replicationID entity.BucketReplicationPolicy,
	objectID entity.VersionedObjectID, versions *store.RedisIDKeyList[ID, entity.ObjectVersionInfo], key ID) error {
	ctx = log.WithObjName(ctx, objectID.Name)
	lock, err := lockVersions(ctx, locker, replicationID, objectID.Name)
	if err != nil {
		return err
	}
	defer lock.Release(ctx)

	byContent := xctx.GetReplicationMode(ctx) == entity.ModeRestore
	var first uint64
	err = lock.Do(ctx, time.Second*2, func() (err error) {
		first, err = prepareDestination(ctx, copier, replicationID, objectID.Name, versions, key, byContent)
		return err
	})
	if err != nil {
		return err
	}
	return copyVersionsFrom(ctx, copier, lock, replicationID, objectID, versions, key, first)
}

func copyVersionsFrom[ID any](ctx context.Context, copier copy.CopySvc, lock *store.Lock, replicationID entity.BucketReplicationPolicy,
	objectID entity.VersionedObjectID, versions *store.RedisIDKeyList[ID, entity.ObjectVersionInfo], key ID, first uint64) error {
	pager := store.NewPager(first, CMaxBufferedMoveObjectVersions)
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
