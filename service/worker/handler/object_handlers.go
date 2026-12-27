/*
 * Copyright © 2024 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

const objectLockRefreshInterval = 2 * time.Second

// Events and scans track versions by source name. Copies, deletes, tags
// and ACL updates share a lock on the actual destination name.
func (s *svc) withObjectLock(ctx context.Context, id entity.UniversalReplicationID, object dom.Object, opts copy.Options, work func(copy.Options) error) error {
	fromBucket, toBucket := id.FromToBuckets(object.Bucket)
	opts.Target = &copy.ObjectTarget{Name: object.Name}
	if enc := opts.Encryption; enc != nil && enc.NeedsTarget(object.Name) {
		storage := id.ToStorage()
		bucket := toBucket
		if enc.Decrypting() {
			storage = id.FromStorage()
			bucket = fromBucket
		}

		encryptedClient, err := s.clients.AsCommon(ctx, storage, id.User())
		if err != nil {
			return applyS3ClientRetryPolicy(err)
		}
		target, err := enc.PrepareTarget(ctx, encryptedClient, bucket, object.Name)
		if errors.Is(err, dom.ErrNotFound) && enc.Decrypting() {
			return nil
		}
		if err != nil {
			return encryptedBucketError(err)
		}
		defer target.Close()
		opts.Target = target
	}

	key := entity.NewVersionedObjectLockID(id.ToStorage(), toBucket, opts.Target.Name, object.Version)
	lock, err := s.objectLocker.Lock(ctx, key)
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return lock.Do(ctx, objectLockRefreshInterval, func() error {
		return work(opts)
	})
}

func applyCopyRetryPolicy(err error) error {
	if copy.IsNonRetryableErr(err) {
		return fmt.Errorf("%w: %w", err, asynq.SkipRetry)
	}
	return err
}

func encryptedBucketError(err error) error {
	if errors.Is(err, dom.ErrInvalidArg) {
		return fmt.Errorf("invalid encrypted bucket: %w: %w", err, asynq.SkipRetry)
	}
	return err
}

func (s *svc) HandleObjectSync(ctx context.Context, t *asynq.Task, opts copy.Options) (err error) {
	var p tasks.ObjectSyncPayload
	if err = json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("ObjectSyncPayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	ctx = log.WithBucket(ctx, p.Object.Bucket)
	ctx = log.WithObjName(ctx, p.Object.Name)
	ctx = log.WithUser(ctx, p.ID.User())
	if s.skipBackupPrefix(ctx, p.Object.Name) {
		return nil
	}
	logger := zerolog.Ctx(ctx)
	fromBucket, toBucket := p.ID.FromToBuckets(p.Object.Bucket)

	// acquire rate limits for source and destination storage before proceeding
	if err := s.rateLimit(ctx, p.ID.FromStorage(), s3.HeadObject, s3.GetObject, s3.GetObjectAcl); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, p.ID.ToStorage(), s3.HeadObject, s3.PutObject, s3.PutObjectAcl); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.ToStorage()).Msg("rate limit error")
		return err
	}

	return s.withObjectLock(ctx, p.ID, p.Object, opts, func(opts copy.Options) error {
		versions, err := s.versionSvc.GetObj(ctx, p.ID, p.Object)
		if err != nil {
			return err
		}
		// A scan can mark a previously listed body pending after a DELETE.
		// Confirm that event against the source even if the counter is present.
		enc := opts.Encryption
		if versions.IsEmpty() || (p.Deleted && enc != nil) {
			// An earlier PUT can run after a DELETE cleared the counters.
			if enc != nil && enc.Decrypting() {
				return nil
			}
			return s.objectDelete(ctx, p, opts)
		}

		fromVer := versions.From
		toVer := versions.To
		if fromVer <= toVer {
			logger.Info().Int("from_ver", fromVer).Int("to_ver", toVer).Msg("object sync: identical from/to obj version: skip copy")
			return nil
		}

		if p.Object.Version != "" {
			// tasks of other versions of the object can copy it at the same time
			opts.Resume = copy.ResumeNever
		}

		from := copy.NewFile(p.ID.FromStorage(), fromBucket, p.Object.Name)
		to := copy.NewFile(p.ID.ToStorage(), toBucket, opts.Target.Name)
		err = s.copySvc.CopyObjectWithOptions(ctx, p.ID, from, to, opts)
		if err != nil {
			if errors.Is(err, dom.ErrNotFound) {
				logger.Info().Msg("object sync: skip object sync: object missing in source")
				return nil
			}
			return applyCopyRetryPolicy(err)
		}
		logger.Info().Msg("object sync: done")

		if fromVer != 0 {
			destination := meta.Destination{
				Storage: p.ID.ToStorage(),
				Bucket:  toBucket,
			}
			return s.versionSvc.UpdateIfGreater(ctx, p.ID, p.Object, destination, fromVer)
		}

		return nil
	})
}

// A Proxy PUT can enqueue separate tag and ACL tasks. Under the object
// lock, leave both to CopyObject while the new body is pending. A failed
// transfer must not apply its permissions or tags to the previous object.
func (s *svc) pendingEncryptedCopy(ctx context.Context, id entity.UniversalReplicationID, object dom.Object, opts copy.Options) (bool, error) {
	if opts.Encryption == nil {
		return false, nil
	}
	versions, err := s.versionSvc.GetObj(ctx, id, object)
	if err != nil {
		return false, err
	}
	if versions.IsEmpty() || versions.From != versions.To {
		return true, nil
	}
	err = opts.Target.CheckSource(ctx)
	if errors.Is(err, dom.ErrNotFound) {
		return true, nil
	}
	return false, err
}

func (s *svc) objectClients(ctx context.Context, id entity.UniversalReplicationID) (objstore.Common, objstore.Common, error) {
	from, err := s.clients.AsCommon(ctx, id.FromStorage(), id.User())
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get client for source storage %q: %w", id.FromStorage(), applyS3ClientRetryPolicy(err))
	}
	to, err := s.clients.AsCommon(ctx, id.ToStorage(), id.User())
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get client for destination storage %q: %w", id.ToStorage(), applyS3ClientRetryPolicy(err))
	}
	return from, to, nil
}

func (s *svc) objectDelete(ctx context.Context, p tasks.ObjectSyncPayload, opts copy.Options) error {
	fromClient, toClient, err := s.objectClients(ctx, p.ID)
	if err != nil {
		return err
	}
	exists, err := fromClient.ObjectExists(ctx, p.Object.Bucket, p.Object.Name)
	// A queued object delete can run after its source bucket was removed.
	if err != nil && opts.Encryption != nil && !errors.Is(err, objstore.ErrBucketDoesntExist) {
		return fmt.Errorf("unable to confirm the source object was deleted: %w", err)
	}
	if exists {
		zerolog.Ctx(ctx).Warn().Msg("skip obj delete: obj still exists in source storage")
		return nil
	}
	if opts.Encryption != nil {
		if err := opts.CheckReplication(ctx, p.ID, s.policySvc.GetReplicationGenerationAndStatus); err != nil {
			return err
		}
	}
	_, toBucket := p.ID.FromToBuckets(p.Object.Bucket)
	return toClient.RemoveObject(ctx, toBucket, opts.Target.Name, objstore.WithVersionID(p.Object.Version))
}
