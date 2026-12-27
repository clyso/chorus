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

	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

func (s *svc) HandleMigrationObjCopy(ctx context.Context, t *asynq.Task, opts copy.Options) error {
	var p tasks.MigrateObjCopyPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("MigrateObjCopyPayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}

	obj := dom.Object{
		Bucket:  p.Bucket,
		Name:    p.Obj.Name,
		Version: p.Obj.VersionID,
	}
	if err := s.copyObject(ctx, p.ID, obj, opts); err != nil {
		return fmt.Errorf("migration obj copy: %w", err)
	}
	return nil
}

func (s *svc) CopyObject(ctx context.Context, id entity.UniversalReplicationID, obj dom.Object) error {
	return s.copyObject(ctx, id, obj, copy.Options{})
}

func (s *svc) copyObject(ctx context.Context, policyID entity.UniversalReplicationID, obj dom.Object, opts copy.Options) error {
	id := direction(ctx, policyID)
	ctx = log.WithBucket(ctx, obj.Bucket)
	ctx = log.WithObjName(ctx, obj.Name)
	ctx = log.WithUser(ctx, id.User())
	logger := zerolog.Ctx(ctx)
	fromBucket, toBucket := id.FromToBuckets(obj.Bucket)

	// acquire rate limits for source and destination storage before proceeding
	if err := s.rateLimit(ctx, id.FromStorage(), s3.HeadObject, s3.GetObject, s3.GetObjectAcl); err != nil {
		logger.Debug().Err(err).Str(log.Storage, id.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, id.ToStorage(), s3.HeadObject, s3.PutObject, s3.PutObjectAcl); err != nil {
		logger.Debug().Err(err).Str(log.Storage, id.ToStorage()).Msg("rate limit error")
		return err
	}

	return s.withObjectLock(ctx, id, obj, opts, func(opts copy.Options) error {
		fromVer, err := s.beginObjectCopy(ctx, id, obj, fromBucket, opts.Encryption)
		if err != nil {
			return fmt.Errorf("unable to get obj meta: %w", err)
		}

		if obj.Version != "" {
			// tasks of other versions of the object can copy it at the same time
			opts.Resume = copy.ResumeNever
		}

		// A rescan must check the object even when the counters agree. Either
		// storage could have changed without sending an event to Chorus.
		from := copy.NewFile(id.FromStorage(), fromBucket, obj.Name)
		to := copy.NewFile(id.ToStorage(), toBucket, opts.Target.Name)
		err = s.copySvc.CopyObjectWithOptions(ctx, policyID, from, to, opts)
		if err != nil {
			if errors.Is(err, dom.ErrNotFound) {
				logger.Info().Msg("skip object sync: object missing in source")
				return nil
			}
			return fmt.Errorf("unable to copy object: %w", applyCopyRetryPolicy(err))
		}

		if fromVer != 0 {
			destination := meta.Destination{
				Storage: id.ToStorage(),
				Bucket:  toBucket,
			}
			err = s.versionSvc.UpdateIfGreater(ctx, id, obj, destination, fromVer)
			// already exists: the destination version is fromVer or newer
			if err != nil && !errors.Is(err, dom.ErrAlreadyExists) {
				return fmt.Errorf("unable to update obj meta: %w", err)
			}
		}
		logger.Info().Msg("object copied successfully")
		return nil
	})
}

func (s *svc) beginObjectCopy(ctx context.Context, id entity.UniversalReplicationID, obj dom.Object, fromBucket string, enc *copy.Encryption) (int, error) {
	if xctx.GetReplicationMode(ctx) == entity.ModeRestore {
		return 0, nil
	}
	if enc == nil {
		versions, err := s.versionSvc.GetObj(ctx, id, obj)
		return versions.From, err
	}
	// A scan has no preceding PUT event. Mark the body pending so that
	// a failed copy cannot transfer tags or ACLs to an older object, even
	// if the operator enables those options after the scan.
	return s.versionSvc.IncrementObj(ctx, id, obj, meta.Destination{
		Storage: id.FromStorage(),
		Bucket:  fromBucket,
	})
}
