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

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

func (s *svc) HandleBucketACL(ctx context.Context, t *asynq.Task, opts copy.Options) error {
	var p tasks.BucketSyncACLPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("BucketSyncACLPayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	if !features.ACL(ctx) {
		zerolog.Ctx(ctx).Debug().Msg("ACL feature is disabled: skip bucket ACL sync")
		return nil
	}
	ctx = log.WithBucket(ctx, p.Bucket)
	if xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		return s.backupBucketEvent(ctx, p.ID, p.Bucket, opts, s3.GetBucketAcl, s3.PutObject, (*bucketBackup).saveACL)
	}
	logger := zerolog.Ctx(ctx)
	// acquire rate limits for source and destination storage before proceeding
	if err := s.rateLimit(ctx, p.ID.FromStorage(), s3.GetBucketAcl); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, p.ID.ToStorage(), s3.GetBucketAcl, s3.PutBucketAcl); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.ToStorage()).Msg("rate limit error")
		return err
	}

	fromClient, toClient, err := s.getClients(ctx, p.ID.User(), p.ID.FromStorage(), p.ID.ToStorage())
	if err != nil {
		return err
	}

	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)
	if err := checkBucketNames(ctx, opts.Encryption, fromClient, toClient, fromBucket, toBucket); err != nil {
		return err
	}
	lock, err := s.bucketLocker.Lock(ctx, entity.NewBucketLockID(p.ID.ToStorage(), toBucket))
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	err = s.syncBucketACL(ctx, fromClient, toClient, p.ID, p.Bucket)
	if err != nil {
		return err
	}

	return nil
}

func (s *svc) HandleObjectACL(ctx context.Context, t *asynq.Task, opts copy.Options) error {
	var p tasks.ObjSyncACLPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("unable to decode object ACL task: %w: %w", err, asynq.SkipRetry)
	}
	if !features.ACL(ctx) {
		zerolog.Ctx(ctx).Debug().Msg("ACL feature is disabled: skip object ACL sync")
		return nil
	}

	ctx = log.WithBucket(ctx, p.Object.Bucket)
	ctx = log.WithObjName(ctx, p.Object.Name)
	ctx = log.WithUser(ctx, p.ID.User())
	if s.skipBackupPrefix(ctx, p.Object.Name) {
		return nil
	}
	logger := zerolog.Ctx(ctx)

	fromMethods, toMethods := []s3.Method{s3.GetObjectAcl}, []s3.Method{s3.GetObjectAcl, s3.PutObjectAcl}
	if xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		// the object is copied again if its ACL is saved as metadata
		fromMethods = []s3.Method{s3.HeadObject, s3.GetObjectAcl, s3.GetObject}
		toMethods = []s3.Method{s3.HeadObject, s3.PutObject}
	} else if enc := opts.Encryption; enc != nil && enc.Decrypting() && enc.NeedsTarget(p.Object.Name) {
		fromMethods = append(fromMethods, s3.GetObject)
	}
	if err := s.rateLimit(ctx, p.ID.FromStorage(), fromMethods...); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, p.ID.ToStorage(), toMethods...); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.ToStorage()).Msg("rate limit error")
		return err
	}

	return s.withObjectLock(ctx, p.ID, p.Object, opts, func(opts copy.Options) error {
		versions, err := s.versionSvc.GetACL(ctx, p.ID, p.Object)
		if err != nil {
			return err
		}
		if versions.From == versions.To && versions.From != 0 {
			logger.Info().Msg("skip object ACL sync: already synced")
			return nil
		}

		return s.syncObjectACL(ctx, p.ID, p.Object, opts, versions.From)
	})
}

func (s *svc) syncBucketACL(ctx context.Context, fromClient, toClient s3client.Client, replID entity.UniversalReplicationID, bucket string) error {
	if !features.ACL(ctx) {
		zerolog.Ctx(ctx).Info().Msg("ACL feature is disabled: skip bucket ACL sync")
		return nil
	}

	fromBucket, toBucket := replID.FromToBuckets(bucket)
	versions, err := s.versionSvc.GetBucketACL(ctx, replID, fromBucket)
	if err != nil {
		return err
	}

	fromVer := versions.From
	toVer := versions.To
	if fromVer == toVer && fromVer != 0 {
		zerolog.Ctx(ctx).Info().Msg("skip bucket ACL sync: already synced")
		return nil
	}

	fromACL, err := fromClient.AWS().GetBucketAcl(ctx, &awss3.GetBucketAclInput{Bucket: &fromBucket})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return err
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip bucket ACL sync due to get ACL err")
		return nil
	}

	toACL, err := toClient.AWS().GetBucketAcl(ctx, &awss3.GetBucketAclInput{Bucket: &toBucket})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return err
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip bucket ACL sync due to get dest ACL err")
		return nil
	}

	if s3.IsMinIOPlaceholderACL(fromACL.Owner, fromACL.Grants) || s3.IsMinIOPlaceholderACL(toACL.Owner, toACL.Grants) {
		zerolog.Ctx(ctx).Debug().Msg("skipping bucket ACL sync for a MinIO placeholder ACL")
		return nil
	}

	policy, err := s3.MapOwnersACL(fromACL.Owner, fromACL.Grants, toACL.Owner, features.PreserveACLGrants(ctx))
	if err != nil {
		return fmt.Errorf("unable to map bucket ACL: %w", err)
	}

	_, err = toClient.AWS().PutBucketAcl(ctx, &awss3.PutBucketAclInput{
		AccessControlPolicy: policy,
		Bucket:              &toBucket,
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return err
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip bucket ACL sync due to put ACL err")
		return nil
	}
	if fromVer != 0 {
		dest := meta.Destination{
			Storage: replID.ToStorage(),
			Bucket:  toBucket,
		}
		return s.versionSvc.UpdateBucketACLIfGreater(ctx, replID, fromBucket, dest, fromVer)
	}
	return nil
}

func (s *svc) syncObjectACL(ctx context.Context, replID entity.UniversalReplicationID, object dom.Object, opts copy.Options, sourceVersion int) error {
	fromBucket, toBucket := replID.FromToBuckets(object.Bucket)
	from := copy.NewVersionedFile(replID.FromStorage(), fromBucket, object.Name, object.Version)
	to := copy.NewVersionedFile(replID.ToStorage(), toBucket, opts.Target.Name, object.Version)

	if enc := opts.Encryption; enc != nil && enc.Mode == entity.ModeBackup {
		if pending, err := s.pendingEncryptedCopy(ctx, replID, object, opts); err != nil || pending {
			return err
		}
		if err := s.copySvc.CopyObjectWithOptions(ctx, replID, from, to, opts); err != nil {
			return fmt.Errorf("unable to save object ACL: %w", applyCopyRetryPolicy(err))
		}
	} else if enc != nil {
		fromClient, toClient, err := s.objectClients(ctx, replID)
		if err != nil {
			return err
		}
		from.Version = opts.Target.SourceVersion(from.Version)
		acl, err := copy.ReadObjectACL(ctx, fromClient, from)
		if err != nil {
			return err
		}
		if pending, err := s.pendingEncryptedCopy(ctx, replID, object, opts); err != nil || pending {
			return err
		}
		authorize := func() error {
			return opts.CheckReplication(ctx, replID, s.policySvc.GetReplicationGenerationAndStatus)
		}
		if err := copy.ApplyObjectACL(ctx, toClient, to, acl, authorize); err != nil {
			return err
		}
	} else if err := s.copySvc.CopyACLs(ctx, replID, from, to); err != nil {
		if errors.Is(err, dom.ErrS3ClientLookup) {
			err = applyS3ClientRetryPolicy(err)
		}
		return fmt.Errorf("unable to copy object ACLs: %w", err)
	}

	if sourceVersion == 0 {
		return nil
	}

	destination := meta.Destination{
		Storage: to.Storage,
		Bucket:  to.Bucket,
	}
	return s.versionSvc.UpdateACLIfGreater(ctx, replID, object, destination, sourceVersion)
}
