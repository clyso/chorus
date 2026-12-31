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
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/cors"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

// direction returns the ID with storages and buckets in the order of the copy.
// Queues, generation and listing state always belong to the original ID.
func direction(ctx context.Context, id entity.UniversalReplicationID) entity.UniversalReplicationID {
	if xctx.GetReplicationMode(ctx) == entity.ModeRestore {
		return id.Swap()
	}
	return id
}

func (s *svc) HandleRestoreBucket(ctx context.Context, t *asynq.Task, opts copy.Options) error {
	var p tasks.RestoreBucketPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("RestoreBucketPayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	if p.Bucket == "" {
		return s.startRestore(ctx, p)
	}
	ctx = log.WithBucket(ctx, p.Bucket)
	logger := zerolog.Ctx(ctx)
	if err := s.rateLimit(ctx, p.ID.ToStorage(), s3.GetObject, s3.GetBucketVersioning, s3.GetBucketTagging, s3.GetBucketCors); err != nil {
		return err
	}
	b, saved, err := s.savedBucketBackup(ctx, p.ID, p.Bucket, opts)
	if err != nil {
		return err
	}
	if saved == nil {
		if _, ok := p.ID.AsBucketID(); ok {
			return errors.New("unable to restore bucket: its backup has no saved bucket settings")
		}
		logger.Info().Msg("skip bucket restore: it is not a backup bucket")
		return nil
	}

	sourceMethods := []s3.Method{s3.HeadBucket, s3.CreateBucket, s3.PutBucketVersioning, s3.PutBucketTagging, s3.PutBucketCors}
	if shouldRestoreSSE(ctx, saved) {
		sourceMethods = append(sourceMethods, ensureSSEMethods...)
	}
	if err := s.rateLimit(ctx, p.ID.FromStorage(), sourceMethods...); err != nil {
		return err
	}
	exists, err := b.createAsOwner(ctx, saved)
	if err != nil {
		return err
	}
	if !exists {
		create := tasks.BucketCreatePayload{Bucket: p.Bucket}
		create.SetReplicationID(p.ID, p.Generation)
		if err := s.createBucketIfNotExists(ctx, b.from, create, opts); err != nil {
			return fmt.Errorf("unable to create source bucket: %w", err)
		}
	}
	if err := b.restoreSSE(ctx, saved); err != nil {
		return err
	}
	versioned, err := b.restoreVersioning(ctx, saved)
	if err != nil {
		return err
	}
	if err := b.restoreTags(ctx, saved); err != nil {
		return err
	}
	if err := b.restoreCORS(ctx, saved); err != nil {
		return err
	}
	task := tasks.MigrateBucketListObjectsPayload{Bucket: b.toBucket, Versioned: versioned}
	task.SetReplicationID(p.ID, p.Generation)
	if err := s.queueSvc.EnqueueTask(ctx, task); err != nil {
		return fmt.Errorf("unable to enqueue list backup objects task: %w", err)
	}
	logger.Info().Msg("bucket restore started")
	return nil
}

func (s *svc) startRestore(ctx context.Context, p tasks.RestoreBucketPayload) error {
	buckets, err := s.bucketsToRestore(ctx, p.ID)
	if err != nil {
		return err
	}
	for _, bucket := range buckets {
		task := tasks.RestoreBucketPayload{Bucket: bucket}
		task.SetReplicationID(p.ID, p.Generation)
		if err := s.queueSvc.EnqueueTask(ctx, task); err != nil {
			return fmt.Errorf("unable to enqueue bucket restore task: %w", err)
		}
	}
	task := tasks.RestoreBucketSettingsPayload{}
	task.SetReplicationID(p.ID, p.Generation)
	if err := s.queueSvc.EnqueueTask(ctx, task); err != nil {
		return fmt.Errorf("unable to enqueue bucket settings restore task: %w", err)
	}
	return nil
}

// bucketsToRestore also returns buckets without a backup for a user replication.
func (s *svc) bucketsToRestore(ctx context.Context, id entity.UniversalReplicationID) ([]string, error) {
	if bucketID, ok := id.AsBucketID(); ok {
		return []string{bucketID.FromBucket}, nil
	}
	if err := s.rateLimit(ctx, id.ToStorage(), s3.ListBuckets); err != nil {
		return nil, err
	}
	client, err := s.clients.AsS3(ctx, id.ToStorage(), id.User())
	if err != nil {
		return nil, fmt.Errorf("unable to get S3 client for backup storage %q: %w", id.ToStorage(), applyS3ClientRetryPolicy(err))
	}
	buckets, err := client.S3().ListBuckets(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to list backup buckets: %w", err)
	}
	res := make([]string, 0, len(buckets))
	for _, bucket := range buckets {
		res = append(res, bucket.Name)
	}
	return res, nil
}

// savedBucketBackup returns nil settings if the bucket has no backup.
func (s *svc) savedBucketBackup(ctx context.Context, id entity.UniversalReplicationID, bucket string, opts copy.Options) (*bucketBackup, *bucketSettings, error) {
	sourceClient, backupClient, err := s.getClients(ctx, id.User(), id.FromStorage(), id.ToStorage())
	if err != nil {
		return nil, nil, err
	}
	b := s.newBucketBackup(sourceClient, backupClient, id, bucket, opts)
	data, err := b.loadSettings(ctx)
	if err != nil || data == nil {
		return nil, nil, err
	}
	saved, err := decodeBucketSettings(data)
	if err != nil {
		return nil, nil, err
	}
	return b, &saved, nil
}

// HandleRestoreBucketSettings restores the settings that can break the restore if they are applied before the objects.
func (s *svc) HandleRestoreBucketSettings(ctx context.Context, t *asynq.Task, opts copy.Options) error {
	var p tasks.RestoreBucketSettingsPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("RestoreBucketSettingsPayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	if p.Bucket == "" {
		return s.startSettingsRestore(ctx, p)
	}
	ctx = log.WithBucket(ctx, p.Bucket)
	if err := s.rateLimit(ctx, p.ID.ToStorage(), s3.GetObject); err != nil {
		return err
	}
	if err := s.rateLimit(ctx, p.ID.FromStorage(), s3.GetBucketAcl, s3.PutBucketAcl, s3.PutBucketPolicy, s3.PutBucketLifecycle); err != nil {
		return err
	}
	b, saved, err := s.savedBucketBackup(ctx, p.ID, p.Bucket, opts)
	if err != nil || saved == nil {
		return err
	}
	for _, restore := range []func(context.Context, *bucketSettings) error{b.restoreACL, b.restorePolicy, b.restoreLifecycle} {
		if err := restore(ctx, saved); err != nil {
			return err
		}
	}
	if err := s.subscribeRestored(ctx, b); err != nil {
		return err
	}
	zerolog.Ctx(ctx).Info().Msg("bucket settings restored")
	return nil
}

func (s *svc) startSettingsRestore(ctx context.Context, p tasks.RestoreBucketSettingsPayload) error {
	info, err := s.policySvc.GetReplicationPolicyInfoExtended(ctx, p.ID)
	if err != nil {
		return err
	}
	// this task is the only one left in the list queue after the listing
	if info.InitMigrationListing.Unprocessed > 1 || info.InitMigration.Unprocessed != 0 {
		return &dom.ErrRateLimitExceeded{RetryIn: s.conf.SwitchRetryInterval}
	}
	buckets, err := s.bucketsToRestore(ctx, p.ID)
	if err != nil {
		return err
	}
	for _, bucket := range buckets {
		task := tasks.RestoreBucketSettingsPayload{Bucket: bucket}
		task.SetReplicationID(p.ID, p.Generation)
		if err := s.queueSvc.EnqueueTask(ctx, task); err != nil {
			return fmt.Errorf("unable to enqueue bucket settings restore task: %w", err)
		}
	}
	return nil
}

// subscribeRestored sets up bucket notifications again: a new source bucket has none.
// Without them the backup would miss changes, so a rejected setup is a failure.
func (s *svc) subscribeRestored(ctx context.Context, b *bucketBackup) error {
	_, status, err := b.status(ctx, b.id)
	if err != nil {
		return err
	}
	if dom.EventSource(status.EventSource) != dom.EventSourceS3Notification {
		return nil
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	err = s.notificationSvc.SubscribeToBucketNotifications(ctx, b.id.FromStorage(), b.id.User(), b.fromBucket, status.AgentURL)
	if err == nil {
		return nil
	}
	err = fmt.Errorf("unable to set up notifications of the restored bucket: %w", err)
	if isRetryable(ctx, err) {
		return err
	}
	return fmt.Errorf("%w: %w", err, asynq.SkipRetry)
}

// createAsOwner creates a missing source bucket for its original owner. RGW cannot change the owner later.
// It returns false if the bucket has to be created without the owner.
func (b *bucketBackup) createAsOwner(ctx context.Context, saved *bucketSettings) (bool, error) {
	if !features.ACL(ctx) || !b.from.Capabilities().SystemUser || saved.ACL == nil || saved.ACL.Owner == nil || aws.ToString(saved.ACL.Owner.ID) == "" {
		return false, nil
	}
	exists, err := b.from.S3().BucketExists(ctx, b.fromBucket)
	if err != nil {
		return false, fmt.Errorf("unable to check source bucket: %w", err)
	}
	if exists {
		return true, nil
	}
	if err := b.check(ctx); err != nil {
		return false, err
	}
	owner := aws.ToString(saved.ACL.Owner.ID)
	err = b.from.S3().MakeBucket(ctx, b.fromBucket, mclient.MakeBucketOptions{
		// sends no location constraint
		Region:            "us-east-1",
		CustomQueryParams: url.Values{copy.RGWOwnerQueryParam: {owner}},
	})
	if mclient.ToErrorResponse(err).Code == mclient.AccessDenied {
		zerolog.Ctx(ctx).Warn().Err(err).Str("owner", owner).Msg("bucket owner is not restored: the user may not exist on the storage")
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("unable to create source bucket: %w", err)
	}
	return true, nil
}

func shouldRestoreSSE(ctx context.Context, saved *bucketSettings) bool {
	return features.SSE(ctx) != dom.SSEModeNone && saved.SSE != nil
}

// restoreSSE must run before objects are listed: default encryption applies only to new objects.
func (b *bucketBackup) restoreSSE(ctx context.Context, saved *bucketSettings) error {
	if !shouldRestoreSSE(ctx, saved) {
		return nil
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	kept, err := ensureBucketSSE(ctx, b.from, b.fromBucket, *saved.SSE)
	if err != nil {
		return retryOrLog(ctx, err, "bucket default encryption is not restored")
	}
	if sseAlgorithm(kept) != "" && !hasSavedSSE(kept, *saved.SSE) {
		zerolog.Ctx(ctx).Warn().Str("algorithm", string(sseAlgorithm(kept))).Str("saved_algorithm", string(sseAlgorithm(*saved.SSE))).
			Str("saved_key_id", sseKeyID(*saved.SSE)).Msg("bucket default encryption is not restored: the bucket already has another setting")
	}
	return nil
}

// hasSavedSSE ignores the key of the bucket if none is saved: a storage can report its default key.
func hasSavedSSE(current, saved types.ServerSideEncryptionRule) bool {
	savedKey := sseKeyID(saved)
	return sseAlgorithm(current) == sseAlgorithm(saved) && (savedKey == "" || sseKeyID(current) == savedKey)
}

// restoreVersioning also tells whether the object versions of the backup can be restored.
func (b *bucketBackup) restoreVersioning(ctx context.Context, saved *bucketSettings) (bool, error) {
	if !features.Versioning(ctx) {
		return false, nil
	}
	var versioning mclient.BucketVersioningConfiguration
	if saved.Versioning != "" {
		if err := xml.Unmarshal([]byte(saved.Versioning), &versioning); err != nil {
			return false, fmt.Errorf("unable to decode saved bucket versioning: %w", err)
		}
	} else {
		var err error
		versioning, err = b.to.S3().GetBucketVersioning(ctx, b.toBucket)
		if err != nil {
			return false, retryOrLog(ctx, err, "bucket versioning is not restored: unable to get it")
		}
	}
	if versioning.Status == "" {
		return false, nil
	}
	if err := b.from.S3().SetBucketVersioning(ctx, b.fromBucket, versioning); err != nil {
		return false, retryOrLog(ctx, err, "bucket versioning is not restored: the storage rejected it")
	}
	versioned := saved.Versioning == "" && versioning.Enabled()
	if !versioned {
		zerolog.Ctx(ctx).Warn().Msg("only the latest version of each object is restored: the backup bucket has no enabled versioning")
	}
	return versioned, nil
}

func (b *bucketBackup) restoreTags(ctx context.Context, saved *bucketSettings) error {
	if !features.Tagging(ctx) {
		return nil
	}
	var bucketTags *tags.Tags
	var err error
	if len(saved.Tags) != 0 {
		bucketTags, err = tags.NewTags(saved.Tags, false)
	} else {
		bucketTags, err = b.to.S3().GetBucketTagging(ctx, b.toBucket)
		if strings.Contains(mclient.ToErrorResponse(err).Code, "NoSuchTagSet") {
			return nil
		}
	}
	if err != nil {
		return retryOrLog(ctx, err, "bucket tags are not restored: unable to get them")
	}
	if len(bucketTags.ToMap()) == 0 {
		return nil
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	err = b.from.S3().SetBucketTagging(ctx, b.fromBucket, bucketTags)
	return retryOrLog(ctx, err, "bucket tags are not restored: the storage rejected them")
}

func (b *bucketBackup) restoreCORS(ctx context.Context, saved *bucketSettings) error {
	config := cors.NewConfig(saved.CORS)
	if len(saved.CORS) == 0 {
		var err error
		config, err = b.to.S3().GetBucketCors(ctx, b.toBucket)
		if err != nil {
			return retryOrLog(ctx, err, "bucket CORS is not restored: unable to get it")
		}
		if config == nil {
			return nil
		}
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	err := b.from.S3().SetBucketCors(ctx, b.fromBucket, config)
	return retryOrLog(ctx, err, "bucket CORS is not restored: the storage rejected it")
}

// restoreACL keeps the current bucket owner. If it is not the original one, the original owner gets access with the ACL.
func (b *bucketBackup) restoreACL(ctx context.Context, saved *bucketSettings) error {
	if !features.ACL(ctx) || saved.ACL == nil {
		return nil
	}
	current, err := b.from.AWS().GetBucketAcl(ctx, &awss3.GetBucketAclInput{Bucket: &b.fromBucket})
	if err != nil {
		return retryOrLog(ctx, err, "bucket ACL is not restored: unable to get the current owner")
	}
	if s3.IsMinIOPlaceholderACL(current.Owner, current.Grants) {
		return nil
	}
	acl, err := copy.MapAccessibleACL(saved.ACL, current.Owner)
	if err == nil {
		if err := b.check(ctx); err != nil {
			return err
		}
		_, err = b.from.AWS().PutBucketAcl(ctx, &awss3.PutBucketAclInput{Bucket: &b.fromBucket, AccessControlPolicy: acl})
	}
	return retryOrLog(ctx, err, "bucket ACL is not restored: the storage rejected it, a user may not exist there")
}

func (b *bucketBackup) restorePolicy(ctx context.Context, saved *bucketSettings) error {
	if !features.Policy(ctx) || saved.Policy == "" {
		return nil
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	err := b.from.S3().SetBucketPolicy(ctx, b.fromBucket, saved.Policy)
	return retryOrLog(ctx, err, "bucket policy is not restored: the storage rejected it")
}

func (b *bucketBackup) restoreLifecycle(ctx context.Context, saved *bucketSettings) error {
	if !features.Lifecycle(ctx) || len(saved.Lifecycle) == 0 {
		return nil
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	_, err := b.from.AWS().PutBucketLifecycleConfiguration(ctx, &awss3.PutBucketLifecycleConfigurationInput{
		Bucket:                 &b.fromBucket,
		LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: saved.Lifecycle},
	})
	return retryOrLog(ctx, err, "bucket lifecycle is not restored: the storage rejected it")
}
