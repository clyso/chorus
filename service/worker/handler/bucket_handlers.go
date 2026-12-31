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
	"slices"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	s3api "github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

func (s *svc) HandleBucketCreate(ctx context.Context, t *asynq.Task, opts copy.Options) (err error) {
	var p tasks.BucketCreatePayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("BucketCreatePayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	ctx = log.WithBucket(ctx, p.Bucket)
	logger := zerolog.Ctx(ctx)
	if xctx.GetReplicationMode(ctx) == entity.ModeRestore {
		// a restore creates buckets with its own tasks
		logger.Info().Msg("skip bucket create: replication is in restore mode")
		return nil
	}
	// acquire rate limits for source and destination storage before proceeding
	fromSSEMethods, toSSEMethods := sseMethods(ctx)
	fromMethods := []s3api.Method{s3api.HeadBucket, s3api.GetBucketAcl, s3api.GetBucketVersioning, s3api.GetBucketLifecycle, s3api.GetBucketPolicy, s3api.GetBucketCors}
	if err := s.rateLimit(ctx, p.ID.FromStorage(), slices.Concat(fromMethods, fromSSEMethods)...); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	toMethods := []s3api.Method{s3api.HeadBucket, s3api.CreateBucket, s3api.PutBucketAcl, s3api.PutBucketVersioning, s3api.PutBucketLifecycle, s3api.PutBucketPolicy, s3api.PutBucketCors}
	if xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		toMethods = []s3api.Method{s3api.HeadBucket, s3api.CreateBucket, s3api.PutBucketVersioning, s3api.PutBucketCors, s3api.GetObject, s3api.PutObject}
	}
	if err := s.rateLimit(ctx, p.ID.ToStorage(), slices.Concat(toMethods, toSSEMethods)...); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.ToStorage()).Msg("rate limit error")
		return err
	}
	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)

	replicationID := p.ID

	fromClient, toClient, err := s.getClients(ctx, p.ID.User(), p.ID.FromStorage(), p.ID.ToStorage())
	if err != nil {
		return err
	}

	versioningConfig, err := fromClient.S3().GetBucketVersioning(ctx, fromBucket)
	if err != nil {
		if mclient.ToErrorResponse(err).Code == mclient.NoSuchBucket {
			zerolog.Ctx(ctx).Warn().Msg("skip bucket create: bucket not exists in source storage")
			return nil
		}
		return fmt.Errorf("unable to get source bucket versioning config: %w", err)
	}
	shouldListVersions := versioningConfig.Enabled() && features.Versioning(ctx)

	// 1. create bucket
	err = s.createBucketIfNotExists(ctx, toClient, p, opts)
	if err != nil {
		return err
	}

	if err := checkBucketNames(ctx, opts.Encryption, fromClient, toClient, fromBucket, toBucket); err != nil {
		return err
	}

	if err := syncBucketSSE(ctx, fromClient, toClient, p.ID, p.Bucket); err != nil {
		return err
	}

	// 2. copy settings
	if xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		err = s.backupBucketSettings(ctx, fromClient, toClient, p.ID, p.Bucket, versioningConfig, opts)
	} else {
		err = s.copyBucketSettings(ctx, fromClient, toClient, p)
	}
	if err != nil {
		return err
	}
	// 3. create list obj task
	task := tasks.MigrateBucketListObjectsPayload{
		Bucket:    p.Bucket,
		Prefix:    "",
		Versioned: shouldListVersions,
	}
	task.SetReplicationID(replicationID, p.Generation)
	err = s.queueSvc.EnqueueTask(ctx, task)
	if err != nil {
		return fmt.Errorf("create bucket: unable to create list obj task: %w", err)
	}
	logger.Info().Msg("create bucket: created migration list obj task")

	logger.Info().Msg("create bucket: done")

	return nil
}

func (s *svc) copyBucketSettings(ctx context.Context, fromClient, toClient s3client.Client, p tasks.BucketCreatePayload) error {
	if err := s.syncBucketTagging(ctx, fromClient, toClient, p.ID, p.Bucket); err != nil {
		return err
	}
	if err := s.syncBucketACL(ctx, fromClient, toClient, p.ID, p.Bucket); err != nil {
		return err
	}
	if err := s.bucketCopyLC(ctx, fromClient, toClient, p); err != nil {
		return err
	}
	if err := s.bucketCopyPolicy(ctx, fromClient, toClient, p); err != nil {
		return err
	}
	if err := s.bucketCopyCORS(ctx, fromClient, toClient, p); err != nil {
		return err
	}
	return s.bucketCopyVersioning(ctx, fromClient, toClient, p)
}

// A live bucket event can run independently of the initial scan.
func checkBucketNames(ctx context.Context, enc *copy.Encryption, fromClient, toClient s3client.Client, fromBucket, toBucket string) error {
	if enc == nil {
		return nil
	}
	if !enc.Decrypting() {
		return encryptedBucketError(enc.CheckBucketNames(ctx, objstore.WrapS3common(toClient), toBucket))
	}
	if features.Lifecycle(ctx) || features.Policy(ctx) {
		return encryptedBucketError(enc.CheckBucketNames(ctx, objstore.WrapS3common(fromClient), fromBucket))
	}
	return nil
}

func (s *svc) createBucketIfNotExists(ctx context.Context, toClient s3client.Client, p tasks.BucketCreatePayload, opts copy.Options) error {
	ctx = log.WithBucket(ctx, p.Bucket)
	logger := zerolog.Ctx(ctx)
	id := direction(ctx, p.ID)
	_, toBucket := id.FromToBuckets(p.Bucket)

	client := toClient.AWS()
	_, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &toBucket})
	if err == nil {
		return nil
	}

	create := func(region string) error {
		if opts.Encryption != nil {
			if err := opts.CheckReplication(ctx, p.ID, s.policySvc.GetReplicationGenerationAndStatus); err != nil {
				return err
			}
		}
		_, err := client.CreateBucket(ctx, createBucketInput(toBucket, region))
		return err
	}
	err = create(p.Location)
	if isBucketLocationError(err) {
		address, lookupErr := s.credsSvc.GetS3Address(id.ToStorage())
		if lookupErr != nil {
			return fmt.Errorf("unable to get storage config for storage %q: %w", id.ToStorage(), lookupErr)
		}

		logger.Warn().Msgf("unable to create bucket in region %q, retrying in %q", p.Location, address.DefaultRegion)
		err = create(address.DefaultRegion)
	}

	// A concurrent task can create the bucket between HEAD and PUT.
	if _, exists := errors.AsType[*types.BucketAlreadyExists](err); exists {
		return nil
	}
	if _, owned := errors.AsType[*types.BucketAlreadyOwnedByYou](err); owned {
		return nil
	}
	return err
}

func isBucketLocationError(err error) bool {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	if !ok {
		return false
	}

	switch apiErr.ErrorCode() {
	case "InvalidLocationConstraint", "IllegalLocationConstraintException", "InvalidRegion":
		return true
	default:
		return false
	}
}

func createBucketInput(bucket, region string) *s3.CreateBucketInput {
	input := &s3.CreateBucketInput{Bucket: &bucket}
	// S3 expects the default US region to be represented by an absent constraint.
	if region != "" && region != "us-east-1" {
		input.CreateBucketConfiguration = &types.CreateBucketConfiguration{
			LocationConstraint: types.BucketLocationConstraint(region),
		}
	}
	return input
}

func (s *svc) bucketCopyLC(ctx context.Context, fromClient, toClient s3client.Client, p tasks.BucketCreatePayload) error {
	logger := zerolog.Ctx(ctx)
	if !features.Lifecycle(ctx) {
		logger.Info().Msg("create bucket: lifecycle sync is disabled")
		return nil
	}
	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)

	fromLC, err := fromClient.S3().GetBucketLifecycle(ctx, fromBucket)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("create bucket: unable to get lifecycle: %w", err)
		}
		logger.Err(err).Msg("create bucket: skip lifecycle copy due to get lifecycle err")
		return nil
	}
	err = toClient.S3().SetBucketLifecycle(ctx, toBucket, fromLC)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("create bucket: unable to set lifecycle: %w", err)
		}
		logger.Err(err).Msg("create bucket: skip lifecycle copy due to set lifecycle err")
		return nil
	}
	return nil
}

func (s *svc) bucketCopyPolicy(ctx context.Context, fromClient, toClient s3client.Client, p tasks.BucketCreatePayload) error {
	logger := zerolog.Ctx(ctx)
	if !features.Policy(ctx) {
		logger.Info().Msg("create bucket: policy sync is disabled")
		return nil
	}
	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)

	fromPolicy, err := fromClient.S3().GetBucketPolicy(ctx, fromBucket)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("migration bucket copy: unable to get policy: %w", err)
		}
		logger.Err(err).Msg("create bucket: skip policy copy due to get policy err")
		return nil
	}
	err = toClient.S3().SetBucketPolicy(ctx, toBucket, fromPolicy)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("migration bucket copy: unable to set policy: %w", err)
		}
		logger.Err(err).Msg("create bucket: skip policy copy due to set policy err")
		return nil
	}
	return nil
}

func (s *svc) bucketCopyCORS(ctx context.Context, fromClient, toClient s3client.Client, p tasks.BucketCreatePayload) error {
	logger := zerolog.Ctx(ctx)
	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)

	fromCORS, err := fromClient.S3().GetBucketCors(ctx, fromBucket)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("create bucket: unable to get CORS: %w", err)
		}
		logger.Warn().Err(err).Msg("create bucket: skip CORS copy due to get CORS err")
		return nil
	}
	if fromCORS == nil {
		return nil
	}
	err = toClient.S3().SetBucketCors(ctx, toBucket, fromCORS)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("create bucket: unable to set CORS: %w", err)
		}
		logger.Warn().Err(err).Msg("create bucket: skip CORS copy due to set CORS err")
	}
	return nil
}

func (s *svc) bucketCopyVersioning(ctx context.Context, fromClient, toClient s3client.Client, p tasks.BucketCreatePayload) error {
	logger := zerolog.Ctx(ctx)
	if !features.Versioning(ctx) {
		logger.Info().Msg("create bucket: versioning sync is disabled")
		return nil
	}
	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)

	fromVer, err := fromClient.S3().GetBucketVersioning(ctx, fromBucket)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("migration bucket copy: unable to get versioning: %w", err)
		}
		logger.Err(err).Msg("create bucket: skip versioning copy due to get versioning err")
		return nil
	}
	err = toClient.S3().SetBucketVersioning(ctx, toBucket, fromVer)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("migration bucket copy: unable to set versioning: %w", err)
		}
		logger.Err(err).Msg("create bucket: skip versioning copy due to set versioning err")
		return nil
	}
	return nil
}

func (s *svc) HandleBucketDelete(ctx context.Context, t *asynq.Task, opts copy.Options) (err error) {
	var p tasks.BucketDeletePayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("BucketDeletePayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	ctx = log.WithBucket(ctx, p.Bucket)
	logger := zerolog.Ctx(ctx)
	// acquire rate limits for source and destination storage before proceeding
	if err := s.rateLimit(ctx, p.ID.FromStorage(), s3api.HeadBucket); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, p.ID.ToStorage(), s3api.DeleteBucket); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.ToStorage()).Msg("rate limit error")
		return err
	}

	fromClient, toClient, err := s.getClients(ctx, p.ID.User(), p.ID.FromStorage(), p.ID.ToStorage())
	if err != nil {
		return err
	}

	fromBucket, toBucket := p.ID.FromToBuckets(p.Bucket)
	srcExists, err := fromClient.S3().BucketExists(ctx, fromBucket)
	if err != nil {
		return err
	}
	if srcExists {
		zerolog.Ctx(ctx).Warn().Msg("skip bucket delete: bucket still exists in source storage")
		return nil
	}

	if xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		return s.deleteBackupBucket(ctx, s.newBucketBackup(fromClient, toClient, p.ID, p.Bucket, opts))
	}

	if err := opts.CheckReplication(ctx, p.ID, s.policySvc.GetReplicationGenerationAndStatus); err != nil {
		return err
	}
	return toClient.S3().RemoveBucket(ctx, toBucket)
}
