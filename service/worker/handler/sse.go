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
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

const (
	sseProbeObject       = ".chorus-sse-probe"
	sseProbeAbortTimeout = 30 * time.Second

	noSuchEncryptionConfiguration = "ServerSideEncryptionConfigurationNotFoundError"
)

// sseMethods returns the requests of syncBucketSSE to each storage.
func sseMethods(ctx context.Context) (from, to []s3.Method) {
	to = []s3.Method{s3.GetBucketEncryption, s3.CreateMultipartUpload, s3.AbortMultipartUpload, s3.PutBucketEncryption, s3.GetBucketEncryption}
	switch features.SSE(ctx) {
	case dom.SSEModeCopy:
		return []s3.Method{s3.GetBucketEncryption}, to
	case dom.SSEModeAlways:
		return nil, to
	default:
		return nil, nil
	}
}

// syncBucketSSE sets up the default encryption of the destination bucket. It must run before objects are listed:
// default encryption applies only to new objects.
func syncBucketSSE(ctx context.Context, fromClient, toClient s3client.Client, id entity.UniversalReplicationID, bucket string) error {
	fromBucket, toBucket := id.FromToBuckets(bucket)
	var wanted types.ServerSideEncryptionRule
	mode := features.SSE(ctx)
	switch mode {
	case dom.SSEModeCopy:
		var err error
		wanted, err = getBucketSSE(ctx, fromClient, fromBucket)
		if err != nil {
			return retryOrLog(ctx, err, "bucket default encryption is not copied: unable to get it from the source")
		}
	case dom.SSEModeAlways:
		wanted.ApplyServerSideEncryptionByDefault = &types.ServerSideEncryptionByDefault{SSEAlgorithm: types.ServerSideEncryptionAes256}
	default:
		return nil
	}

	err := ensureBucketSSE(ctx, toClient, toBucket, wanted)
	if err == nil {
		return nil
	}
	if mode == dom.SSEModeAlways && !isRetryable(ctx, err) {
		return fmt.Errorf("server-side encryption is required, but is not set for bucket %q on storage %q: configure encryption on the storage or change the sse option of the replication: %w: %w",
			toBucket, id.ToStorage(), err, asynq.SkipRetry)
	}
	logger := zerolog.Ctx(ctx).With().Str(log.Storage, id.ToStorage()).Str("to_bucket", toBucket).Str("algorithm", string(sseAlgorithm(wanted))).Logger()
	return retryOrLog(logger.WithContext(ctx), err, "bucket default encryption is not set on the destination")
}

// ensureBucketSSE sets the wanted default encryption if the bucket has none.
// It does nothing if wanted has no algorithm, and ignores the blocked encryption types of wanted.
// An error for which isRetryable is false means that the setting is rejected or the current one cannot be read.
func ensureBucketSSE(ctx context.Context, client s3client.Client, bucket string, wanted types.ServerSideEncryptionRule) error {
	algorithm := sseAlgorithm(wanted)
	if algorithm == "" {
		return nil
	}
	current, err := getBucketSSE(ctx, client, bucket)
	if err != nil {
		return err
	}
	if currentAlgorithm := sseAlgorithm(current); currentAlgorithm != "" {
		zerolog.Ctx(ctx).Debug().Str("algorithm", string(currentAlgorithm)).Msg("bucket already has default encryption: keep it")
		return nil
	}
	// RGW accepts a setting that it cannot use and then rejects every upload to the bucket
	if err := probeSSE(ctx, client, bucket, wanted.ApplyServerSideEncryptionByDefault); err != nil {
		return err
	}

	wanted.BlockedEncryptionTypes = current.BlockedEncryptionTypes
	_, err = client.AWS().PutBucketEncryption(ctx, &awss3.PutBucketEncryptionInput{
		Bucket:                            &bucket,
		ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{Rules: []types.ServerSideEncryptionRule{wanted}},
	})
	if err != nil {
		return fmt.Errorf("unable to set bucket default encryption %s: %w", algorithm, err)
	}
	// a storage without support for bucket encryption can take the PUT for another request
	current, err = getBucketSSE(ctx, client, bucket)
	if err != nil {
		return err
	}
	if got := sseAlgorithm(current); got != algorithm {
		return fmt.Errorf("storage did not apply bucket default encryption: want %s, got %q", algorithm, got)
	}
	return nil
}

// getBucketSSE returns a rule without an algorithm if the bucket has no default encryption.
func getBucketSSE(ctx context.Context, client s3client.Client, bucket string) (types.ServerSideEncryptionRule, error) {
	var res types.ServerSideEncryptionRule
	out, err := client.AWS().GetBucketEncryption(ctx, &awss3.GetBucketEncryptionInput{Bucket: &bucket})
	if err != nil {
		if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr.ErrorCode() == noSuchEncryptionConfiguration {
			return res, nil
		}
		if resp, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && resp.HTTPStatusCode() == http.StatusNotImplemented {
			return res, nil
		}
		return res, fmt.Errorf("unable to get bucket default encryption: %w", err)
	}
	if out.ServerSideEncryptionConfiguration == nil || len(out.ServerSideEncryptionConfiguration.Rules) == 0 {
		return res, nil
	}
	rules := out.ServerSideEncryptionConfiguration.Rules
	res = rules[max(0, slices.IndexFunc(rules, func(r types.ServerSideEncryptionRule) bool { return sseAlgorithm(r) != "" }))]
	if def := res.ApplyServerSideEncryptionByDefault; def != nil && aws.ToString(def.KMSMasterKeyID) == "" {
		def.KMSMasterKeyID = nil
	}
	return res, nil
}

func sseAlgorithm(rule types.ServerSideEncryptionRule) types.ServerSideEncryption {
	if rule.ApplyServerSideEncryptionByDefault == nil {
		return ""
	}
	return rule.ApplyServerSideEncryptionByDefault.SSEAlgorithm
}

// probeSSE checks that the bucket accepts encrypted uploads. An aborted multipart upload leaves no object or version.
func probeSSE(ctx context.Context, client s3client.Client, bucket string, encryption *types.ServerSideEncryptionByDefault) error {
	key := sseProbeObject
	upload, err := client.AWS().CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
		Bucket:               &bucket,
		Key:                  &key,
		ServerSideEncryption: encryption.SSEAlgorithm,
		SSEKMSKeyId:          encryption.KMSMasterKeyID,
	})
	if err != nil {
		return fmt.Errorf("test upload with encryption %s failed: %w", encryption.SSEAlgorithm, err)
	}
	if aws.ToString(upload.UploadId) == "" {
		return fmt.Errorf("test upload with encryption %s failed: storage returned no upload ID", encryption.SSEAlgorithm)
	}

	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sseProbeAbortTimeout)
	defer cancel()
	_, err = client.AWS().AbortMultipartUpload(abortCtx, &awss3.AbortMultipartUploadInput{Bucket: &bucket, Key: &key, UploadId: upload.UploadId})
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Str(log.Object, key).Str("upload_id", *upload.UploadId).Msg("unable to abort the test upload")
	}
	return nil
}
