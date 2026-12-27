/*
 * Copyright © 2026 Clyso GmbH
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

package api

import (
	"context"
	"time"

	mclient "github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3client"
)

const uploadListPageSize = 1000

type uploadCleanup struct {
	// before is when the delete started: later uploads are not of the replication.
	before time.Time
	id     entity.UniversalReplicationID
}

// prepareUploadCleanup decides whether deletion should sweep the destination for uploads.
func prepareUploadCleanup(id entity.UniversalReplicationID, status entity.ReplicationStatusExtended) *uploadCleanup {
	if status.Encryption != nil {
		// Each attempt starts a fresh upload and aborts only its own upload ID.
		return nil
	}
	if status.IsArchived {
		// archived by a switch: clients write to the destination
		return nil
	}
	if status.Mode == entity.ModeRestore {
		// a restore aborts its own uploads, others on the source are of clients
		return nil
	}
	inProgress := status.InitMigrationListing.Unprocessed + status.InitMigration.Unprocessed + status.EventMigration.Unprocessed
	// a copy dropped after a failed last attempt leaves its upload behind
	if inProgress == 0 && status.InitObjFailed+status.EventsFailed == 0 {
		return nil
	}
	return &uploadCleanup{before: time.Now(), id: id}
}

// abortUploads is best effort: errors are logged, and a canceled ctx stops it.
func (h *policyHandlers) abortUploads(ctx context.Context, c *uploadCleanup) {
	logger := zerolog.Ctx(ctx).With().Str("storage", c.id.ToStorage()).Logger()
	toClient, err := h.clients.AsS3(ctx, c.id.ToStorage(), c.id.User())
	if err != nil {
		logger.Warn().Err(err).Msg("skip multipart upload cleanup: unable to get destination client")
		return
	}
	var buckets []string
	if bucketRepl, ok := c.id.AsBucketID(); ok {
		buckets = []string{bucketRepl.ToBucket}
	} else {
		fromClient, err := h.clients.AsS3(ctx, c.id.FromStorage(), c.id.User())
		if err != nil {
			logger.Warn().Err(err).Msg("skip multipart upload cleanup: unable to get source client")
			return
		}
		// user replication copies each source bucket to the destination bucket with the same name
		list, err := fromClient.S3().ListBuckets(ctx)
		if err != nil {
			logger.Warn().Err(err).Msg("skip multipart upload cleanup: unable to list source buckets")
			return
		}
		for _, bucket := range list {
			buckets = append(buckets, bucket.Name)
		}
	}
	for _, bucket := range buckets {
		aborted, err := abortBucketUploads(ctx, toClient.S3(), bucket, c.before)
		if err != nil {
			logger.Warn().Err(err).Str("bucket", bucket).Msg("unable to abort multipart uploads of deleted replication")
		}
		if aborted > 0 {
			logger.Info().Str("bucket", bucket).Int("aborted", aborted).Msg("aborted multipart uploads of deleted replication")
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func abortBucketUploads(ctx context.Context, client *s3client.S3, bucket string, before time.Time) (int, error) {
	aborted := 0
	keyMarker, uploadIDMarker := "", ""
	for {
		res, err := client.ListMultipartUploads(ctx, bucket, "", keyMarker, uploadIDMarker, "", uploadListPageSize)
		if s3client.NoUploadsListed(err) {
			return aborted, nil
		}
		if err != nil {
			return aborted, err
		}
		for _, upload := range res.Uploads {
			if !upload.Initiated.Before(before) {
				continue
			}
			err := client.AbortMultipartUpload(ctx, bucket, upload.Key, upload.UploadID)
			switch {
			case err == nil:
				aborted++
			case ctx.Err() != nil:
				return aborted, err
			case mclient.ToErrorResponse(err).Code == mclient.NoSuchUpload:
				// completed or aborted since the listing
			default:
				zerolog.Ctx(ctx).Warn().Err(err).Str("bucket", bucket).Str("object", upload.Key).
					Str("upload_id", upload.UploadID).Msg("unable to abort multipart upload of deleted replication")
			}
		}
		if !res.IsTruncated {
			return aborted, nil
		}
		keyMarker, uploadIDMarker = res.NextKeyMarker, res.NextUploadIDMarker
	}
}
