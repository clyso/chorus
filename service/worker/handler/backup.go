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
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/cors"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/replication"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/service/worker/copy"
)

const (
	bucketSettingsLockInterval = 2 * time.Second

	noSuchLifecycleConfiguration = "NoSuchLifecycleConfiguration"
)

// bucketSettings is the JSON object stored in a backup bucket under the backup prefix.
// It is written to every backup bucket, also if there is nothing to save.
type bucketSettings struct {
	// ACL includes the bucket owner.
	ACL *types.AccessControlPolicy `json:"acl,omitempty"`
	// Tags are set only if the backup storage rejected them.
	Tags      map[string]string     `json:"tags,omitempty"`
	Lifecycle []types.LifecycleRule `json:"lifecycle,omitempty"`
	Policy    string                `json:"policy,omitempty"`
	// CORS rules are set only if the backup storage rejected them.
	CORS []cors.Rule `json:"cors,omitempty"`
	// Versioning is the XML document of the S3 API, set only if the backup storage rejected it.
	Versioning string `json:"versioning,omitempty"`
	// SSE is the default encryption of the source bucket, also if the backup bucket has it.
	SSE *types.ServerSideEncryptionRule `json:"sse,omitempty"`
}

// bucketBackup copies bucket settings from a source bucket to its backup, or from the backup back to the source.
type bucketBackup struct {
	from       s3client.Client
	to         s3client.Client
	fromBucket string
	toBucket   string
	prefix     string
	id         entity.UniversalReplicationID
	opts       copy.Options
	status     copy.ReplicationStatusFunc
}

func (s *svc) newBucketBackup(from, to s3client.Client, id entity.UniversalReplicationID, bucket string, opts copy.Options) *bucketBackup {
	fromBucket, toBucket := id.FromToBuckets(bucket)
	return &bucketBackup{
		from:       from,
		to:         to,
		fromBucket: fromBucket,
		toBucket:   toBucket,
		prefix:     s.conf.BackupPrefix,
		id:         id,
		opts:       opts,
		status:     s.policySvc.GetReplicationGenerationAndStatus,
	}
}

func (b *bucketBackup) check(ctx context.Context) error {
	return b.opts.CheckReplication(ctx, b.id, b.status)
}

// skipBackupPrefix tells whether an object has to be skipped because its name is reserved for Chorus in a backup.
func (s *svc) skipBackupPrefix(ctx context.Context, object string) bool {
	mode := xctx.GetReplicationMode(ctx)
	if mode == entity.ModeMigration || !strings.HasPrefix(object, s.conf.BackupPrefix) {
		return false
	}
	if mode == entity.ModeRestore {
		return true
	}
	zerolog.Ctx(ctx).Warn().Str(log.Object, object).Str("backup_prefix", s.conf.BackupPrefix).
		Msg("source object is not backed up: its name starts with the backup prefix")
	return true
}

func (s *svc) backupBucketSettings(ctx context.Context, fromClient, toClient s3client.Client, id entity.UniversalReplicationID, bucket string,
	versioning mclient.BucketVersioningConfiguration, opts copy.Options) error {
	b := s.newBucketBackup(fromClient, toClient, id, bucket, opts)
	return s.updateBucketSettings(ctx, b, func(saved *bucketSettings, exists bool) error {
		if exists {
			sourceHasObjects, err := hasObjects(ctx, b.from, b.fromBucket, "", false)
			if err != nil {
				return fmt.Errorf("unable to list source bucket: %w", err)
			}
			if !sourceHasObjects {
				// the source can be a new bucket created to restore this backup
				zerolog.Ctx(ctx).Warn().Msg("only versioning is updated in the backup: the source bucket is empty")
				if versioning.Status == "" {
					return nil
				}
				return b.saveVersioning(ctx, saved, versioning)
			}
		}
		for _, save := range []func(context.Context, *bucketSettings) error{b.saveTags, b.saveCORS, b.saveACL, b.saveLifecycle, b.savePolicy, b.saveSSE} {
			if err := save(ctx, saved); err != nil {
				return err
			}
		}
		return b.saveVersioning(ctx, saved, versioning)
	})
}

func (s *svc) backupBucketEvent(ctx context.Context, id entity.UniversalReplicationID, bucket string, opts copy.Options, getMethod, putMethod s3.Method,
	save func(*bucketBackup, context.Context, *bucketSettings) error) error {
	logger := zerolog.Ctx(ctx)
	if err := s.rateLimit(ctx, id.FromStorage(), s3.ListObjects, getMethod); err != nil {
		logger.Debug().Err(err).Str(log.Storage, id.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, id.ToStorage(), s3.ListObjects, s3.GetObject, putMethod); err != nil {
		logger.Debug().Err(err).Str(log.Storage, id.ToStorage()).Msg("rate limit error")
		return err
	}
	fromClient, toClient, err := s.getClients(ctx, id.User(), id.FromStorage(), id.ToStorage())
	if err != nil {
		return err
	}
	b := s.newBucketBackup(fromClient, toClient, id, bucket, opts)
	err = s.updateBucketSettings(ctx, b, func(saved *bucketSettings, exists bool) error {
		if !exists {
			// settings are saved when the backup of the bucket starts
			logger.Info().Msg("skip bucket settings update: the backup bucket has no settings yet")
			return errSettingsNotSaved
		}
		isLost, err := b.isSourceLost(ctx)
		if err != nil {
			return err
		}
		if isLost {
			logger.Warn().Msg("bucket settings are not updated in the backup: the source bucket is empty, but its backup is not")
			return nil
		}
		return save(b, ctx, saved)
	})
	if errors.Is(err, errSettingsNotSaved) {
		return nil
	}
	return err
}

var errSettingsNotSaved = errors.New("bucket settings are not saved yet")

// update runs under the lock of the backup bucket and must read the source itself, so that the last writer has the
// latest values.
func (s *svc) updateBucketSettings(ctx context.Context, b *bucketBackup, update func(saved *bucketSettings, exists bool) error) error {
	lock, err := s.bucketLocker.Lock(ctx, entity.NewBucketLockID(b.id.ToStorage(), b.toBucket))
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return lock.Do(ctx, bucketSettingsLockInterval, func() error {
		before, err := b.loadSettings(ctx)
		if err != nil {
			return err
		}
		settings, err := decodeBucketSettings(before)
		if err != nil {
			return err
		}
		if err := update(&settings, before != nil); err != nil {
			return err
		}
		after, err := json.Marshal(settings)
		if err != nil {
			return fmt.Errorf("unable to encode bucket settings: %w", err)
		}
		if bytes.Equal(before, after) {
			return nil
		}

		if b.opts.Encryption != nil {
			return b.opts.WriteBackupSettings(ctx, b.id, objstore.WrapS3common(b.to), b.toBucket, after, b.status)
		}
		return b.writeSettings(ctx, after)
	})
}

func decodeBucketSettings(data []byte) (res bucketSettings, err error) {
	if data == nil {
		return res, nil
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return res, fmt.Errorf("unable to decode saved bucket settings: %w", err)
	}
	return res, nil
}

// Encrypted rollback writes the verified settings bytes without encrypting them again.
func (b *bucketBackup) writeSettings(ctx context.Context, data []byte) error {
	contentType := "application/json"
	if b.opts.Encryption != nil {
		contentType = "application/octet-stream"
	}

	client := objstore.WrapS3common(b.to)
	err := client.PutObject(ctx, b.toBucket, b.settingsKey(), bytes.NewReader(data), uint64(len(data)), objstore.WithContentType(contentType))
	if err != nil {
		return fmt.Errorf("unable to save bucket settings: %w", err)
	}
	return nil
}

func (b *bucketBackup) settingsKey() string {
	return replication.BackupSettingsKey(b.prefix)
}

func (b *bucketBackup) loadSettings(ctx context.Context) ([]byte, error) {
	if enc := b.opts.Encryption; enc != nil {
		return enc.ReadBackupSettings(ctx, objstore.WrapS3common(b.to), b.toBucket)
	}
	return b.readSettings(ctx)
}

// readSettings returns the original bytes for rollback, or nil if there is no settings object.
func (b *bucketBackup) readSettings(ctx context.Context) ([]byte, error) {
	body, _, _, err := b.to.S3().GetObjectStream(ctx, b.toBucket, b.settingsKey(), mclient.GetObjectOptions{})
	if err != nil {
		switch mclient.ToErrorResponse(err).Code {
		case mclient.NoSuchKey, mclient.NoSuchBucket:
			return nil, nil
		}
		return nil, fmt.Errorf("unable to get saved bucket settings: %w", err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("unable to read saved bucket settings: %w", err)
	}
	return data, nil
}

// isSourceLost tells whether the source bucket looks like a new one that replaced the backed up bucket.
func (b *bucketBackup) isSourceLost(ctx context.Context) (bool, error) {
	sourceHasObjects, err := hasObjects(ctx, b.from, b.fromBucket, "", false)
	if err != nil {
		return false, fmt.Errorf("unable to list source bucket: %w", err)
	}
	if sourceHasObjects {
		return false, nil
	}
	backupHasObjects, err := hasObjects(ctx, b.to, b.toBucket, b.prefix, false)
	if err != nil {
		return false, fmt.Errorf("unable to list backup bucket: %w", err)
	}
	return backupHasObjects, nil
}

// hasObjects ignores objects under ignorePrefix, which is empty or ends with '/'.
// It lists one directory level of the prefix at a time, so its cost does not depend on the number of ignored objects.
func hasObjects(ctx context.Context, client s3client.Client, bucket, ignorePrefix string, withVersions bool) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dir := ""
	for {
		subdir := ignorePrefix[:len(dir)+strings.Index(ignorePrefix[len(dir):], "/")+1]
		for object := range client.S3().ListObjects(ctx, bucket, mclient.ListObjectsOptions{Prefix: dir, WithVersions: withVersions, MaxKeys: 10}) {
			if object.Err != nil {
				return false, object.Err
			}
			if object.Key != subdir {
				return true, nil
			}
		}
		if subdir == ignorePrefix || ctx.Err() != nil {
			return false, ctx.Err()
		}
		dir = subdir
	}
}

func (b *bucketBackup) saveTags(ctx context.Context, saved *bucketSettings) error {
	if !features.Tagging(ctx) {
		return nil
	}
	var bucketTags map[string]string
	fromTags, err := b.from.S3().GetBucketTagging(ctx, b.fromBucket)
	switch {
	case err == nil:
		bucketTags = fromTags.ToMap()
	case strings.Contains(mclient.ToErrorResponse(err).Code, "NoSuchTagSet"):
	default:
		return retryOrLog(ctx, err, "bucket tags are not backed up: unable to get them")
	}

	if err := b.check(ctx); err != nil {
		return err
	}
	saved.Tags = nil
	if len(bucketTags) == 0 {
		err = b.to.S3().RemoveBucketTagging(ctx, b.toBucket)
		return retryOrLog(ctx, err, "unable to remove tags of the backup bucket")
	}
	err = b.to.S3().SetBucketTagging(ctx, b.toBucket, fromTags)
	if err != nil {
		saved.Tags = bucketTags
	}
	return retryOrLog(ctx, err, "the backup storage rejected bucket tags: saving them in the settings object")
}

func (b *bucketBackup) saveCORS(ctx context.Context, saved *bucketSettings) error {
	config, err := b.from.S3().GetBucketCors(ctx, b.fromBucket)
	if err != nil {
		return retryOrLog(ctx, err, "bucket CORS is not backed up: unable to get it")
	}
	saved.CORS = nil
	if config == nil {
		// a storage without CORS support can take the DELETE for a bucket delete
		current, err := b.to.S3().GetBucketCors(ctx, b.toBucket)
		if err == nil && current != nil {
			if err := b.check(ctx); err != nil {
				return err
			}
			err = b.to.S3().SetBucketCors(ctx, b.toBucket, nil)
		}
		return retryOrLog(ctx, err, "unable to remove CORS of the backup bucket")
	}
	if err := b.check(ctx); err != nil {
		return err
	}
	err = b.to.S3().SetBucketCors(ctx, b.toBucket, config)
	if err != nil {
		saved.CORS = config.CORSRules
	}
	return retryOrLog(ctx, err, "the backup storage rejected bucket CORS: saving it in the settings object")
}

func (b *bucketBackup) saveACL(ctx context.Context, saved *bucketSettings) error {
	if !features.ACL(ctx) {
		return nil
	}
	acl, err := b.from.AWS().GetBucketAcl(ctx, &awss3.GetBucketAclInput{Bucket: &b.fromBucket})
	if err != nil {
		return retryOrLog(ctx, err, "bucket ACL is not backed up: unable to get it")
	}
	if s3.IsMinIOPlaceholderACL(acl.Owner, acl.Grants) {
		saved.ACL = nil
		return nil
	}
	saved.ACL = &types.AccessControlPolicy{Owner: acl.Owner, Grants: acl.Grants}
	return nil
}

func (b *bucketBackup) saveLifecycle(ctx context.Context, saved *bucketSettings) error {
	if !features.Lifecycle(ctx) {
		return nil
	}
	// the lifecycle type of the MinIO client holds only one transition per rule
	lifecycle, err := b.from.AWS().GetBucketLifecycleConfiguration(ctx, &awss3.GetBucketLifecycleConfigurationInput{Bucket: &b.fromBucket})
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr.ErrorCode() == noSuchLifecycleConfiguration {
		saved.Lifecycle = nil
		return nil
	}
	if err != nil {
		return retryOrLog(ctx, err, "bucket lifecycle is not backed up: unable to get it")
	}
	saved.Lifecycle = lifecycle.Rules
	return nil
}

func (b *bucketBackup) savePolicy(ctx context.Context, saved *bucketSettings) error {
	if !features.Policy(ctx) {
		return nil
	}
	policy, err := b.from.S3().GetBucketPolicy(ctx, b.fromBucket)
	if err != nil {
		return retryOrLog(ctx, err, "bucket policy is not backed up: unable to get it")
	}
	saved.Policy = policy
	return nil
}

func (b *bucketBackup) saveSSE(ctx context.Context, saved *bucketSettings) error {
	if features.SSE(ctx) == dom.SSEModeNone {
		return nil
	}
	rule, err := getBucketSSE(ctx, b.from, b.fromBucket)
	if err != nil {
		return retryOrLog(ctx, err, "bucket default encryption is not backed up: unable to get it")
	}
	saved.SSE = nil
	if sseAlgorithm(rule) != "" {
		saved.SSE = &rule
	}
	return nil
}

func (b *bucketBackup) saveVersioning(ctx context.Context, saved *bucketSettings, versioning mclient.BucketVersioningConfiguration) error {
	if !features.Versioning(ctx) {
		return nil
	}
	saved.Versioning = ""
	if versioning.Status == "" {
		return nil
	}
	err := b.to.S3().SetBucketVersioning(ctx, b.toBucket, versioning)
	if err != nil {
		data, marshalErr := xml.Marshal(versioning)
		if marshalErr != nil {
			return fmt.Errorf("unable to encode bucket versioning: %w", marshalErr)
		}
		saved.Versioning = string(data)
	}
	return retryOrLog(ctx, err, "the backup storage rejected bucket versioning: saving it in the settings object")
}

func retryOrLog(ctx context.Context, err error, msg string) error {
	if err == nil {
		return nil
	}
	if isRetryable(ctx, err) {
		return fmt.Errorf("%s: %w", msg, err)
	}
	zerolog.Ctx(ctx).Warn().Err(err).Msg(msg)
	return nil
}

func isRetryable(ctx context.Context, err error) bool {
	return ctx.Err() != nil || isTemporaryS3Err(err) || isTemporaryAWSErr(err) || s3client.AwsErrRetry(err)
}

func isTemporaryAWSErr(err error) bool {
	resp, ok := errors.AsType[*smithyhttp.ResponseError](err)
	return ok && isTemporaryStatus(resp.HTTPStatusCode())
}

func isTemporaryStatus(status int) bool {
	return status == http.StatusTooManyRequests || (status >= http.StatusInternalServerError && status != http.StatusNotImplemented)
}

// isTemporaryS3Err is for errors of the MinIO client. Any other answer of the storage means that it rejects the request.
func isTemporaryS3Err(err error) bool {
	if _, ok := errors.AsType[*url.Error](err); ok || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	resp, ok := errors.AsType[mclient.ErrorResponse](err)
	if !ok {
		return false
	}
	return isTemporaryStatus(resp.StatusCode)
}

// deleteBackupBucket returns an error and removes nothing if the bucket has objects that are not of Chorus.
func (s *svc) deleteBackupBucket(ctx context.Context, b *bucketBackup) error {
	lock, err := s.bucketLocker.Lock(ctx, entity.NewBucketLockID(b.id.ToStorage(), b.toBucket))
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return lock.Do(ctx, bucketSettingsLockInterval, func() error {
		versioning, err := b.to.S3().GetBucketVersioning(ctx, b.toBucket)
		if err != nil {
			return fmt.Errorf("unable to get backup bucket versioning: %w", err)
		}
		// not every storage can list versions
		withVersions := versioning.Status != ""
		notEmpty, err := hasObjects(ctx, b.to, b.toBucket, b.prefix, withVersions)
		if err != nil {
			return fmt.Errorf("unable to list backup bucket: %w", err)
		}
		if notEmpty {
			return errors.New("unable to delete backup bucket: it still has objects")
		}

		var settings []byte
		if enc := b.opts.Encryption; enc != nil {
			settings, err = enc.BackupSettingsForRollback(ctx, objstore.WrapS3common(b.to), b.toBucket)
		} else {
			settings, err = b.readSettings(ctx)
		}
		if err != nil {
			return err
		}

		if _, err := b.removeObjects(ctx, withVersions, func(key string) bool { return key != b.settingsKey() }); err != nil {
			return err
		}
		attempted, err := b.removeObjects(ctx, withVersions, func(key string) bool { return key == b.settingsKey() })
		if err == nil {
			err = b.check(ctx)
		}
		if err == nil {
			err = b.to.S3().RemoveBucket(ctx, b.toBucket)
		}
		if err != nil && attempted && settings != nil {
			// e.g. an object was copied after the check
			if restoreErr := b.writeSettings(context.WithoutCancel(ctx), settings); restoreErr != nil {
				return errors.Join(err, restoreErr)
			}
		}
		return err
	})
}

func (b *bucketBackup) removeObjects(ctx context.Context, withVersions bool, match func(key string) bool) (attempted bool, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for object := range b.to.S3().ListObjects(ctx, b.toBucket, mclient.ListObjectsOptions{Prefix: b.prefix, Recursive: true, WithVersions: withVersions}) {
		if object.Err != nil {
			return attempted, fmt.Errorf("unable to list Chorus objects in backup bucket: %w", object.Err)
		}
		if !match(object.Key) {
			continue
		}
		if err := b.check(ctx); err != nil {
			return attempted, err
		}
		attempted = true
		err := b.to.S3().RemoveObject(ctx, b.toBucket, object.Key, mclient.RemoveObjectOptions{VersionID: object.VersionID})
		if err != nil {
			return attempted, fmt.Errorf("unable to delete %q from backup bucket: %w", object.Key, err)
		}
	}
	return attempted, ctx.Err()
}
