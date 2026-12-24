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

package copy

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

// restoreObject does not resume uploads: an existing one can belong to a client.
func (r *S3CopySvc) restoreObject(ctx context.Context, id entity.UniversalReplicationID, from, to File) error {
	// the original version ID is stored in the backup object
	to.Version = ""
	fromClient, toClient, err := r.s3Clients(ctx, id.User(), from, to)
	if err != nil {
		return err
	}
	backup, err := statSource(ctx, fromClient, from)
	if err != nil {
		return err
	}
	var target minio.ObjectInfo
	var isPresent bool
	// versions are restored in order, and the caller skips those that the destination has
	if from.Version == "" {
		target, isPresent, err = statDestination(ctx, toClient, to)
		if err != nil {
			return err
		}
	}
	pinVersion(&from, &backup)
	saved, err := r.restoreValues(ctx, fromClient, from, backup)
	if err != nil {
		return err
	}
	if isPresent && restoreUnchanged(backup, saved, target) {
		to.Version = realVersion(target.VersionID)
		return restoreUnchangedObject(ctx, fromClient, toClient, from, to, saved)
	}
	if backup.IsDeleteMarker {
		return r.copyDeleteMarker(ctx, toClient, from, to)
	}

	ctx, up, err := r.prepareUpload(ctx, id, fromClient, toClient, from, to, backup)
	if err != nil {
		return err
	}
	defer up.finish()

	up.opts.UserMetadata = saved.UserMetadata
	if features.Tagging(ctx) && len(saved.Tags) != 0 {
		up.opts.UserTags = saved.Tags
	}
	if isRealVersion(saved.VersionID) && up.provider == s3.ProviderCeph {
		up.opts.Internal.CustomQueryParams = url.Values{CRGWVersionMigrationQueryParam: []string{saved.VersionID}}
	}
	acl, err := savedACL(ctx, fromClient, from, saved)
	if err != nil {
		return err
	}
	return uploadRestored(ctx, toClient, to, acl, up.opts, up.write)
}

// restoreValues returns partial values if a part of them cannot be read. The reason is logged.
func (r *S3CopySvc) restoreValues(ctx context.Context, client s3client.Client, backup File, stat minio.ObjectInfo) (*backupValues, error) {
	values, err := decodeBackup(stat.UserMetadata)
	if err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("source values of a backup object cannot be used")
	}
	if values == nil {
		return &backupValues{
			UserMetadata: userMetadata(stat.UserMetadata),
			sourceValues: sourceValues{ETag: stat.ETag},
			Partial:      err != nil,
		}, nil
	}
	if err := r.readSidecar(ctx, client, backup, values); err != nil {
		return nil, err
	}
	return values, nil
}

func restoreUnchanged(backup minio.ObjectInfo, values *backupValues, target minio.ObjectInfo) bool {
	if target.Size == backup.Size && isRealVersion(values.VersionID) && target.VersionID == values.VersionID {
		return true
	}
	if target.Size != backup.Size || target.ETag != values.ETag && target.ETag != backup.ETag {
		return false
	}
	if values.Partial || values.MTime.Equal(target.LastModified) {
		// partial values must not replace metadata of the same content
		return true
	}
	return sameObjectMetadata(target, target.UserMetadata, backup, values.UserMetadata)
}

// savedACL returns nil if owner and ACL of the source object are unknown.
func savedACL(ctx context.Context, client s3client.Client, backup File, values *backupValues) (*types.AccessControlPolicy, error) {
	switch {
	case !features.ACL(ctx):
		return nil, nil
	case values.hasACL():
		return values.acl(), nil
	case values.ACLOnObject:
		return originalACL(ctx, client, backup)
	case values.Partial:
		zerolog.Ctx(ctx).Warn().Msg("object ACL is not restored: the saved values of the object are missing or cannot be read")
	}
	return nil, nil
}

// restoreUnchangedObject sets the values that can change without a new copy of the object.
func restoreUnchangedObject(ctx context.Context, fromClient, toClient s3client.Client, from, to File, values *backupValues) error {
	if err := restoreTags(ctx, toClient, to, values.Tags); err != nil {
		return err
	}
	acl, err := savedACL(ctx, fromClient, from, values)
	if err != nil || acl == nil {
		return err
	}
	return putRestoredACL(ctx, toClient, to, acl)
}

func restoreTags(ctx context.Context, client s3client.Client, to File, saved map[string]string) error {
	if !features.Tagging(ctx) || len(saved) == 0 {
		return nil
	}
	current, err := client.AWS().GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: &to.Bucket, Key: &to.Name, VersionId: to.versionID()})
	if err == nil {
		currentTags := map[string]string{}
		for _, tag := range current.TagSet {
			currentTags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
		}
		if maps.Equal(currentTags, saved) {
			return nil
		}
		tagSet := make([]types.Tag, 0, len(saved))
		for key, value := range saved {
			tagSet = append(tagSet, types.Tag{Key: aws.String(key), Value: aws.String(value)})
		}
		_, err = client.AWS().PutObjectTagging(ctx, &awss3.PutObjectTaggingInput{
			Bucket: &to.Bucket, Key: &to.Name, VersionId: to.versionID(), Tagging: &types.Tagging{TagSet: tagSet},
		})
	}
	if s3client.AwsErrRetry(err) {
		return fmt.Errorf("unable to restore object tags: %w", err)
	}
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("object tags are not restored: the storage rejected them")
	}
	return nil
}

func putRestoredACL(ctx context.Context, client s3client.Client, to File, original *types.AccessControlPolicy) error {
	current, err := destinationACL(ctx, client, to)
	if err != nil || current == nil {
		return err
	}
	policy, err := MapAccessibleACL(original, current.Owner)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("object ACL is not restored: unable to map it")
		return nil
	}
	if isSameACL(policy, current) {
		return nil
	}
	return putACL(ctx, client, to, policy)
}

// uploadRestored keeps the original owner if the storage allows it. Otherwise, the original owner gets access with the ACL.
func uploadRestored(ctx context.Context, client s3client.Client, to File, acl *types.AccessControlPolicy, opts minio.PutObjectOptions, upload uploadFunc) error {
	if acl != nil && acl.Owner != nil && aws.ToString(acl.Owner.ID) != "" && client.Capabilities().SystemUser {
		ok, err := restoreAsOwner(ctx, client, to, acl, opts, upload)
		if ok || err != nil {
			return err
		}
	}
	info, _, err := upload(opts, ResumeNever)
	if err != nil || acl == nil {
		return err
	}
	to.Version = info.VersionID
	return putRestoredACL(ctx, client, to, acl)
}

// restoreAsOwner returns false if the storage does not know the owner.
func restoreAsOwner(ctx context.Context, client s3client.Client, to File, acl *types.AccessControlPolicy, opts minio.PutObjectOptions, upload uploadFunc) (bool, error) {
	owner := aws.ToString(acl.Owner.ID)
	setOwner(&opts, owner)
	metadata := opts.UserMetadata
	grants, withGrants := grantHeaders(acl)
	withGrants = withGrants && metadataSize(metadata)+metadataSize(grants) <= cephMetadataLimit
	if withGrants {
		opts.UserMetadata = map[string]string{}
		maps.Copy(opts.UserMetadata, metadata)
		maps.Copy(opts.UserMetadata, grants)
	}
	info, _, err := upload(opts, ResumeNever)
	isACLRejected := withGrants && s3ErrCode(err) == minio.NoSuchKey
	if isACLRejected {
		zerolog.Ctx(ctx).Warn().Err(err).Str("owner", owner).Msg("object ACL is not restored: a user in it may not exist on the storage")
		opts.UserMetadata = metadata
		_, _, err = upload(opts, ResumeNever)
	}
	if s3ErrCode(err) == minio.AccessDenied {
		zerolog.Ctx(ctx).Warn().Err(err).Str("owner", owner).Msg("object owner is not restored: the user may not exist on the storage")
		return false, nil
	}
	if err != nil || withGrants {
		return true, err
	}
	to.Version = info.VersionID
	_, err = putOwnerACL(ctx, client, to, acl)
	return true, err
}

// MatchVersions compares version histories without relying on version IDs, which can change on a restore.
// It returns the last version of the source that the destination has, dom.ErrNotFound if the destination has no versions,
// and dom.ErrInvalidArg if its history is different. A backup can have older versions that the source does not have.
// In a restore, it also sets the saved ACLs and tags of the versions that the destination has.
func (r *S3CopySvc) MatchVersions(ctx context.Context, user string, from File, to File) (entity.ObjectVersionInfo, error) {
	fromClient, toClient, err := r.s3Clients(ctx, user, from, to)
	if err != nil {
		return entity.ObjectVersionInfo{}, err
	}
	// versions are restored only after versioning was enabled on the destination
	versioned := xctx.GetReplicationMode(ctx) == entity.ModeRestore
	if !versioned {
		versioned, err = r.IsBucketVersioned(ctx, user, NewBucket(to.Storage, to.Bucket))
		if err != nil {
			return entity.ObjectVersionInfo{}, fmt.Errorf("unable to get to bucket versioning: %w", err)
		}
	}
	var toVersions []objstore.CommonObjectInfo
	if versioned {
		toVersions, err = objectHistory(ctx, toClient, to)
		if err != nil {
			return entity.ObjectVersionInfo{}, fmt.Errorf("unable to list to object versions: %w", err)
		}
	} else {
		// the bucket keeps only the latest version, and its storage may not support the listing
		latest, err := toClient.S3().StatObject(ctx, to.Bucket, to.Name, minio.StatObjectOptions{})
		if err != nil && !isNotFound(err) {
			return entity.ObjectVersionInfo{}, fmt.Errorf("unable to get to object stat: %w", err)
		}
		if err == nil {
			toVersions = []objstore.CommonObjectInfo{{Size: uint64(latest.Size), Etag: latest.ETag}}
		}
	}
	if len(toVersions) == 0 {
		return entity.ObjectVersionInfo{}, dom.ErrNotFound
	}
	fromVersions, err := objectHistory(ctx, fromClient, from)
	if err != nil {
		return entity.ObjectVersionInfo{}, fmt.Errorf("unable to list from object versions: %w", err)
	}
	if !versioned {
		fromVersions = fromVersions[max(0, len(fromVersions)-1):]
	}

	for count := min(len(fromVersions), len(toVersions)); count > 0; count-- {
		skipped := len(toVersions) - count
		if skipped > 0 && xctx.GetReplicationMode(ctx) == entity.ModeRestore {
			break
		}
		same := true
		for i := 0; i < count && same; i++ {
			same, err = r.isSameVersion(ctx, fromClient, toClient, from, to, fromVersions[i], toVersions[skipped+i])
			if err != nil {
				return entity.ObjectVersionInfo{}, err
			}
		}
		if same {
			if xctx.GetReplicationMode(ctx) == entity.ModeRestore {
				if err := r.restoreUnchangedVersions(ctx, fromClient, toClient, from, to, fromVersions[:count], toVersions); err != nil {
					return entity.ObjectVersionInfo{}, err
				}
			}
			last := fromVersions[count-1]
			return entity.ObjectVersionInfo{Version: last.VersionID, Size: last.Size}, nil
		}
	}
	return entity.ObjectVersionInfo{}, dom.ErrInvalidArg
}

func (r *S3CopySvc) restoreUnchangedVersions(ctx context.Context, fromClient, toClient s3client.Client, from, to File, fromVersions, toVersions []objstore.CommonObjectInfo) error {
	if !features.ACL(ctx) && !features.Tagging(ctx) {
		return nil
	}
	for i, version := range fromVersions {
		if version.IsDeleteMarker {
			continue
		}
		from.Version, to.Version = version.VersionID, toVersions[i].VersionID
		stat, err := fromClient.S3().StatObject(ctx, from.Bucket, from.Name, minio.StatObjectOptions{VersionID: from.Version})
		if err != nil {
			return fmt.Errorf("unable to get from object stat: %w", err)
		}
		values, err := r.restoreValues(ctx, fromClient, from, stat)
		if err != nil {
			return err
		}
		if err := restoreUnchangedObject(ctx, fromClient, toClient, from, to, values); err != nil {
			return err
		}
	}
	return nil
}

// objectHistory returns the oldest version first.
func objectHistory(ctx context.Context, client s3client.Client, file File) ([]objstore.CommonObjectInfo, error) {
	var res []objstore.CommonObjectInfo
	for version, err := range objstore.WrapS3common(client).ObjectVersions(ctx, file.Bucket, file.Name) {
		if err != nil {
			return nil, err
		}
		res = append(res, version)
	}
	slices.Reverse(res)
	return res, nil
}

func (r *S3CopySvc) isSameVersion(ctx context.Context, fromClient, toClient s3client.Client, from, to File, fromVersion, toVersion objstore.CommonObjectInfo) (bool, error) {
	if fromVersion.IsDeleteMarker || toVersion.IsDeleteMarker {
		return fromVersion.IsDeleteMarker == toVersion.IsDeleteMarker, nil
	}
	if fromVersion.Size != toVersion.Size {
		return false, nil
	}
	if isRealVersion(fromVersion.VersionID) && fromVersion.VersionID == toVersion.VersionID {
		return true, nil
	}
	from.Version, to.Version = fromVersion.VersionID, toVersion.VersionID
	fromStat, err := fromClient.S3().StatObject(ctx, from.Bucket, from.Name, minio.StatObjectOptions{VersionID: from.Version})
	if err != nil {
		return false, fmt.Errorf("unable to get from object stat: %w", err)
	}
	toStat, err := toClient.S3().StatObject(ctx, to.Bucket, to.Name, minio.StatObjectOptions{VersionID: to.Version})
	if err != nil {
		return false, fmt.Errorf("unable to get to object stat: %w", err)
	}
	fromStat.VersionID, toStat.VersionID = from.Version, to.Version
	if xctx.GetReplicationMode(ctx) != entity.ModeRestore {
		stored, err := r.unchangedBackup(ctx, toClient, to, fromStat, toStat, true)
		return stored != nil, err
	}
	saved, err := r.restoreValues(ctx, fromClient, from, fromStat)
	if err != nil {
		return false, err
	}
	return restoreUnchanged(fromStat, saved, toStat), nil
}
