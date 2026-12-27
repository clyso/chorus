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
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

const RGWOwnerQueryParam = s3.RGWOwnerQueryParam

// backupObject with force also copies an object that the backup already has.
func (r *S3CopySvc) backupObject(ctx context.Context, id entity.UniversalReplicationID, from, to File, resume Resume, force bool) error {
	fromClient, toClient, err := r.s3Clients(ctx, id.User(), from, to)
	if err != nil {
		return err
	}
	source, err := statSource(ctx, fromClient, from)
	if err != nil {
		return err
	}
	backup, isBackedUp, err := statDestination(ctx, toClient, to)
	if err != nil {
		return err
	}
	isVersionGiven := from.Version != ""
	pinVersion(&from, &source)

	mtime := source.LastModified
	if isBackedUp {
		// the initial backup copies only the latest version of a directory object
		isDir := source.Size == 0 && strings.HasSuffix(from.Name, "/")
		anyVersion := !isVersionGiven && (isDir || !isRealVersion(backup.VersionID))
		stored, err := r.unchangedBackup(ctx, toClient, to, source, backup, anyVersion)
		if err != nil || stored != nil && !force {
			return err
		}
		if stored != nil && !stored.MTime.IsZero() {
			// the source object can be a restored one
			mtime = stored.MTime
		}
	}
	if source.IsDeleteMarker {
		return r.copyDeleteMarker(ctx, toClient, from, to)
	}

	ctx, up, err := r.prepareUpload(ctx, id, fromClient, toClient, from, to, source)
	if err != nil {
		return err
	}
	defer up.finish()

	values := backupValues{
		UserMetadata: userMetadata(source.UserMetadata),
		VersionID:    source.VersionID,
		sourceValues: sourceValues{MTime: mtime, ETag: strings.Trim(source.ETag, `"`)},
	}
	if len(up.opts.UserTags) != 0 {
		isSupported, err := toClient.SupportsObjectTags(ctx, to.Bucket, to.Name)
		if err != nil {
			return err
		}
		if !isSupported {
			values.Tags, up.opts.UserTags = up.opts.UserTags, nil
		}
	}

	versionID := to.Version
	if up.provider == s3.ProviderCeph {
		versionID = realVersion(source.VersionID)
	}
	if versionID != "" {
		resume = keepVersionID(&up.opts, up.provider, versionID, resume)
	}
	acl, err := originalACL(ctx, fromClient, from)
	if err != nil {
		return err
	}
	b := &backupCopy{
		toClient:      toClient,
		unknownOwners: &r.unknownOwners,
		upload:        up.write,
		values:        values,
		prefix:        r.backupPrefix,
		provider:      up.provider,
		to:            to,
		resume:        resume,
	}
	return b.run(ctx, up.opts, acl)
}

// pinVersion makes content, tags and ACL come from the version of the metadata in stat.
func pinVersion(from *File, stat *minio.ObjectInfo) {
	if from.Version != "" {
		stat.VersionID = from.Version
	} else {
		from.Version = realVersion(stat.VersionID)
	}
}

// copyDeleteMarker keeps the ID of a delete marker between RGW storages. Other storages use other IDs.
func (r *S3CopySvc) copyDeleteMarker(ctx context.Context, toClient s3client.Client, from, to File) error {
	var opts minio.RemoveObjectOptions
	if isRealVersion(from.Version) {
		var err error
		opts.Internal.CustomQueryParams, err = r.markerParams(from, to)
		if err != nil {
			return err
		}
	}
	if err := toClient.S3().RemoveObject(ctx, to.Bucket, to.Name, opts); err != nil {
		return fmt.Errorf("unable to replicate delete marker: %w", err)
	}
	return nil
}

func (r *S3CopySvc) markerParams(from, to File) (url.Values, error) {
	for _, storage := range []string{from.Storage, to.Storage} {
		address, err := r.credsSvc.GetS3Address(storage)
		if err != nil {
			return nil, fmt.Errorf("unable to get address of storage %q: %w", storage, err)
		}
		if address.Provider != s3.ProviderCeph {
			return nil, nil
		}
	}
	return url.Values{CRGWVersionMigrationQueryParam: []string{from.Version}}, nil
}

type backupCopy struct {
	toClient      s3client.Client
	unknownOwners *sync.Map
	upload        uploadFunc
	values        backupValues
	prefix        string
	provider      s3.Provider
	to            File
	resume        Resume
}

// run stores what S3 cannot keep in the metadata of the object, or in a sidecar if it is too big.
func (b *backupCopy) run(ctx context.Context, opts minio.PutObjectOptions, acl *types.AccessControlPolicy) error {
	isOwnerDenied := false
	if grants, ok := s3.GrantHeaders(acl); ok && b.toClient.Capabilities().SystemUser && !b.isUnknownOwner(acl.Owner) {
		ok, err := b.writeAsOwner(ctx, opts, acl, grants)
		if ok {
			return err
		}
		isOwnerDenied = s3ErrCode(err) == minio.AccessDenied
	}

	b.values.setACL(acl)
	info, _, err := b.write(ctx, opts, nil)
	if err != nil || acl == nil {
		return err
	}
	if isOwnerDenied {
		// the same write without the owner is allowed, so the owner is the reason
		b.unknownOwners.Store(storageOwner{storage: b.to.Storage, owner: aws.ToString(acl.Owner.ID)}, nil)
	}
	b.to.Version = info.VersionID
	if err := putBackupACL(ctx, b.toClient, b.to, acl); err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("source ACL is saved as metadata, but not applied to the backup object")
	}
	return nil
}

func (b *backupCopy) isUnknownOwner(owner *types.Owner) bool {
	_, ok := b.unknownOwners.Load(storageOwner{storage: b.to.Storage, owner: aws.ToString(owner.ID)})
	return ok
}

// writeAsOwner returns false if the backup storage does not accept the owner and ACL of the source. The error is the reason then.
func (b *backupCopy) writeAsOwner(ctx context.Context, opts minio.PutObjectOptions, acl *types.AccessControlPolicy, grants map[string]string) (bool, error) {
	owner := aws.ToString(acl.Owner.ID)
	setOwner(&opts, owner)

	b.values.ACLOnObject = true
	info, resumed, err := b.write(ctx, opts, grants)
	// RGW answers with AccessDenied if it does not know the owner, and with NoSuchKey if it does not know a grantee.
	if code := s3ErrCode(err); code == minio.AccessDenied || code == minio.NoSuchKey {
		zerolog.Ctx(ctx).Warn().Err(err).Str("owner", owner).
			Msg("unable to keep owner and ACL of the object, a user may not exist on the backup storage: saving them as metadata")
		b.values.ACLOnObject = false
		return false, err
	}
	if err != nil || !resumed {
		return true, err
	}
	// The ACL was set when the upload was created. It can be different since then.
	b.to.Version = info.VersionID
	ok, err := putOwnerACL(ctx, b.toClient, b.to, acl)
	b.values.ACLOnObject = ok
	return ok || err != nil, err
}

func (b *backupCopy) write(ctx context.Context, opts minio.PutObjectOptions, grants map[string]string) (info minio.UploadInfo, resumed bool, err error) {
	metadata, sidecar, err := b.values.encode(metadataLimit(b.provider) - s3.MetadataSize(grants))
	if err != nil {
		return minio.UploadInfo{}, false, err
	}
	if sidecar != nil {
		name, ok := sidecarName(b.prefix, b.to.Name, b.values.VersionID)
		if ok {
			_, err := b.toClient.S3().PutObject(ctx, b.to.Bucket, name, bytes.NewReader(sidecar), int64(len(sidecar)),
				minio.PutObjectOptions{ContentType: "application/json"})
			if err != nil {
				return minio.UploadInfo{}, false, fmt.Errorf("unable to write sidecar: %w", err)
			}
		} else {
			zerolog.Ctx(ctx).Warn().Msg("source values are not backed up: they do not fit into metadata and the object name is too long for a sidecar")
			delete(metadata, sidecarMetaHeader)
			maps.Copy(metadata, b.values.UserMetadata)
		}
	}
	// minio-go sends the grant headers without the metadata prefix
	opts.UserMetadata = maps.Clone(metadata)
	maps.Copy(opts.UserMetadata, grants)

	info, resumed, err = b.upload(opts, b.resume)
	if err != nil || !resumed {
		return info, false, err
	}
	// The metadata was set when the upload was created. The values can be different since then.
	stat, err := b.toClient.S3().StatObject(ctx, b.to.Bucket, b.to.Name, minio.StatObjectOptions{VersionID: info.VersionID})
	if err != nil {
		return minio.UploadInfo{}, false, fmt.Errorf("unable to check metadata of a resumed upload: %w", err)
	}
	if sameMetadata(stat.UserMetadata, metadata) {
		return info, true, nil
	}
	zerolog.Ctx(ctx).Info().Msg("copying object again: source values changed after its upload was started")
	info, _, err = b.upload(opts, ResumeNever)
	return info, false, err
}

// originalACL returns nil if the ACL should not or cannot be backed up.
func originalACL(ctx context.Context, client s3client.Client, from File) (*types.AccessControlPolicy, error) {
	if !features.ACL(ctx) {
		return nil, nil
	}
	acl, err := client.AWS().GetObjectAcl(ctx, &awss3.GetObjectAclInput{
		Bucket:    &from.Bucket,
		Key:       &from.Name,
		VersionId: from.versionID(),
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return nil, fmt.Errorf("unable to get object ACL: %w", err)
		}
		zerolog.Ctx(ctx).Warn().Err(err).Msg(aclMessage(ctx, "object owner and ACL are not copied: unable to get them", "unable to get it from the backup"))
		return nil, nil
	}
	if s3.IsMinIOPlaceholderACL(acl.Owner, acl.Grants) {
		return nil, nil
	}
	return &types.AccessControlPolicy{Owner: acl.Owner, Grants: acl.Grants}, nil
}

func putBackupACL(ctx context.Context, client s3client.Client, to File, source *types.AccessControlPolicy) error {
	current, err := destinationACL(ctx, client, to)
	if err != nil || current == nil {
		return err
	}
	policy, err := s3.MapOwnersACL(source.Owner, source.Grants, current.Owner, features.PreserveACLGrants(ctx))
	if err != nil {
		return fmt.Errorf("unable to map object ACL: %w", err)
	}
	// the original owner can have no grant
	s3.GrantOwnerAccess(policy)
	return putACL(ctx, client, to, policy)
}

// putOwnerACL requires an object with the same owner as the source.
// It returns false if the storage does not accept the ACL.
func putOwnerACL(ctx context.Context, client s3client.Client, to File, acl *types.AccessControlPolicy) (bool, error) {
	_, err := client.AWS().PutObjectAcl(ctx, &awss3.PutObjectAclInput{
		AccessControlPolicy: acl,
		Bucket:              &to.Bucket,
		Key:                 &to.Name,
		VersionId:           to.versionID(),
	})
	if err == nil {
		return true, nil
	}
	if s3client.AwsErrRetry(err) {
		return false, fmt.Errorf("unable to put object ACL: %w", err)
	}
	zerolog.Ctx(ctx).Warn().Err(err).Msg(aclMessage(ctx, "the storage rejected the object ACL", aclRejected))
	return false, nil
}

// unchangedBackup returns the stored values of a backup object that is a copy of the source object, and nil if it is not.
// A restored source object has a new modification time, so an object with another one is compared by its metadata.
// anyVersion also accepts a copy of another source version with the same content, as a restored version can have a new ID.
func (r *S3CopySvc) unchangedBackup(ctx context.Context, client s3client.Client, to File, from, backup minio.ObjectInfo, anyVersion bool) (*backupValues, error) {
	if from.IsDeleteMarker || from.Size != backup.Size {
		return nil, nil
	}
	stored, err := decodeBackup(backup.UserMetadata)
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("copying object again: unable to read its stored source values")
		return nil, nil
	}
	if stored == nil {
		versionID := backup.Metadata.Get(CChorusSourceVersionIDMetaHeader)
		if _, hasSidecar := sidecarName(r.backupPrefix, from.Key, versionID); hasSidecar {
			return nil, nil
		}
		// not even a sidecar was possible
		stored = &backupValues{UserMetadata: userMetadata(backup.UserMetadata), VersionID: versionID, sourceValues: sourceValues{ETag: backup.ETag}}
	}
	isSame := sameVersion(stored.VersionID, from.VersionID)
	if isSame && isRealVersion(from.VersionID) {
		return stored, nil
	}
	// a copy in parts of another size has another ETag
	if !isSame && !anyVersion || from.ETag != stored.ETag && from.ETag != backup.ETag {
		return nil, nil
	}
	if isSame && stored.MTime.Equal(from.LastModified) {
		return stored, nil
	}
	if err := r.readSidecar(ctx, client, to, stored); err != nil {
		return nil, err
	}
	if stored.Partial {
		// the write of the object can have failed after its sidecar, but a lost sidecar is no reason to replace a version
		if anyVersion && isRealVersion(backup.VersionID) {
			return stored, nil
		}
		return nil, nil
	}
	if !sameObjectMetadata(from, from.UserMetadata, backup, stored.UserMetadata) {
		return nil, nil
	}
	return stored, nil
}

// readSidecar completes partial values. They stay partial if the sidecar is lost or does not belong to the object.
func (r *S3CopySvc) readSidecar(ctx context.Context, client s3client.Client, object File, values *backupValues) error {
	if !values.Partial {
		return nil
	}
	name, _ := sidecarName(r.backupPrefix, object.Name, values.VersionID)
	body, _, _, err := client.S3().GetObjectStream(ctx, object.Bucket, name, minio.GetObjectOptions{})
	if err != nil {
		if isNotFound(err) {
			zerolog.Ctx(ctx).Error().Str("sidecar", name).Msg("sidecar of a backup object is missing")
			return nil
		}
		return fmt.Errorf("unable to get sidecar: %w", err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		return fmt.Errorf("unable to read sidecar: %w", err)
	}
	if err := values.addSidecar(data); err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Str("sidecar", name).Msg("sidecar of a backup object cannot be used")
	}
	return nil
}

func (r *S3CopySvc) backupACL(ctx context.Context, id entity.UniversalReplicationID, fromClient, toClient s3client.Client, from, to File) error {
	systemUser := toClient.Capabilities().SystemUser
	if from.Version != "" && !systemUser {
		zerolog.Ctx(ctx).Warn().Msg(versionNotUpdated)
		return nil
	}
	acl, err := originalACL(ctx, fromClient, from)
	if err != nil || acl == nil {
		return err
	}
	source, stored, err := r.storedBackup(ctx, fromClient, toClient, from, to)
	if err != nil || stored == nil {
		return err
	}
	var current sourceValues
	current.setACL(acl)
	switch {
	case stored.Partial:
	case stored.hasACL():
		if stored.sameACL(current) {
			return nil
		}
	case stored.ACLOnObject && systemUser:
		if ok, err := putOwnerACL(ctx, toClient, to, acl); ok || err != nil {
			return err
		}
	}

	return r.backupChanged(ctx, id, toClient, from, to, source)
}

func (r *S3CopySvc) BackupTags(ctx context.Context, id entity.UniversalReplicationID, from, to File) (bool, error) {
	fromClient, toClient, err := r.s3Clients(ctx, id.User(), from, to)
	if err != nil {
		return false, err
	}
	isSupported, err := toClient.SupportsObjectTags(ctx, to.Bucket, to.Name)
	if err != nil || isSupported {
		return false, err
	}
	if from.Version != "" {
		zerolog.Ctx(ctx).Warn().Msg(versionNotUpdated)
		return true, nil
	}
	source, stored, err := r.storedBackup(ctx, fromClient, toClient, from, to)
	if err != nil || stored == nil {
		return true, err
	}
	current, err := sourceTags(ctx, fromClient, from, source)
	if err != nil {
		return true, err
	}
	if !stored.Partial && maps.Equal(stored.Tags, current) {
		return true, nil
	}
	return true, r.backupChanged(ctx, id, toClient, from, to, source)
}

// storedBackup returns the source object and the stored values of its copy, or nil values if there is no copy to update.
func (r *S3CopySvc) storedBackup(ctx context.Context, fromClient, toClient s3client.Client, from, to File) (minio.ObjectInfo, *backupValues, error) {
	logger := zerolog.Ctx(ctx)
	source, err := fromClient.S3().StatObject(ctx, from.Bucket, from.Name, minio.StatObjectOptions{VersionID: from.Version})
	if err != nil {
		if isNotFound(err) {
			return source, nil, nil
		}
		return source, nil, fmt.Errorf("unable to get from object stat: %w", err)
	}
	if from.Version != "" {
		source.VersionID = from.Version
	}
	backup, err := toClient.S3().StatObject(ctx, to.Bucket, to.Name, minio.StatObjectOptions{VersionID: to.Version})
	if err != nil {
		if isNotFound(err) {
			logger.Info().Msg("skip backup of changed ACL or tags: the object is not copied yet")
			return source, nil, nil
		}
		return source, nil, fmt.Errorf("unable to get to object stat: %w", err)
	}
	stored, err := r.unchangedBackup(ctx, toClient, to, source, backup, from.Version == "")
	if err != nil {
		return source, nil, err
	}
	if stored != nil && isRealVersion(backup.VersionID) && !sameVersion(stored.VersionID, source.VersionID) {
		// The source version is a restored one with a new ID, unless the source still has the version of the backup.
		_, err := fromClient.S3().StatObject(ctx, from.Bucket, from.Name, minio.StatObjectOptions{VersionID: cmp.Or(stored.VersionID, nullVersionID)})
		if err != nil && !isNotFound(err) {
			return source, nil, fmt.Errorf("unable to get from object stat: %w", err)
		}
		if err == nil {
			stored = nil
		}
	}
	if stored == nil {
		logger.Info().Msg("skip backup of changed ACL or tags: they are saved when the object is copied")
		return source, nil, nil
	}
	if err := r.readSidecar(ctx, toClient, to, stored); err != nil {
		return source, nil, err
	}
	return source, stored, nil
}

const versionNotUpdated = "changed ACL or tags are not backed up: they cannot be updated for an object version"

func (r *S3CopySvc) backupChanged(ctx context.Context, id entity.UniversalReplicationID, toClient s3client.Client, from, to File, source minio.ObjectInfo) error {
	isVersioned := isRealVersion(source.VersionID)
	if !isVersioned {
		versioning, err := toClient.S3().GetBucketVersioning(ctx, to.Bucket)
		if err != nil && !isNotImplemented(err) {
			return fmt.Errorf("unable to get backup bucket versioning: %w", err)
		}
		isVersioned = versioning.Enabled()
	}
	if isVersioned {
		zerolog.Ctx(ctx).Warn().Msg(versionNotUpdated)
		return nil
	}
	return r.backupObject(ctx, id, from, to, ResumeVerified, true)
}

func setOwner(opts *minio.PutObjectOptions, owner string) {
	params := maps.Clone(opts.Internal.CustomQueryParams)
	if params == nil {
		params = url.Values{}
	}
	params.Set(RGWOwnerQueryParam, owner)
	opts.Internal.CustomQueryParams = params
}

func isNotImplemented(err error) bool {
	var errorResp minio.ErrorResponse
	return errors.As(err, &errorResp) && errorResp.StatusCode == http.StatusNotImplemented
}
