// Copyright 2025 Clyso GmbH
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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"

	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/util"
)

// TODO:
// swift client metrics
const (
	CChorusSourceVersionIDMetaHeader = "x-amz-meta-chorus-source-version-id"

	CRGWVersionMigrationQueryParam = "rgwx-version-id"
)

type Bucket struct {
	Storage string
	Bucket  string
}

func NewBucket(storage string, bucket string) Bucket {
	return Bucket{
		Storage: storage,
		Bucket:  bucket,
	}
}

type File struct {
	Storage string
	Bucket  string
	Name    string
	Version string
}

func NewVersionedFile(storage string, bucket string, name string, version string) File {
	return File{
		Storage: storage,
		Bucket:  bucket,
		Name:    name,
		Version: version,
	}
}

func NewFile(storage string, bucket string, name string) File {
	return File{
		Storage: storage,
		Bucket:  bucket,
		Name:    name,
	}
}

type ObjectInfo struct {
	LastModified time.Time
	Key          string
	VersionID    string
	Etag         string
	StorageClass string
	Size         uint64
}

type CopySvc interface {
	GetVersionInfo(ctx context.Context, user string, to File) ([]entity.ObjectVersionInfo, error)
	ClearDestination(ctx context.Context, user string, to File, versioned bool) error
	GetLastMigratedVersionInfo(ctx context.Context, user string, to File) (entity.ObjectVersionInfo, error)
	CopyObject(ctx context.Context, user string, from File, to File) error
	CopyACLs(ctx context.Context, user string, from File, to File) error
}

var _ CopySvc = (*S3CopySvc)(nil)

type S3CopySvc struct {
	credsSvc       objstore.CredsService
	clientRegistry objstore.Clients
	metricsSvc     metrics.WorkerService
}

func NewS3CopySvc(credsSvc objstore.CredsService, clientRegistry objstore.Clients, metricsSvc metrics.WorkerService) *S3CopySvc {
	return &S3CopySvc{
		credsSvc:       credsSvc,
		clientRegistry: clientRegistry,
		metricsSvc:     metricsSvc,
	}
}

func (r *S3CopySvc) GetVersionInfo(ctx context.Context, user string, to File) ([]entity.ObjectVersionInfo, error) {
	storageClient, err := r.clientRegistry.AsCommon(ctx, to.Storage, user)
	if err != nil {
		return nil, fmt.Errorf("unable to get %s storage client: %w", to.Storage, err)
	}
	objects := storageClient.ObjectVersions(ctx, to.Bucket, to.Name)

	result := []entity.ObjectVersionInfo{}
	for object, err := range objects {
		if err != nil {
			return nil, fmt.Errorf("unable to list versions: %w", err)
		}

		info := entity.ObjectVersionInfo{
			Version: object.VersionID,
			Size:    uint64(object.Size),
		}

		result = append(result, info)
	}

	return result, nil
}

func (r *S3CopySvc) GetLastMigratedVersionInfo(ctx context.Context, user string, to File) (entity.ObjectVersionInfo, error) {
	toClient, err := r.clientRegistry.AsS3(ctx, to.Storage, user)
	if err != nil {
		return entity.ObjectVersionInfo{}, fmt.Errorf("unable to get to client: %w", err)
	}
	objectStat, err := toClient.S3().StatObject(ctx, to.Bucket, to.Name, minio.StatObjectOptions{})
	if err != nil {
		var errorResp minio.ErrorResponse
		ok := errors.As(err, &errorResp)
		if !ok {
			return entity.ObjectVersionInfo{}, fmt.Errorf("unable to cast error to s3 error %w", err)
		}

		if errorResp.StatusCode != http.StatusNotFound {
			return entity.ObjectVersionInfo{}, fmt.Errorf("unexpected s3 error %w", err)
		}

		// Ceph has a bug, not returning delete marker header, check with list as last resort
		toStorage, err := r.credsSvc.GetS3Address(to.Storage)
		if err != nil {
			return entity.ObjectVersionInfo{}, fmt.Errorf("unable to get to storage address: %w", err)
		}
		if !objectStat.IsDeleteMarker && toStorage.Provider == s3.ProviderCeph {
			objectIter := toClient.S3().ListObjectsIter(ctx, to.Bucket, minio.ListObjectsOptions{
				Prefix:       to.Name,
				WithVersions: true,
				MaxKeys:      1,
			})

			objects := slices.Collect(objectIter)
			if len(objects) != 0 && objects[0].Err != nil {
				return entity.ObjectVersionInfo{}, fmt.Errorf("unable to list to object versions: %w", objects[0].Err)
			}
			// the prefix also matches objects with longer names listed after the object versions
			if len(objects) == 0 || objects[0].Key != to.Name {
				return entity.ObjectVersionInfo{}, dom.ErrNotFound
			}

			return entity.ObjectVersionInfo{
				DeleteMarker: true,
				// TODO address after Ceph fix
				// Version: objects[0].VersionID,
				// Size: uint64(objects[0].Size),
			}, nil
		}

		if !objectStat.IsDeleteMarker {
			return entity.ObjectVersionInfo{}, dom.ErrNotFound
		}

		return entity.ObjectVersionInfo{
			DeleteMarker: true,
			// TODO address after Ceph fix
			// Version: objectStat.VersionID,
		}, nil
	}

	sourceVersionID := objectStat.Metadata.Get(CChorusSourceVersionIDMetaHeader)

	if sourceVersionID == "" {
		return entity.ObjectVersionInfo{}, dom.ErrInvalidArg
	}

	return entity.ObjectVersionInfo{
		Version: sourceVersionID,
		Size:    uint64(objectStat.Size),
	}, nil
}

// TODO this potentially can be a part of common client or its common application
// also, maybe split common client interface into client base (provider specific methods) and common client
// (implementing same logic with the use of base methods)
func (r *S3CopySvc) ClearDestination(ctx context.Context, user string, to File, versioned bool) error {
	toClient, err := r.clientRegistry.AsCommon(ctx, to.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get common to client: %w", err)
	}

	if !versioned {
		if err := toClient.RemoveObject(ctx, to.Bucket, to.Name); err != nil {
			return fmt.Errorf("unable to remove object: %w", err)
		}
		return nil
	}

	objectIter := toClient.ObjectVersions(ctx, to.Bucket, to.Name)

	listErrs := []error{}
	namesAndVersions := []objstore.NameAndVersion{}
	for object, err := range objectIter {
		if err != nil {
			listErrs = append(listErrs, fmt.Errorf("unable to list version: %w", err))
			continue
		}
		namesAndVersions = append(namesAndVersions, objstore.NameAndVersion{
			Name:    object.Key,
			Version: object.VersionID,
		})
	}

	removeErrs := toClient.RemoveVersionedObjects(ctx, to.Bucket, namesAndVersions)

	if len(listErrs) > 0 || len(removeErrs) > 0 {
		joinErr := errors.Join(errors.Join(listErrs...), errors.Join(removeErrs...))
		return fmt.Errorf("unable to delete object versions: %w", joinErr)
	}

	return nil
}

func (r *S3CopySvc) CopyObject(ctx context.Context, user string, from File, to File) error {
	fromClient, err := r.clientRegistry.AsS3(ctx, from.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get from client: %w", err)
	}
	toClient, err := r.clientRegistry.AsS3(ctx, to.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get to client: %w", err)
	}

	fromObjectStat, err := fromClient.S3().StatObject(ctx, from.Bucket, from.Name, minio.GetObjectOptions{
		VersionID: from.Version,
	})
	if err != nil {
		switch {
		case from.Version != "" && fromObjectStat.IsDeleteMarker:
			// delete marker version is replicated below
		case from.Version != "" && isNotFound(err):
			// Ceph RGW answers a delete marker version with 404 and without the delete marker header:
			// tell it apart from a missing version by the object versions list.
			isDeleteMarker, listErr := r.isDeleteMarkerVersion(ctx, user, from)
			if listErr != nil {
				return fmt.Errorf("unable to list from object versions: %w", listErr)
			}
			if !isDeleteMarker {
				return dom.ErrNotFound
			}
			fromObjectStat.IsDeleteMarker = true
		case isNotFound(err):
			return dom.ErrNotFound
		case !fromObjectStat.IsDeleteMarker:
			return fmt.Errorf("unable to get from object stat: %w", err)
		}
	}

	toObjectPresent := true
	toObjectStat, err := toClient.S3().StatObject(ctx, to.Bucket, to.Name, minio.GetObjectOptions{
		VersionID: to.Version,
	})
	if err != nil {
		if !isNotFound(err) {
			return fmt.Errorf("unable to get to object stat: %w", err)
		}
		toObjectPresent = false
	}

	if toObjectPresent && fromObjectStat.ETag == toObjectStat.ETag && fromObjectStat.Size == toObjectStat.Size {
		return nil
	}

	if fromObjectStat.IsDeleteMarker {
		if err := toClient.S3().RemoveObject(ctx, to.Bucket, to.Name, minio.RemoveObjectOptions{}); err != nil {
			return fmt.Errorf("unable to replicate delete marker: %w", err)
		}
		return nil
	}

	fromObjectSize := fromObjectStat.Size

	ctx, span := otel.Tracer("").Start(ctx, "copy.CopyToWithVersion")
	span.SetAttributes(attribute.String("bucket", from.Bucket), attribute.String("object", from.Name),
		attribute.String("version", from.Version),
		attribute.String("from", from.Storage), attribute.String("to", to.Storage), attribute.Int64("size", fromObjectSize))
	defer span.End()

	toStorage, err := r.credsSvc.GetS3Address(to.Storage)
	if err != nil {
		return fmt.Errorf("unable to get to storage address: %w", err)
	}
	provider := toStorage.Provider

	putObjectOpts := minio.PutObjectOptions{
		UserMetadata: fromObjectStat.UserMetadata,
		ContentType:  fromObjectStat.ContentType,
	}
	applyStandardHeaders(&putObjectOpts, fromObjectStat)

	if features.Tagging(ctx) {
		putObjectOpts.UserTags = fromObjectStat.UserTags
		// AWS S3 and MinIO answer HeadObject with x-amz-tagging-count only, never with
		// the X-Amz-Tagging header minio-go needs to fill UserTags, so the stat has
		// no tags even when the object is tagged. Fetch them explicitly in that case.
		if len(putObjectOpts.UserTags) == 0 && fromObjectStat.UserTagCount > 0 {
			objTags, err := fromClient.S3().GetObjectTagging(ctx, from.Bucket, from.Name, minio.GetObjectTaggingOptions{VersionID: from.Version})
			if err != nil {
				if isNotFound(err) {
					return dom.ErrNotFound
				}
				return fmt.Errorf("unable to get from object tags: %w", err)
			}
			putObjectOpts.UserTags = objTags.ToMap()
		}
	}

	if to.Version != "" {
		putObjectOpts.UserMetadata[CChorusSourceVersionIDMetaHeader] = to.Version

		switch provider {
		case s3.ProviderCeph:
			putObjectOpts.Internal.CustomQueryParams = url.Values{
				CRGWVersionMigrationQueryParam: []string{to.Version},
			}
		case s3.ProviderMinIO:
			// minio will accept only uuid as a version id
			if _, err := uuid.Parse(to.Version); err == nil {
				putObjectOpts.Internal.SourceVersionID = to.Version
			}
		default:
		}
	}

	zerolog.Ctx(ctx).
		Debug().
		Str("file_size", util.ByteCountSI(fromObjectSize)).
		Msg("starting obj copy")

	r.metricsSvc.WorkerInProgressBytesInc(ctx, fromObjectSize)
	defer r.metricsSvc.WorkerInProgressBytesDec(ctx, fromObjectSize)
	fromObject, err := fromClient.S3().GetObject(ctx, from.Bucket, from.Name, minio.GetObjectOptions{
		VersionID: from.Version,
	})
	if err != nil {
		return fmt.Errorf("unable to get from object: %w", err)
	}
	defer fromObject.Close()
	// the source object can be deleted after the initial stat
	stat, err := fromObject.Stat()
	if err != nil {
		if isNotFound(err) {
			return dom.ErrNotFound
		}
		return fmt.Errorf("unable to stat from object: %w", err)
	}
	if stat.Size == 0 {
		// workaround for e2e test test/object_test.go TestApi_Object_Folder
		putObjectOpts.DisableContentSha256 = true
	}
	if !toStorage.IsSecure {
		// workaround for big objects in e2e tests TODO: investigate
		putObjectOpts.DisableContentSha256 = true
	}
	source := &sourceReader{obj: fromObject}
	var body io.Reader = source
	if stat.Size >= resumeMinSize {
		resumed := newResumeReader(ctx, io.NopCloser(source), stat.Size, func(offset int64) (io.ReadCloser, error) {
			opts := minio.GetObjectOptions{VersionID: from.Version}
			if err := opts.SetRange(offset, 0); err != nil {
				return nil, err
			}
			if stat.ETag != "" {
				// the rest must belong to the same content the copy started with
				if err := opts.SetMatchETag(stat.ETag); err != nil {
					return nil, err
				}
			}
			zerolog.Ctx(ctx).Warn().Int64("offset", offset).Int64("size", stat.Size).
				Msg("source object read interrupted: resuming from offset")
			obj, err := fromClient.S3().GetObject(ctx, from.Bucket, from.Name, opts)
			if err != nil {
				return nil, err
			}
			// keep reading through source so that its error still tells a deleted source object
			source.obj = obj
			return struct {
				io.Reader
				io.Closer
			}{source, obj}, nil
		})
		defer resumed.Close()
		body = resumed
	}
	info, err := toClient.S3().PutObject(ctx, to.Bucket, to.Name, body, stat.Size, putObjectOpts)
	if err != nil {
		if isNotFound(source.err) {
			return dom.ErrNotFound
		}
		return fmt.Errorf("unable to upload object: %w", err)
	}
	if info.VersionID != "" {
		to.Version = info.VersionID
	}

	if features.ACL(ctx) {
		if err := r.CopyACLs(ctx, user, from, to); err != nil {
			return fmt.Errorf("unable to copy acl %w", err)
		}
	}

	return nil
}

// sourceReader keeps the source read error to tell it apart from a destination write error.
// It hides minio.Object.ReadAt so PutObject reads sequentially.
type sourceReader struct {
	obj *minio.Object
	err error
}

func (r *sourceReader) Read(p []byte) (int, error) {
	n, err := r.obj.Read(p)
	r.setErr(err)
	return n, err
}

// Seek allows PutObject to retry the upload.
func (r *sourceReader) Seek(offset int64, whence int) (int64, error) {
	n, err := r.obj.Seek(offset, whence)
	r.setErr(err)
	return n, err
}

func (r *sourceReader) setErr(err error) {
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
}

func (r *S3CopySvc) isDeleteMarkerVersion(ctx context.Context, user string, file File) (bool, error) {
	client, err := r.clientRegistry.AsCommon(ctx, file.Storage, user)
	if err != nil {
		return false, fmt.Errorf("unable to get %s storage client: %w", file.Storage, err)
	}
	// the listing is read to the end: stopping it early leaks the minio-go listing goroutine
	isDeleteMarker := false
	for object, err := range client.ObjectVersions(ctx, file.Bucket, file.Name) {
		if errors.Is(err, objstore.ErrBucketDoesntExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if object.VersionID == file.Version {
			isDeleteMarker = object.IsDeleteMarker
		}
	}
	return isDeleteMarker, nil
}

func isNotFound(err error) bool {
	var errorResp minio.ErrorResponse
	return errors.As(err, &errorResp) && (errorResp.Code == minio.NoSuchKey || errorResp.StatusCode == http.StatusNotFound)
}

func (r *S3CopySvc) CopyACLs(ctx context.Context, user string, from File, to File) error {
	fromClient, err := r.clientRegistry.AsS3(ctx, from.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get from client: %w", err)
	}
	toClient, err := r.clientRegistry.AsS3(ctx, to.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get to client: %w", err)
	}
	// check if copy ACL supported for versioned objects with the same version ID
	toStorage, err := r.credsSvc.GetS3Address(to.Storage)
	if err != nil {
		return fmt.Errorf("unable to get to storage address: %w", err)
	}
	toProvider := toStorage.Provider
	isVersioned := from.Version != ""
	sameVersion := from.Version == to.Version
	if isVersioned && sameVersion && !toProvider.SupportsRetainVersionID() {
		// TODO: iterate over from/to versions and find "to" version with the same index(or eTag?) as "from" version???
		zerolog.Ctx(ctx).Warn().Msgf("skip object ACL sync: same version IDs on different storages not supported for provider %q", toProvider)
		return nil
	}

	fromACL, err := fromClient.AWS().GetObjectAclWithContext(ctx, &awss3.GetObjectAclInput{
		Bucket:    &from.Bucket,
		Key:       &from.Name,
		VersionId: &from.Version,
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return fmt.Errorf("unable to get from acl: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip object ACL sync due to get ACL err")
		return nil
	}

	toACL, err := toClient.AWS().GetObjectAclWithContext(ctx, &awss3.GetObjectAclInput{
		Bucket:    &to.Bucket,
		Key:       &to.Name,
		VersionId: &to.Version,
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return fmt.Errorf("unable to get to acl: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip object ACL sync due to get ACL err")
		return nil
	}

	var toOwnerID *string
	if toACL != nil && toACL.Owner != nil {
		toOwnerID = toACL.Owner.ID
	}

	_, err = toClient.AWS().PutObjectAclWithContext(ctx, &awss3.PutObjectAclInput{
		AccessControlPolicy: MapOwnersACL(fromACL.Owner, fromACL.Grants, toOwnerID, features.PreserveACLGrants(ctx)),
		Bucket:              &to.Bucket,
		Key:                 &to.Name,
		VersionId:           &to.Version,
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return fmt.Errorf("unable to put to acl: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip object ACL sync due to put ACL err")
		return nil
	}

	return nil
}

func MapOwnersACL(srcOwner *awss3.Owner, srcGrants []*awss3.Grant, dstOwner *string, preserveACLGrants bool) *awss3.AccessControlPolicy {
	destGrants := make([]*awss3.Grant, 0, len(srcGrants))
	for _, grant := range srcGrants {
		var destID *string
		if preserveACLGrants {
			destID = grant.Grantee.ID
		} else {
			destID = srcOwnerToDestOwner(grant.Grantee.ID, srcOwner.ID, dstOwner)
		}

		destGrant := &awss3.Grant{
			Grantee: &awss3.Grantee{
				ID:           destID,
				EmailAddress: grant.Grantee.EmailAddress,
				Type:         grant.Grantee.Type,
				URI:          grant.Grantee.URI,
				DisplayName:  grant.Grantee.DisplayName,
			},
			Permission: grant.Permission,
		}
		destGrants = append(destGrants, destGrant)
	}

	res := &awss3.AccessControlPolicy{
		Grants: destGrants,
	}
	if srcOwner != nil {
		res.Owner = &awss3.Owner{
			ID:          srcOwnerToDestOwner(srcOwner.ID, srcOwner.ID, dstOwner),
			DisplayName: srcOwner.DisplayName,
		}
	}

	return res
}

func srcOwnerToDestOwner(owner, srcBucketOwner, dstBucketOwner *string) *string {
	if owner == nil || *owner != *srcBucketOwner {
		return owner
	}
	return dstBucketOwner
}

func applyStandardHeaders(opts *minio.PutObjectOptions, stat minio.ObjectInfo) {
	opts.CacheControl = stat.Metadata.Get("Cache-Control")
	opts.ContentEncoding = stat.Metadata.Get("Content-Encoding")
	opts.ContentDisposition = stat.Metadata.Get("Content-Disposition")
	opts.ContentLanguage = stat.Metadata.Get("Content-Language")
	if !stat.Expires.IsZero() {
		opts.Expires = stat.Expires
	}
}
