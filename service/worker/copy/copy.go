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
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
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

	CRGWVersionMigrationQueryParam = s3.RGWVersionQueryParam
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
	IsBucketVersioned(ctx context.Context, user string, bucket Bucket) (bool, error)
	GetLastMigratedVersionInfo(ctx context.Context, user string, to File) (entity.ObjectVersionInfo, error)
	MatchVersions(ctx context.Context, user string, from File, to File) (entity.ObjectVersionInfo, error)
	// PrepareVersion returns nil if the source version is gone.
	PrepareVersion(ctx context.Context, id entity.UniversalReplicationID, from, to File, replace bool) (*PreparedVersion, error)
	CopyACLs(ctx context.Context, id entity.UniversalReplicationID, from File, to File) error
	// BackupTags saves changed tags of a backed up object if the backup storage does not support tags. Otherwise, it returns false.
	BackupTags(ctx context.Context, id entity.UniversalReplicationID, from File, to File) (bool, error)
}

var _ CopySvc = (*S3CopySvc)(nil)

// PreparedVersion reuses the clients and source metadata checked before removal.
// When ClearDestination is set, the caller must confirm lock ownership before
// clearing the history and again before Write.
type PreparedVersion struct {
	ClearDestination func() error
	Write            func() error
}

// Options belong to one copy attempt. The caller owns Target and keeps it
// open for the duration of the destination lock.
type Options struct {
	Generation int64
	Encryption *Encryption
	Target     *ObjectTarget
	Resume     Resume
}

type Resume int

const (
	// ResumeVerified continues an upload of source parts left by a previous
	// attempt only if the parts check out against the source ETag.
	ResumeVerified Resume = iota
	// ResumeNever always starts a new upload and aborts it if the copy fails.
	ResumeNever
)

// ReplicationStatusFunc returns the status of a replication, empty if it does not exist.
type ReplicationStatusFunc func(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error)

type S3CopySvc struct {
	credsSvc          objstore.CredsService
	clientRegistry    objstore.Clients
	metricsSvc        metrics.WorkerService
	replicationStatus ReplicationStatusFunc
	// unknownOwners has a storageOwner for each source owner that a backup storage does not know.
	unknownOwners   sync.Map
	backupPrefix    string
	partConcurrency int
}

type storageOwner struct {
	storage string
	owner   string
}

func NewS3CopySvc(partConcurrency int, credsSvc objstore.CredsService, clientRegistry objstore.Clients, metricsSvc metrics.WorkerService,
	replicationStatus ReplicationStatusFunc, backupPrefix string) *S3CopySvc {
	return &S3CopySvc{
		credsSvc:          credsSvc,
		clientRegistry:    clientRegistry,
		metricsSvc:        metricsSvc,
		replicationStatus: replicationStatus,
		backupPrefix:      backupPrefix,
		partConcurrency:   partConcurrency,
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

// IsBucketVersioned returns false if versioning is suspended.
func (r *S3CopySvc) IsBucketVersioned(ctx context.Context, user string, bucket Bucket) (bool, error) {
	client, err := r.clientRegistry.AsCommon(ctx, bucket.Storage, user)
	if err != nil {
		return false, fmt.Errorf("unable to get %s storage client: %w", bucket.Storage, err)
	}
	return client.IsBucketVersioned(ctx, bucket.Bucket)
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
	if sourceVersionID == "" && xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		// copied before versioning was enabled on the source
		if stored, err := decodeBackup(objectStat.UserMetadata); err == nil && stored != nil {
			sourceVersionID = nullVersionID
		}
	}

	if sourceVersionID == "" {
		return entity.ObjectVersionInfo{}, dom.ErrInvalidArg
	}

	return entity.ObjectVersionInfo{
		Version: sourceVersionID,
		Size:    uint64(objectStat.Size),
	}, nil
}

func prepareVersionRemoval(ctx context.Context, toClient objstore.Common, to File) (func() error, error) {
	objectIter := toClient.ObjectVersions(ctx, to.Bucket, to.Name)
	namesAndVersions := []objstore.NameAndVersion{}
	for object, err := range objectIter {
		if err != nil {
			return nil, fmt.Errorf("unable to list object versions: %w", err)
		}
		namesAndVersions = append(namesAndVersions, objstore.NameAndVersion{
			Name:    object.Key,
			Version: object.VersionID,
		})
	}

	return func() error {
		zerolog.Ctx(ctx).Info().Msg("copying all object versions again: the destination has a different history")
		var removeErrs []error
		if xctx.GetReplicationMode(ctx) == entity.ModeRestore {
			// RGW applies the privileges of a system user to single deletes only
			for _, object := range namesAndVersions {
				if err := toClient.RemoveObject(ctx, to.Bucket, object.Name, objstore.WithVersionID(object.Version)); err != nil {
					removeErrs = append(removeErrs, err)
				}
			}
		} else {
			removeErrs = toClient.RemoveVersionedObjects(ctx, to.Bucket, namesAndVersions)
		}

		if len(removeErrs) > 0 {
			return fmt.Errorf("unable to delete object versions: %w", errors.Join(removeErrs...))
		}
		return nil
	}, nil
}

func (r *S3CopySvc) CopyObjectWithOptions(ctx context.Context, id entity.UniversalReplicationID, from, to File, opts Options) error {
	if opts.Encryption == nil {
		return r.CopyObject(ctx, id, from, to, opts.Resume)
	}

	c, err := opts.encryptedCopy(from, to)
	if err != nil {
		return err
	}

	fromClient, toClient, err := r.commonClients(ctx, id.User(), from, to)
	if err != nil {
		return err
	}

	info, err := fromClient.ObjectInfo(ctx, from.Bucket, from.Name)
	if err != nil {
		return fmt.Errorf("unable to get from object stat: %w", err)
	}
	if info.IsDeleteMarker {
		return dom.ErrNotFound
	}

	from.Version = info.VersionID
	ctx, span := startCopySpan(ctx, from, to, int64(info.Size))
	defer span.End()
	r.metricsSvc.WorkerInProgressBytesInc(ctx, int64(info.Size))
	defer r.metricsSvc.WorkerInProgressBytesDec(ctx, int64(info.Size))

	src := storedObject{
		client: fromClient,
		bucket: from.Bucket,
		info:   *info,
	}
	authorize := func() error {
		return opts.CheckReplication(ctx, id, r.replicationStatus)
	}

	mode := opts.Encryption.Mode
	var acl *dom.ObjectACL
	if mode == entity.ModeRestore {
		if c.target == nil || c.target.stream == nil || c.target.stream.properties.Backup == nil {
			return fmt.Errorf("%w: missing backup properties", dom.ErrInvalidArg)
		}
		if err := c.target.source.checkRevision(*info); err != nil {
			return err
		}
		if features.ACL(ctx) {
			acl = c.target.stream.properties.Backup.ACL
		}
		if features.Tagging(ctx) {
			c.write.Tags = c.target.stream.properties.Backup.Tags
		}
	} else if features.ACL(ctx) {
		acl, err = ReadObjectACL(ctx, fromClient, from)
		if err != nil {
			return err
		}
	}

	if features.Tagging(ctx) && c.write.Tags == nil {
		c.write.Tags, err = src.tags(ctx)
		if err != nil {
			return err
		}
	}

	if mode != entity.ModeMigration {
		c.write.ACL = acl
		return c.backupObject(ctx, src, toClient, to, mode, authorize)
	}

	written, err := c.transfer(ctx, src, toClient, to, authorize)
	if err != nil {
		return err
	}

	to.Version = written.VersionID
	if err := ApplyObjectACL(ctx, toClient, to, acl, authorize); err != nil {
		return fmt.Errorf("unable to copy object ACL: %w", err)
	}
	return nil
}

type objectCopy struct {
	fromClient s3client.Client
	toClient   s3client.Client
	source     minio.ObjectInfo
}

func (r *S3CopySvc) prepareCopy(ctx context.Context, user string, from, to File, skipMissing bool) (*objectCopy, error) {
	fromClient, toClient, err := r.s3Clients(ctx, user, from, to)
	if err != nil {
		return nil, err
	}

	source, err := statSource(ctx, fromClient, from)
	if skipMissing && missingSourceVersion(ctx, from, err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &objectCopy{
		fromClient: fromClient,
		toClient:   toClient,
		source:     source,
	}, nil
}

func missingSourceVersion(ctx context.Context, from File, err error) bool {
	if !errors.Is(err, dom.ErrNotFound) {
		return false
	}
	zerolog.Ctx(ctx).Info().Str(log.ObjectVer, from.Version).Msg("skip object version copy: version missing in source")
	return true
}

func (r *S3CopySvc) PrepareVersion(ctx context.Context, id entity.UniversalReplicationID, from, to File, replace bool) (*PreparedVersion, error) {
	c, err := r.prepareCopy(ctx, id.User(), from, to, true)
	if err != nil || c == nil {
		return nil, err
	}

	version := &PreparedVersion{}
	if replace {
		version.ClearDestination, err = prepareVersionRemoval(ctx, objstore.WrapS3common(c.toClient), to)
		if err != nil {
			return nil, err
		}
	}

	version.Write = func() error {
		err := r.copyObject(ctx, id, from, to, c, ResumeVerified)
		if missingSourceVersion(ctx, from, err) {
			return nil
		}
		return err
	}
	return version, nil
}

func (r *S3CopySvc) CopyObject(ctx context.Context, id entity.UniversalReplicationID, from, to File, resume Resume) error {
	c, err := r.prepareCopy(ctx, id.User(), from, to, false)
	if err != nil {
		return err
	}
	return r.copyObject(ctx, id, from, to, c, resume)
}

func (r *S3CopySvc) copyObject(ctx context.Context, id entity.UniversalReplicationID, from, to File, c *objectCopy, resume Resume) error {
	switch xctx.GetReplicationMode(ctx) {
	case entity.ModeBackup:
		return r.backupObject(ctx, id, from, to, c, resume, false)
	case entity.ModeRestore:
		return r.restoreObject(ctx, id, from, to, c)
	default:
		return r.migrateObject(ctx, id, from, to, c, resume)
	}
}

func (r *S3CopySvc) migrateObject(ctx context.Context, id entity.UniversalReplicationID, from, to File, c *objectCopy, resume Resume) error {
	fromClient := c.fromClient
	toClient := c.toClient
	fromObjectStat := c.source

	toObjectStat, toObjectPresent, err := r.statDestination(ctx, toClient, to)
	if err != nil {
		return err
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

	ctx, up, err := r.prepareUpload(ctx, id, fromClient, toClient, from, to, fromObjectStat)
	if err != nil {
		return err
	}
	defer up.finish()

	if to.Version != "" {
		up.opts.UserMetadata[CChorusSourceVersionIDMetaHeader] = to.Version
		resume = keepVersionID(&up.opts, up.provider, to.Version, resume)
	}
	info, _, err := up.write(up.opts, resume)
	if err != nil {
		return err
	}
	if info.VersionID != "" {
		to.Version = info.VersionID
	}

	if features.ACL(ctx) {
		// Keep the clients that performed the upload. A retry can skip an
		// already copied object before it gets another chance to set the ACL.
		if err := copyObjectACL(ctx, fromClient, toClient, from, to, up.provider); err != nil {
			return fmt.Errorf("unable to copy object ACL: %w", err)
		}
	}

	return nil
}

func (r *S3CopySvc) s3Clients(ctx context.Context, user string, from, to File) (fromClient, toClient s3client.Client, err error) {
	fromClient, err = r.clientRegistry.AsS3(ctx, from.Storage, user)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get from client: %w", err)
	}
	toClient, err = r.clientRegistry.AsS3(ctx, to.Storage, user)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get to client: %w", err)
	}
	return fromClient, toClient, nil
}

func (r *S3CopySvc) commonClients(ctx context.Context, user string, from, to File) (objstore.Common, objstore.Common, error) {
	client := func(storage string) (objstore.Common, error) {
		c, err := r.clientRegistry.AsCommon(ctx, storage, user)
		if errors.Is(err, dom.ErrNotFound) {
			return nil, fmt.Errorf("%w: missing client for storage %q", dom.ErrCredentialsUnavailable, storage)
		}
		return c, err
	}

	fromClient, err := client(from.Storage)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get from client: %w", err)
	}
	toClient, err := client(to.Storage)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get to client: %w", err)
	}
	return fromClient, toClient, nil
}

// statSource returns dom.ErrNotFound if the object does not exist. A given version can be a delete marker.
func statSource(ctx context.Context, fromClient s3client.Client, from File) (minio.ObjectInfo, error) {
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
			isDeleteMarker, listErr := isDeleteMarkerVersion(ctx, objstore.WrapS3common(fromClient), from)
			if listErr != nil {
				return minio.ObjectInfo{}, fmt.Errorf("unable to list from object versions: %w", listErr)
			}
			if !isDeleteMarker {
				return minio.ObjectInfo{}, dom.ErrNotFound
			}
			fromObjectStat.IsDeleteMarker = true
		case isNotFound(err):
			return minio.ObjectInfo{}, dom.ErrNotFound
		case !fromObjectStat.IsDeleteMarker:
			return minio.ObjectInfo{}, fmt.Errorf("unable to get from object stat: %w", err)
		}
	}
	return fromObjectStat, nil
}

func (r *S3CopySvc) statDestination(ctx context.Context, toClient s3client.Client, to File) (stat minio.ObjectInfo, exists bool, err error) {
	if isRealVersion(to.Version) && !isUUID(to.Version) {
		address, err := r.credsSvc.GetS3Address(to.Storage)
		if errors.Is(err, dom.ErrNotFound) {
			return minio.ObjectInfo{}, false, fmt.Errorf("%w: missing S3 configuration for storage %q", dom.ErrInvalidStorageConfig, to.Storage)
		}
		if err != nil {
			return minio.ObjectInfo{}, false, fmt.Errorf("unable to get address of storage %q: %w", to.Storage, err)
		}

		// MinIO cannot store this ID. Comparing the latest version instead could
		// skip a different revision with the same contents.
		if address.Provider == s3.ProviderMinIO {
			return minio.ObjectInfo{}, false, nil
		}
	}

	stat, err = toClient.S3().StatObject(ctx, to.Bucket, to.Name, minio.GetObjectOptions{
		VersionID: to.Version,
	})
	if err != nil {
		if !isNotFound(err) {
			return minio.ObjectInfo{}, false, fmt.Errorf("unable to get to object stat: %w", err)
		}
		return minio.ObjectInfo{}, false, nil
	}
	return stat, true, nil
}

type uploadFunc func(opts minio.PutObjectOptions, resume Resume) (info minio.UploadInfo, resumed bool, err error)

type objectUpload struct {
	write uploadFunc
	// finish must be called when the object and its ACL are copied.
	finish   func()
	provider s3.Provider
	opts     minio.PutObjectOptions
}

// prepareUpload also returns the context of the trace span of the copy.
func (r *S3CopySvc) prepareUpload(ctx context.Context, id entity.UniversalReplicationID, fromClient, toClient s3client.Client, from, to File,
	fromObjectStat minio.ObjectInfo) (_ context.Context, _ *objectUpload, err error) {
	fromObjectSize := fromObjectStat.Size

	ctx, span := startCopySpan(ctx, from, to, fromObjectSize)
	defer func() {
		if err != nil {
			span.End()
		}
	}()

	toStorage, err := r.credsSvc.GetS3Address(to.Storage)
	if err != nil {
		return ctx, nil, fmt.Errorf("unable to get to storage address: %w", err)
	}

	putObjectOpts := minio.PutObjectOptions{
		UserMetadata: fromObjectStat.UserMetadata,
		ContentType:  fromObjectStat.ContentType,
	}
	applyStandardHeaders(&putObjectOpts, fromObjectStat)

	if features.Tagging(ctx) {
		putObjectOpts.UserTags, err = sourceTags(ctx, fromClient, from, fromObjectStat)
		if err != nil {
			return ctx, nil, err
		}
	}

	if fromObjectSize == 0 {
		// workaround for e2e test test/object_test.go TestApi_Object_Folder
		putObjectOpts.DisableContentSha256 = true
	}
	if !toStorage.IsSecure {
		// workaround for big objects in e2e tests TODO: investigate
		putObjectOpts.DisableContentSha256 = true
	}

	src := source{
		client:  fromClient,
		bucket:  from.Bucket,
		name:    from.Name,
		version: from.Version,
		etag:    strings.Trim(fromObjectStat.ETag, `"`),
		size:    fromObjectSize,
	}
	objLayout, err := planLayout(fromObjectSize, src.etag)
	if err != nil {
		return ctx, nil, err
	}
	if objLayout.mode == sourceParts {
		objLayout, err = src.probeParts(ctx, objLayout)
		if err != nil {
			return ctx, nil, err
		}
	}

	zerolog.Ctx(ctx).
		Debug().
		Str("file_size", util.ByteCountSI(fromObjectSize)).
		Str("copy_mode", objLayout.mode.String()).
		Int("parts", objLayout.parts).
		Msg("starting obj copy")

	r.metricsSvc.WorkerInProgressBytesInc(ctx, fromObjectSize)
	return ctx, &objectUpload{
		write: func(opts minio.PutObjectOptions, resume Resume) (minio.UploadInfo, bool, error) {
			return r.upload(ctx, id, src, toClient, to, objLayout, opts, resume)
		},
		finish: func() {
			r.metricsSvc.WorkerInProgressBytesDec(ctx, fromObjectSize)
			span.End()
		},
		provider: toStorage.Provider,
		opts:     putObjectOpts,
	}, nil
}

func sourceTags(ctx context.Context, fromClient s3client.Client, from File, stat minio.ObjectInfo) (map[string]string, error) {
	// AWS S3 and MinIO answer HeadObject with x-amz-tagging-count only, never with
	// the X-Amz-Tagging header minio-go needs to fill UserTags, so the stat has
	// no tags even when the object is tagged. Fetch them explicitly in that case.
	if len(stat.UserTags) != 0 || stat.UserTagCount == 0 {
		return stat.UserTags, nil
	}
	objTags, err := fromClient.S3().GetObjectTagging(ctx, from.Bucket, from.Name, minio.GetObjectTaggingOptions{VersionID: from.Version})
	if err != nil {
		if isNotFound(err) {
			return nil, dom.ErrNotFound
		}
		return nil, fmt.Errorf("unable to get from object tags: %w", err)
	}
	return objTags.ToMap(), nil
}

func isUUID(versionID string) bool {
	_, err := uuid.Parse(versionID)
	return err == nil
}

func keepVersionID(opts *minio.PutObjectOptions, provider s3.Provider, versionID string, resume Resume) Resume {
	switch provider {
	case s3.ProviderCeph:
		opts.Internal.CustomQueryParams = url.Values{
			CRGWVersionMigrationQueryParam: []string{versionID},
		}
	case s3.ProviderMinIO:
		if isUUID(versionID) {
			opts.Internal.SourceVersionID = versionID
			// MinIO fixes the version ID at upload creation, so an upload made for another version cannot be reused
			return ResumeNever
		}
	default:
	}
	return resume
}

func (r *S3CopySvc) upload(ctx context.Context, id entity.UniversalReplicationID, src source, toClient s3client.Client, to File,
	objLayout layout, putObjectOpts minio.PutObjectOptions, resume Resume) (info minio.UploadInfo, resumed bool, err error) {
	mc := &multipartCopy{
		src:             src,
		dst:             toClient,
		bucket:          to.Bucket,
		name:            to.Name,
		layout:          objLayout,
		opts:            putObjectOpts,
		resume:          resume,
		partConcurrency: r.partConcurrency,
		// a switch archives the replication when it routes clients to the destination
		clientsUpload: func(ctx context.Context) (bool, error) {
			_, status, err := r.replicationStatus(ctx, id)
			return status.IsArchived, err
		},
	}
	if objLayout.mode == singlePut {
		info, err = copySingle(ctx, src, toClient, to.Bucket, to.Name, putObjectOpts)
		if errors.Is(err, errSourceCut) && ctx.Err() == nil && src.size > 0 {
			// the source cannot serve the whole object in one response: copy it in ranges and accept another ETag
			zerolog.Ctx(ctx).Warn().Err(err).Msg("copying object by ranges, the destination ETag will differ from the source")
			err = errLayoutUnsupported
		}
	} else {
		info, err = mc.run(ctx)
	}
	if errors.Is(err, errLayoutUnsupported) {
		zerolog.Ctx(ctx).Info().Err(err).Msg("copying object by ranges")
		if mc.layout, err = rangeLayout(src.size); err == nil {
			info, err = mc.run(ctx)
		}
	}
	return info, mc.resumed, err
}

func startCopySpan(ctx context.Context, from, to File, fromObjectSize int64) (context.Context, trace.Span) {
	ctx, span := otel.Tracer("").Start(ctx, "copy.CopyToWithVersion")
	span.SetAttributes(attribute.String("bucket", from.Bucket), attribute.String("object", from.Name),
		attribute.String("version", from.Version),
		attribute.String("from", from.Storage), attribute.String("to", to.Storage), attribute.Int64("size", fromObjectSize))
	return ctx, span
}

// CheckReplication checks the original policy immediately before publishing
// or removing protected data. The storage direction reverses on restore.
func (opts Options) CheckReplication(ctx context.Context, id entity.UniversalReplicationID, current ReplicationStatusFunc) error {
	if opts.Encryption == nil {
		return nil
	}
	generation, status, err := current(ctx, id)
	if err != nil {
		return fmt.Errorf("%w: unable to verify replication before upload", dom.ErrStorageUnavailable)
	}
	if status.CreatedAt.IsZero() || status.ArchivedAt != nil || generation != opts.Generation ||
		status.Mode != opts.Encryption.Mode || status.Encryption == nil || *status.Encryption != opts.Encryption.Options {
		return fmt.Errorf("%w: replication changed during the copy", dom.ErrPolicy)
	}
	return nil
}

// copySingle uses a single PUT so that the destination ETag stays the MD5 of the content.
func copySingle(ctx context.Context, src source, dst s3client.Client, bucket, name string, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	opts.DisableMultipart = true
	delay := partRetryDelay
	for attempt := 1; ; attempt++ {
		info, err := putSingle(ctx, src, dst, bucket, name, opts)
		if err == nil || attempt == partAttempts || !retryablePartErr(ctx, err) {
			return info, err
		}
		zerolog.Ctx(ctx).Debug().Err(err).Int("attempt", attempt).Msg("retrying object copy")
		select {
		case <-ctx.Done():
			return info, err
		case <-time.After(delay):
		}
		delay *= 2
	}
}

func putSingle(ctx context.Context, src source, dst s3client.Client, bucket, name string, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	body, info, _, err := src.get(ctx, src.getOptions())
	if err != nil {
		return minio.UploadInfo{}, err
	}
	defer body.Close()
	reader := &sourceReader{r: body, remaining: info.Size}
	uploadInfo, err := dst.S3().PutObject(ctx, bucket, name, reader, info.Size, opts)
	if reader.err != nil {
		return minio.UploadInfo{}, fmt.Errorf("%w: %w", errSourceCut, reader.err)
	}
	if err != nil {
		return minio.UploadInfo{}, fmt.Errorf("unable to upload object: %w", err)
	}
	return uploadInfo, nil
}

func isDeleteMarkerVersion(ctx context.Context, client objstore.Common, file File) (bool, error) {
	// Drain the listing so the minio-go producer can exit.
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

// CopyACLs resolves current clients for an independent ACL task. Client lookup
// failures wrap dom.ErrS3ClientLookup so the worker can apply its retry policy.
func (r *S3CopySvc) CopyACLs(ctx context.Context, id entity.UniversalReplicationID, from File, to File) error {
	user := id.User()
	fromClient, err := r.clientRegistry.AsS3(ctx, from.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get source client for storage %q: %w: %w", from.Storage, dom.ErrS3ClientLookup, err)
	}

	toClient, err := r.clientRegistry.AsS3(ctx, to.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to get destination client for storage %q: %w: %w", to.Storage, dom.ErrS3ClientLookup, err)
	}

	if xctx.GetReplicationMode(ctx) == entity.ModeBackup {
		return r.backupACL(ctx, id, fromClient, toClient, from, to)
	}

	toStorage, err := r.credsSvc.GetS3Address(to.Storage)
	if err != nil {
		return fmt.Errorf("unable to get destination storage address for object ACL: %w", err)
	}

	return copyObjectACL(ctx, fromClient, toClient, from, to, toStorage.Provider)
}

func copyObjectACL(ctx context.Context, fromClient, toClient s3client.Client, from, to File, toProvider s3.Provider) error {
	isVersioned := from.Version != ""
	sameVersion := from.Version == to.Version
	if isVersioned && sameVersion && !toProvider.SupportsRetainVersionID() {
		// TODO: iterate over from/to versions and find "to" version with the same index(or eTag?) as "from" version???
		zerolog.Ctx(ctx).Warn().Msgf("skip object ACL sync: same version IDs on different storages not supported for provider %q", toProvider)
		return nil
	}

	fromACL, err := ReadObjectACL(ctx, objstore.WrapS3common(fromClient), from)
	if err != nil {
		return err
	}
	return ApplyObjectACL(ctx, objstore.WrapS3common(toClient), to, fromACL, nil)
}

func ReadObjectACL(ctx context.Context, fromClient objstore.Common, from File) (*dom.ObjectACL, error) {
	acl, err := fromClient.ObjectACL(ctx, from.Bucket, from.Name, objstore.WithVersionID(from.Version))
	if err != nil {
		if errors.Is(err, dom.ErrStorageUnavailable) {
			return nil, fmt.Errorf("unable to get from acl: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip object ACL sync due to get ACL err")
		return nil, nil
	}
	return &acl, nil
}

func ApplyObjectACL(ctx context.Context, toClient objstore.Common, to File, acl *dom.ObjectACL, authorize func() error) error {
	if acl == nil {
		return nil
	}
	err := toClient.SetObjectACL(ctx, to.Bucket, to.Name, *acl, objstore.ObjectACLOptions{
		VersionID:      to.Version,
		PreserveGrants: features.PreserveACLGrants(ctx),
		BeforeWrite:    authorize,
	})
	if errors.Is(err, dom.ErrStorageUnavailable) || errors.Is(err, dom.ErrPolicy) {
		return fmt.Errorf("unable to apply object ACL: %w", err)
	}
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("skip object ACL sync due to put ACL err")
	}
	return nil
}

// destinationACL returns nil if the ACL must not be changed because it cannot be read or is a placeholder.
func destinationACL(ctx context.Context, toClient s3client.Client, to File) (*types.AccessControlPolicy, error) {
	acl, err := toClient.AWS().GetObjectAcl(ctx, &awss3.GetObjectAclInput{
		Bucket:    &to.Bucket,
		Key:       &to.Name,
		VersionId: to.versionID(),
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return nil, fmt.Errorf("unable to get to acl: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg(aclMessage(ctx, "skip object ACL sync due to get ACL err", "unable to get the current one"))
		return nil, nil
	}
	if s3.IsMinIOPlaceholderACL(acl.Owner, acl.Grants) {
		zerolog.Ctx(ctx).Debug().Msg("skipping object ACL sync for a MinIO placeholder ACL")
		return nil, nil
	}
	return &types.AccessControlPolicy{Owner: acl.Owner, Grants: acl.Grants}, nil
}

func putACL(ctx context.Context, toClient s3client.Client, to File, policy *types.AccessControlPolicy) error {
	_, err := toClient.AWS().PutObjectAcl(ctx, &awss3.PutObjectAclInput{
		AccessControlPolicy: policy,
		Bucket:              &to.Bucket,
		Key:                 &to.Name,
		VersionId:           to.versionID(),
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return fmt.Errorf("unable to put to acl: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg(aclMessage(ctx, "skip object ACL sync due to put ACL err", aclRejected))
	}
	return nil
}

const aclRejected = "the storage rejected it, a user may not exist there"

// aclMessage makes ACL problems of a restore searchable by the same text as other values that are not restored.
func aclMessage(ctx context.Context, msg, restoreReason string) string {
	if xctx.GetReplicationMode(ctx) == entity.ModeRestore {
		return "object ACL is not restored: " + restoreReason
	}
	return msg
}

// An omitted version selects the current object. An explicit empty version is a different request.
func (f File) versionID() *string {
	if f.Version == "" {
		return nil
	}
	return &f.Version
}

// MapAccessibleACL keeps all grants. If the owner changes, the new one gets full access too:
// Chorus must be able to read the data again.
func MapAccessibleACL(source *types.AccessControlPolicy, destination *types.Owner) (*types.AccessControlPolicy, error) {
	policy, err := s3.MapOwnersACL(source.Owner, source.Grants, destination, true)
	if err != nil || policy.Owner == nil {
		return policy, err
	}
	if source.Owner == nil || aws.ToString(policy.Owner.ID) != aws.ToString(source.Owner.ID) {
		s3.GrantOwnerAccess(policy)
	}
	return policy, nil
}

// sameObjectMetadata compares the metadata that a copy sets on an object. The user metadata is given separately because
// a backup object can store other values than the original.
func sameObjectMetadata(a minio.ObjectInfo, aUser map[string]string, b minio.ObjectInfo, bUser map[string]string) bool {
	var aOpts, bOpts minio.PutObjectOptions
	applyStandardHeaders(&aOpts, a)
	applyStandardHeaders(&bOpts, b)
	return a.ContentType == b.ContentType &&
		aOpts.CacheControl == bOpts.CacheControl &&
		aOpts.ContentEncoding == bOpts.ContentEncoding &&
		aOpts.ContentDisposition == bOpts.ContentDisposition &&
		aOpts.ContentLanguage == bOpts.ContentLanguage &&
		aOpts.Expires.Equal(bOpts.Expires) &&
		sameMetadata(aUser, bUser)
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
