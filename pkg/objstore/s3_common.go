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

package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

const (
	maxListKeys    = 1000
	maxObjectParts = 10000
	maxS3NameBytes = 1024
	abortTimeout   = 30 * time.Second
)

// Multipart responses echo the key as XML 1.0. If the key cannot be
// represented, the upload may exist even though we cannot confirm its ID.
var invalidMultipartKey = regexp.MustCompile(`[\x00-\x08\x0B\x0C\x0E-\x1F\x{FFFE}\x{FFFF}]`)

func WrapS3common(client s3client.Client) Common {
	return commonClient{&s3CommonClient{
		client: client,
	}}
}

type s3CommonClient struct {
	client s3client.Client
}

func (s *s3CommonClient) BucketExists(ctx context.Context, bucket string) (bool, error) {
	exists, err := s.client.S3().BucketExists(ctx, bucket)
	if err != nil {
		return false, fmt.Errorf("unable to check if bucket exists: %w", err)
	}
	return exists, nil
}

func (s *s3CommonClient) ListBuckets(ctx context.Context) ([]string, error) {
	res, err := s.client.S3().ListBuckets(ctx)
	if err != nil {
		return nil, err
	}
	buckets := make([]string, 0, len(res))
	for _, b := range res {
		buckets = append(buckets, b.Name)
	}
	return buckets, nil
}

func (s *s3CommonClient) IsBucketVersioned(ctx context.Context, bucket string) (bool, error) {
	versioningConfig, err := s.client.S3().GetBucketVersioning(ctx, bucket)
	if minioErr := (minio.ErrorResponse{}); errors.As(err, &minioErr) && minioErr.Code == minio.NoSuchBucket {
		return false, fmt.Errorf("%w: bucket %q not found", dom.ErrNotFound, bucket)
	}
	if err != nil {
		return false, fmt.Errorf("unable to get storage versioning config: %w", err)
	}

	return versioningConfig.Enabled(), nil
}

func (s *s3CommonClient) CreateBucket(ctx context.Context, bucket string) error {
	if err := s.client.S3().MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
		return fmt.Errorf("unable to create bucket: %w", err)
	}
	return nil
}

func (s *s3CommonClient) RemoveBucket(ctx context.Context, bucket string) error {
	if err := s.client.S3().RemoveBucket(ctx, bucket); err != nil {
		return fmt.Errorf("unable to remove bucket: %w", err)
	}
	return nil
}

func (s *s3CommonClient) EnableBucketVersioning(ctx context.Context, bucket string) error {
	if err := s.client.S3().EnableVersioning(ctx, bucket); err != nil {
		return fmt.Errorf("unable to enable versioning: %w", err)
	}
	return nil
}

func (s *s3CommonClient) ListObjects(ctx context.Context, bucket string, opts ...func(o *commonListOptions)) iter.Seq2[CommonObjectInfo, error] {
	o := listOptions(opts)
	if o.delimiter != "" {
		return s.listPrefixes(ctx, bucket, o)
	}

	minioOpts := minio.ListObjectsOptions{
		Prefix:       o.prefix,
		StartAfter:   o.after,
		WithVersions: o.versioned,
		MaxKeys:      int(o.limit),
		Recursive:    true,
	}

	return func(yield func(CommonObjectInfo, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		for object := range s.client.S3().ListObjects(ctx, bucket, minioOpts) {
			if err := object.Err; err != nil {
				if resp, ok := errors.AsType[minio.ErrorResponse](err); ok && resp.Code == minio.NoSuchBucket {
					yield(CommonObjectInfo{}, ErrBucketDoesntExist)
				} else {
					yield(CommonObjectInfo{}, fmt.Errorf("unable to list objects for bucket %s: %w", bucket, err))
				}
				return
			}

			info := CommonObjectInfo{
				Key:            object.Key,
				VersionID:      object.VersionID,
				LastModified:   object.LastModified,
				Etag:           object.ETag,
				Size:           uint64(object.Size),
				IsLatest:       object.IsLatest,
				IsDeleteMarker: object.IsDeleteMarker,
			}
			if !yield(info, nil) {
				return
			}
		}
		// minio-go reports cancellation on the channel only when space is available.
		if err := ctx.Err(); err != nil {
			yield(CommonObjectInfo{}, err)
		}
	}
}

// minio-go flattens common prefixes into empty objects. Use the separate
// prefix entries to distinguish a group from an actual directory marker.
func (s *s3CommonClient) listPrefixes(ctx context.Context, bucket string, o commonListOptions) iter.Seq2[CommonObjectInfo, error] {
	return func(yield func(CommonObjectInfo, error) bool) {
		if o.versioned {
			yield(CommonObjectInfo{}, dom.ErrNotImplemented)
			return
		}

		input := &awss3.ListObjectsV2Input{
			Bucket:     &bucket,
			Delimiter:  &o.delimiter,
			Prefix:     optionalString(o.prefix),
			StartAfter: optionalString(o.after),
		}
		if o.limit > 0 {
			input.MaxKeys = new(int32(min(o.limit, maxListKeys)))
		}

		for {
			out, err := s.client.AWS().ListObjectsV2(ctx, input, noRedirect)
			if _, missing := errors.AsType[*types.NoSuchBucket](err); missing {
				yield(CommonObjectInfo{}, ErrBucketDoesntExist)
				return
			}
			if err != nil {
				yield(CommonObjectInfo{}, fmt.Errorf("unable to list objects for bucket %s: %w", bucket, err))
				return
			}

			more := aws.ToBool(out.IsTruncated)
			next := aws.ToString(out.NextContinuationToken)
			if more && (next == "" || next == aws.ToString(input.ContinuationToken)) {
				yield(CommonObjectInfo{}, fmt.Errorf("%w: incomplete object listing", dom.ErrStorageUnavailable))
				return
			}

			for _, object := range out.Contents {
				if aws.ToString(object.Key) == "" || object.Size == nil || *object.Size < 0 {
					yield(CommonObjectInfo{}, fmt.Errorf("%w: incomplete object information", dom.ErrStorageUnavailable))
					return
				}
				if !yield(CommonObjectInfo{
					Key:          *object.Key,
					Size:         uint64(*object.Size),
					LastModified: aws.ToTime(object.LastModified),
					Etag:         strings.Trim(aws.ToString(object.ETag), `"`),
				}, nil) {
					return
				}
			}

			for _, group := range out.CommonPrefixes {
				if aws.ToString(group.Prefix) == "" {
					yield(CommonObjectInfo{}, fmt.Errorf("%w: missing object prefix", dom.ErrStorageUnavailable))
					return
				}
				if !yield(CommonObjectInfo{
					Key:      *group.Prefix,
					IsPrefix: true,
				}, nil) {
					return
				}
			}

			if !more {
				return
			}
			input.ContinuationToken = out.NextContinuationToken
		}
	}
}

func (s *s3CommonClient) GetObject(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (ObjectReader, error) {
	o, err := readOptions(name, opts)
	if err != nil {
		return nil, err
	}

	// Keep each GET within the client timeout and pin every part to the same revision.
	var reader *objectReader
	if o.span == nil && o.revision != nil && o.revision.Size > objectPartSize {
		reader, err = s.readPart(ctx, bucket, name, o, 0)
	} else {
		reader, err = s.readObject(ctx, bucket, name, o)
	}
	if err != nil {
		return nil, err
	}
	return reader, nil
}

func (s *s3CommonClient) readPart(ctx context.Context, bucket, name string, o commonObjectOptions, offset uint64) (*objectReader, error) {
	o.span = &objectRange{
		offset: offset,
		length: min(objectPartSize, o.revision.Size-offset),
	}
	reader, err := s.readObject(ctx, bucket, name, o)
	if err != nil {
		return nil, err
	}
	if next := offset + o.span.length; next < o.revision.Size {
		reader.next = func() (*objectReader, error) {
			return s.readPart(ctx, bucket, name, o, next)
		}
	}
	return reader, nil
}

func (s *s3CommonClient) readObject(ctx context.Context, bucket, name string, o commonObjectOptions) (*objectReader, error) {
	// A current read uses the same bucket region lookup as an ordinary
	// backup. The AWS client signs for us-east-1 when no region is configured.
	if o.revision == nil && o.span == nil && o.versionID == "" {
		body, _, headers, err := s.client.S3().GetObjectStream(ctx, bucket, name, minio.GetObjectOptions{})
		if resp, ok := errors.AsType[minio.ErrorResponse](err); ok && resp.StatusCode == http.StatusNotFound {
			switch resp.Code {
			case minio.NoSuchKey:
				return nil, dom.ErrNotFound
			case minio.NoSuchBucket:
				return nil, fmt.Errorf("%w: %w", dom.ErrStorageUnavailable, ErrBucketDoesntExist)
			}
		}
		if err != nil || body == nil {
			return nil, fmt.Errorf("%w: unable to read source object", dom.ErrStorageUnavailable)
		}
		return o.reader(body, headers, s3.AmzVersionID, s3.MetadataPrefix)
	}

	input := &awss3.GetObjectInput{
		Bucket:       &bucket,
		Key:          &name,
		VersionId:    optionalString(o.versionID),
		IfMatch:      optionalString(o.ifMatch()),
		Range:        optionalString(o.rangeHeader()),
		ChecksumMode: types.ChecksumModeEnabled,
	}

	out, err := s.client.AWS().GetObject(ctx, input, noRedirect)
	if _, missing := errors.AsType[*types.NoSuchKey](err); missing {
		return nil, dom.ErrNotFound
	}
	if _, missing := errors.AsType[*types.NoSuchBucket](err); missing {
		return nil, fmt.Errorf("%w: %w", dom.ErrStorageUnavailable, ErrBucketDoesntExist)
	}
	if err != nil || out.Body == nil {
		return nil, fmt.Errorf("%w: unable to read source object", dom.ErrStorageUnavailable)
	}

	resp, ok := awsmiddleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response)
	if !ok || resp.StatusCode != o.readStatus() || resp.Uncompressed ||
		aws.ToBool(out.DeleteMarker) || aws.ToInt32(out.MissingMeta) != 0 ||
		len(resp.Header.Values("X-Amz-Missing-Meta")) > 1 {
		_ = out.Body.Close()
		return nil, fmt.Errorf("%w: incomplete source object", dom.ErrStorageUnavailable)
	}
	return o.reader(out.Body, resp.Header, s3.AmzVersionID, s3.MetadataPrefix)
}

func (s *s3CommonClient) PutObject(ctx context.Context, bucket, name string, reader io.Reader, size uint64, opts ...PutObjectOption) error {
	o := putOptions(opts)
	if _, err := s.client.S3().PutObject(ctx, bucket, name, reader, int64(size), minio.PutObjectOptions{
		ContentType:          o.contentType,
		DisableContentSha256: o.unsignedPayload,
	}); err != nil {
		return fmt.Errorf("unable to upload object: %w", err)
	}
	return nil
}

func (s *s3CommonClient) ValidateObjectWrite(name string, size uint64) error {
	if name == "" || len(name) > maxS3NameBytes || !utf8.ValidString(name) {
		return fmt.Errorf("%w: invalid object name", dom.ErrInvalidArg)
	}
	if size > maxObjectParts*objectPartSize {
		return fmt.Errorf("%w: transfer exceeds the multipart limit", dom.ErrInvalidArg)
	}
	if size > objectPartSize && invalidMultipartKey.MatchString(name) {
		return fmt.Errorf("%w: object key cannot be represented in a multipart XML response", dom.ErrInvalidArg)
	}
	return nil
}

// Unlike PutObject, a staged upload can wait for the caller to verify the last
// read before publishing. Use explicit SDK calls to control completion and headers.
func (s *s3CommonClient) NewObjectWriter(ctx context.Context, bucket, name string, size uint64,
	headers ObjectHeaders, options ObjectWriteOptions) (ObjectWriter, error) {
	if err := s.ValidateObjectWrite(name, size); err != nil {
		return nil, err
	}

	u := &s3Upload{
		ctx:     ctx,
		client:  s.client,
		bucket:  bucket,
		key:     name,
		size:    size,
		headers: headers,
	}

	systemUser := s.CanSetObjectOwner()
	if systemUser && options.VersionID != "" {
		// RGW can echo an unusable version ID on an unversioned bucket.
		enabled, err := s.IsBucketVersioned(ctx, bucket)
		if err != nil {
			return nil, fmt.Errorf("%w: unable to check destination versioning", dom.ErrStorageUnavailable)
		}
		if enabled {
			u.version = options.VersionID
		}
	}

	if acl := options.ACL; systemUser && acl != nil {
		grants, ok := s3.GrantHeaders(s3.AccessControlPolicy(*acl))
		// Restore can apply grants separately, but only creation can set the owner.
		if options.KeepOwner && s3.MetadataSize(headers.Metadata, grants) > s3.RGWMetadataLimit {
			grants = nil
		}
		if ok || options.KeepOwner {
			u.owner = acl.Owner
			u.grants = grants
			u.keepOwner = options.KeepOwner
			u.beforeRetry = options.BeforeRetry
		}
	}

	if len(options.Tags) != 0 {
		t, err := tags.NewTags(options.Tags, true)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid object tags", dom.ErrInvalidArg)
		}
		u.tagging = new(t.String())
	}

	writer := newObjectWriter(ctx, size)
	if size <= objectPartSize {
		writer.publish = u.put
		return writer, nil
	}

	if err := u.start(); err != nil {
		return nil, err
	}
	writer.stage = u.part
	writer.publish = u.complete
	writer.discard = u.abort
	return writer, nil
}

func (s *s3CommonClient) ObjectExists(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (bool, error) {
	_, err := s.client.S3().StatObject(ctx, bucket, name, minio.StatObjectOptions{
		VersionID: objectOptions(opts).versionID,
	})
	if err == nil {
		return true, nil
	}

	if resp, ok := errors.AsType[minio.ErrorResponse](err); ok {
		switch resp.Code {
		case minio.NoSuchKey, minio.NoSuchVersion:
			return false, nil
		case minio.NoSuchBucket:
			if resp.StatusCode == http.StatusNotFound {
				return false, ErrBucketDoesntExist
			}
		}
	}

	return false, fmt.Errorf("unable to stat object: %w", err)
}

func (s *s3CommonClient) ObjectInfo(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (*CommonObjectInfo, error) {
	stat, err := s.client.S3().StatObject(ctx, bucket, name, minio.StatObjectOptions{
		VersionID: objectOptions(opts).versionID,
	})
	if err != nil {
		if resp, ok := errors.AsType[minio.ErrorResponse](err); ok {
			switch resp.Code {
			case minio.NoSuchKey, minio.NoSuchVersion:
				return nil, dom.ErrNotFound
			case minio.NoSuchBucket:
				return nil, ErrBucketDoesntExist
			}
		}
		return nil, fmt.Errorf("unable to stat object: %w", err)
	}
	if stat.Size < 0 {
		return nil, fmt.Errorf("%w: missing object size", dom.ErrStorageUnavailable)
	}

	// S3 can omit the count when the caller can read the object but not its tags.
	var tagCount *int
	if stat.Headers.Get(s3.AmzTagCount) != "" {
		tagCount = new(stat.UserTagCount)
	}
	return &CommonObjectInfo{
		Tags:         stat.UserTags,
		TagCount:     tagCount,
		LastModified: stat.LastModified,
		Key:          stat.Key,
		VersionID:    stat.VersionID,
		Etag:         stat.ETag,
		Size:         uint64(stat.Size),
	}, nil
}

func (s *s3CommonClient) RemoveObject(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) error {
	if err := s.client.S3().RemoveObject(ctx, bucket, name, minio.RemoveObjectOptions{
		VersionID: objectOptions(opts).versionID,
	}); err != nil {
		return fmt.Errorf("unable delete object: %w", err)
	}
	return nil
}

func (s *s3CommonClient) RemoveObjects(ctx context.Context, bucket string, names []string) []error {
	objectInfos := make([]minio.ObjectInfo, 0, len(names))
	for _, name := range names {
		objectInfos = append(objectInfos, minio.ObjectInfo{
			Key: name,
		})
	}
	return s.removeObjects(ctx, bucket, objectInfos)
}

func (s *s3CommonClient) RemoveObjectsSingleErr(ctx context.Context, bucket string, names []string) error {
	removeErrs := s.RemoveObjects(ctx, bucket, names)
	if len(removeErrs) > 0 {
		return fmt.Errorf("unable to do bulk delete: %w", errors.Join(removeErrs...))
	}
	return nil
}

func (s *s3CommonClient) RemoveVersionedObjects(ctx context.Context, bucket string, objects []NameAndVersion) []error {
	objectInfos := make([]minio.ObjectInfo, 0, len(objects))
	for _, object := range objects {
		objectInfos = append(objectInfos, minio.ObjectInfo{
			Key:       object.Name,
			VersionID: object.Version,
		})
	}
	return s.removeObjects(ctx, bucket, objectInfos)
}

func (s *s3CommonClient) removeObjects(ctx context.Context, bucket string, objectInfos []minio.ObjectInfo) []error {
	infoIter := slices.Values(objectInfos)
	resultIter, err := s.client.S3().RemoveObjectsWithIter(ctx, bucket, infoIter, minio.RemoveObjectsOptions{})
	if err != nil {
		return []error{fmt.Errorf("unable to delete objects: %w", err)}
	}
	removeErrs := []error{}
	for result := range resultIter {
		if result.Err == nil {
			continue
		}
		removeErrs = append(removeErrs, fmt.Errorf("unable to delete object %s: %w", result.ObjectName, result.Err))
	}
	if len(removeErrs) > 0 {
		return removeErrs
	}
	return nil
}

func (s *s3CommonClient) SupportsObjectTags(ctx context.Context, bucket, name string) (bool, error) {
	return s.client.SupportsObjectTags(ctx, bucket, name)
}

func (s *s3CommonClient) ObjectTags(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (map[string]string, error) {
	version := objectOptions(opts).versionID
	result, err := s.client.S3().GetObjectTagging(ctx, bucket, name, minio.GetObjectTaggingOptions{VersionID: version})
	if resp, ok := errors.AsType[minio.ErrorResponse](err); ok {
		if resp.StatusCode == http.StatusNotImplemented {
			return nil, dom.ErrNotImplemented
		}
		if strings.Contains(resp.Code, "NoSuchTagSet") {
			return nil, nil
		}
		if resp.Code == minio.NoSuchKey || resp.Code == minio.NoSuchVersion {
			return nil, dom.ErrNotFound
		}
	}
	if err != nil {
		return nil, objectTagError(err)
	}
	return result.ToMap(), nil
}

func (s *s3CommonClient) SetObjectTags(ctx context.Context, bucket, name string,
	values map[string]string, opts ...func(*commonObjectOptions)) error {
	version := objectOptions(opts).versionID
	if len(values) == 0 {
		err := s.client.S3().RemoveObjectTagging(ctx, bucket, name, minio.RemoveObjectTaggingOptions{VersionID: version})
		return objectTagError(err)
	}

	set, err := tags.NewTags(values, true)
	if err != nil {
		return fmt.Errorf("%w: invalid object tags", dom.ErrInvalidArg)
	}
	err = s.client.S3().PutObjectTagging(ctx, bucket, name, set, minio.PutObjectTaggingOptions{VersionID: version})
	return objectTagError(err)
}

func objectTagError(err error) error {
	if err != nil && minio.IsNetworkOrHostDown(err, true) {
		return fmt.Errorf("%w: %w", dom.ErrStorageUnavailable, err)
	}
	return err
}

func (s *s3CommonClient) CanSetObjectOwner() bool {
	return s.client.Capabilities().SystemUser
}

func (s *s3CommonClient) ObjectACL(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (dom.ObjectACL, error) {
	acl, err := s.client.AWS().GetObjectAcl(ctx, &awss3.GetObjectAclInput{
		Bucket:    &bucket,
		Key:       &name,
		VersionId: optionalString(objectOptions(opts).versionID),
	})
	if err != nil {
		if s3client.AwsErrRetry(err) {
			return dom.ObjectACL{}, fmt.Errorf("%w: unable to read object ACL: %w", dom.ErrStorageUnavailable, err)
		}
		return dom.ObjectACL{}, err
	}

	// A grant must survive the conversion to a single user, group or email.
	for _, grant := range acl.Grants {
		g := grant.Grantee
		if g == nil || g.Type == types.TypeCanonicalUser && (g.URI != nil || g.EmailAddress != nil) {
			return dom.ObjectACL{}, fmt.Errorf("%w: invalid object ACL grantee", dom.ErrStorageUnavailable)
		}
	}
	return s3.ObjectACL(&types.AccessControlPolicy{
		Owner:  acl.Owner,
		Grants: acl.Grants,
	}), nil
}

func (s *s3CommonClient) SetObjectACL(ctx context.Context, bucket, name string, acl dom.ObjectACL, options ObjectACLOptions) error {
	from := s3.AccessControlPolicy(acl)
	current, err := s.ObjectACL(ctx, bucket, name, WithVersionID(options.VersionID))
	if err != nil {
		return err
	}

	to := s3.AccessControlPolicy(current)
	if s3.IsMinIOPlaceholderACL(from.Owner, from.Grants) || s3.IsMinIOPlaceholderACL(to.Owner, to.Grants) {
		return nil
	}

	policy, err := s3.MapOwnersACL(from.Owner, from.Grants, to.Owner, options.PreserveGrants)
	if err != nil {
		return fmt.Errorf("%w: unable to map object ACL: %w", dom.ErrStorageUnavailable, err)
	}
	if options.KeepOwnerAccess {
		if !s.CanSetObjectOwner() || current.Owner != acl.Owner {
			s3.GrantOwnerAccess(policy)
		}
		if current.Equal(s3.ObjectACL(policy)) {
			return nil
		}
	}

	if options.BeforeWrite != nil {
		if err := options.BeforeWrite(); err != nil {
			return err
		}
	}

	_, err = s.client.AWS().PutObjectAcl(ctx, &awss3.PutObjectAclInput{
		AccessControlPolicy: policy,
		Bucket:              &bucket,
		Key:                 &name,
		VersionId:           optionalString(options.VersionID),
	})
	if s3client.AwsErrRetry(err) {
		return fmt.Errorf("%w: unable to put object ACL: %w", dom.ErrStorageUnavailable, err)
	}
	return err
}

type s3Upload struct {
	ctx         context.Context
	client      s3client.Client
	beforeRetry func() error
	grants      map[string]string
	tagging     *string
	uploadID    *string
	headers     ObjectHeaders
	owner       string
	version     string
	bucket      string
	key         string
	parts       []types.CompletedPart
	size        uint64
	keepOwner   bool
}

func (u *s3Upload) put(ctx context.Context, data []byte) (CommonObjectInfo, error) {
	p := u.headers
	out, err := u.client.AWS().PutObject(ctx, &awss3.PutObjectInput{
		Bucket:             &u.bucket,
		Key:                &u.key,
		Body:               bytes.NewReader(data),
		ContentLength:      new(int64(u.size)),
		ContentType:        p.ContentType,
		ContentEncoding:    p.ContentEncoding,
		ContentDisposition: p.ContentDisposition,
		ContentLanguage:    p.ContentLanguage,
		CacheControl:       p.CacheControl,
		Expires:            p.Expires,
		Metadata:           p.Metadata,
		Tagging:            u.tagging,
	}, u.createOptions, awss3.WithAPIOptions(u.preserveContentType))

	if u.retryAfterACLRejection(err) {
		if u.beforeRetry != nil {
			if err := u.beforeRetry(); err != nil {
				return CommonObjectInfo{}, err
			}
		}
		return u.put(ctx, data)
	}

	if err != nil || !writeConfirmed(out.ResultMetadata) || aws.ToString(out.ETag) == "" {
		return CommonObjectInfo{}, objectWriteError(err, "object PUT")
	}

	return u.info(*out.ETag, out.VersionId), nil
}

func (u *s3Upload) start() error {
	p := u.headers
	out, err := u.client.AWS().CreateMultipartUpload(u.ctx, &awss3.CreateMultipartUploadInput{
		Bucket:             &u.bucket,
		Key:                &u.key,
		ContentType:        p.ContentType,
		ContentEncoding:    p.ContentEncoding,
		ContentDisposition: p.ContentDisposition,
		ContentLanguage:    p.ContentLanguage,
		CacheControl:       p.CacheControl,
		Expires:            p.Expires,
		Metadata:           p.Metadata,
		Tagging:            u.tagging,
	}, u.createOptions)

	if u.retryAfterACLRejection(err) {
		return u.start()
	}

	if err != nil || !writeConfirmed(out.ResultMetadata) || aws.ToString(out.UploadId) == "" ||
		aws.ToString(out.Key) != u.key || aws.ToString(out.Bucket) != u.bucket {
		return objectWriteError(err, "creation of a multipart upload")
	}
	u.uploadID = out.UploadId
	return nil
}

func objectWriteError(err error, operation string) error {
	// PUT and multipart creation carry the same metadata on every attempt.
	response, ok := errors.AsType[*smithyhttp.ResponseError](err)
	if ok && response.HTTPStatusCode() == http.StatusBadRequest {
		if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr.ErrorCode() == "MetadataTooLarge" {
			return fmt.Errorf("%w: object metadata is too large", dom.ErrInvalidArg)
		}
	}
	return fmt.Errorf("%w: unable to confirm %s", dom.ErrStorageUnavailable, operation)
}

func (u *s3Upload) part(data []byte) error {
	number := int32(len(u.parts) + 1)
	out, err := u.client.AWS().UploadPart(u.ctx, &awss3.UploadPartInput{
		Bucket:        &u.bucket,
		Key:           &u.key,
		UploadId:      u.uploadID,
		PartNumber:    &number,
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
	}, noRedirect)

	if err != nil || !writeConfirmed(out.ResultMetadata) || aws.ToString(out.ETag) == "" {
		return fmt.Errorf("%w: unable to confirm upload part %d", dom.ErrStorageUnavailable, number)
	}

	u.parts = append(u.parts, types.CompletedPart{
		PartNumber:    &number,
		ETag:          out.ETag,
		ChecksumCRC32: out.ChecksumCRC32,
	})
	return nil
}

func (u *s3Upload) complete(ctx context.Context, _ []byte) (CommonObjectInfo, error) {
	out, err := u.client.AWS().CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket:          &u.bucket,
		Key:             &u.key,
		UploadId:        u.uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: u.parts},
	}, publishOnce, awss3.WithAPIOptions(u.identity))

	if err != nil || !writeConfirmed(out.ResultMetadata) || aws.ToString(out.ETag) == "" ||
		aws.ToString(out.Key) != u.key || aws.ToString(out.Bucket) != u.bucket {
		return CommonObjectInfo{}, fmt.Errorf("%w: unable to confirm multipart completion", dom.ErrStorageUnavailable)
	}

	return u.info(*out.ETag, out.VersionId), nil
}

func (u *s3Upload) info(etag string, versionID *string) CommonObjectInfo {
	return CommonObjectInfo{
		Key:       u.key,
		Size:      u.size,
		Etag:      strings.Trim(etag, `"`),
		VersionID: aws.ToString(versionID),
	}
}

func (u *s3Upload) abort(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
	defer cancel()

	err := u.client.S3().AbortMultipartUpload(ctx, u.bucket, u.key, *u.uploadID)
	if err == nil {
		return nil
	}
	if resp, ok := errors.AsType[minio.ErrorResponse](err); ok && resp.Code == minio.NoSuchUpload {
		return nil
	}
	zerolog.Ctx(ctx).Warn().Str("upload_id", *u.uploadID).Msg("unable to abort multipart upload")
	return fmt.Errorf("%w: unable to abort multipart upload", dom.ErrStorageUnavailable)
}

// RGW rejects an unknown owner with AccessDenied and a missing grantee
// with NoSuchKey. Only an explicit rejection permits a second creation.
func (u *s3Upload) retryAfterACLRejection(err error) bool {
	if err == nil || u.owner == "" {
		return false
	}
	apiErr, ok := errors.AsType[smithy.APIError](err)
	if !ok {
		return false
	}
	response, ok := errors.AsType[*smithyhttp.ResponseError](err)
	if !ok {
		return false
	}

	switch {
	case response.HTTPStatusCode() == http.StatusForbidden && apiErr.ErrorCode() == minio.AccessDenied:
		zerolog.Ctx(u.ctx).Warn().Msg("object owner is not restored: storage rejected the original owner")
		u.owner = ""
	case response.HTTPStatusCode() == http.StatusNotFound && apiErr.ErrorCode() == minio.NoSuchKey && len(u.grants) != 0:
		zerolog.Ctx(u.ctx).Warn().Msg("object ACL is not restored: storage rejected a grantee")
		if !u.keepOwner {
			u.owner = ""
		}
	default:
		return false
	}
	u.grants = nil
	return true
}

func (u *s3Upload) createOptions(opts *awss3.Options) {
	publishOnce(opts)
	opts.APIOptions = append(opts.APIOptions, u.identity)
	for name, value := range u.grants {
		opts.APIOptions = append(opts.APIOptions, smithyhttp.SetHeaderValue(name, value))
	}
}

// RGW accepts the owner and version on PUT, multipart initiation and
// completion. The SDK has no fields for these parameters. Add them before signing.
func (u *s3Upload) identity(stack *middleware.Stack) error {
	if u.owner == "" && u.version == "" {
		return nil
	}
	return stack.Build.Add(middleware.BuildMiddlewareFunc("ObjectIdentity",
		func(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
			req, ok := in.Request.(*smithyhttp.Request)
			if !ok {
				return middleware.BuildOutput{}, middleware.Metadata{}, fmt.Errorf("%w: expected an HTTP upload", dom.ErrInvalidArg)
			}
			query := req.URL.Query()
			if u.owner != "" {
				query.Set(s3.RGWOwnerQueryParam, u.owner)
			}
			if u.version != "" {
				query.Set(s3.RGWVersionQueryParam, u.version)
			}
			req.URL.RawQuery = query.Encode()
			return next.HandleBuild(ctx, in)
		}), middleware.After)
}

// The streaming PUT serializer defaults both missing and empty Content-Type
// to application/octet-stream. Restore the source header before signing.
func (u *s3Upload) preserveContentType(stack *middleware.Stack) error {
	contentType := u.headers.ContentType
	if aws.ToString(contentType) != "" {
		return nil
	}
	return stack.Build.Add(middleware.BuildMiddlewareFunc("ObjectContentType",
		func(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
			req, ok := in.Request.(*smithyhttp.Request)
			if !ok {
				return middleware.BuildOutput{}, middleware.Metadata{}, fmt.Errorf("%w: expected an HTTP PUT", dom.ErrInvalidArg)
			}
			if contentType == nil {
				req.Header.Del("Content-Type")
			} else {
				req.Header.Set("Content-Type", "")
			}
			return next.HandleBuild(ctx, in)
		}), middleware.After)
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// The SDK also accepts a 202, which does not confirm the write.
func writeConfirmed(meta middleware.Metadata) bool {
	resp, ok := awsmiddleware.GetRawResponse(meta).(*smithyhttp.Response)
	return ok && resp.StatusCode == http.StatusOK
}

// A retry after an uncertain write needs to check the source and policy again.
func publishOnce(o *awss3.Options) {
	o.RetryMaxAttempts = 1
	noRedirect(o)
}

func noRedirect(o *awss3.Options) {
	if client, ok := o.HTTPClient.(*http.Client); ok {
		o.HTTPClient = &http.Client{
			Transport:     client.Transport,
			Timeout:       client.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
}
