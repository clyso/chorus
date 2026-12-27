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
	"net/url"
	"strings"

	"github.com/gophercloud/gophercloud/v2"
	storage "github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/containers"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/objects"
	"github.com/gophercloud/gophercloud/v2/pagination"

	"github.com/clyso/chorus/pkg/dom"
)

// https://docs.openstack.org/swift/latest/middleware.html#module-swift.common.middleware.versioned_writes.object_versioning
const swiftDeleteMarkerContentType = "application/x-deleted;swift_versions_deleted=1"

func WrapSwiftCommon(client *gophercloud.ServiceClient) Common {
	return commonClient{&swiftCommonClient{
		client: client,
	}}
}

type swiftCommonClient struct {
	client *gophercloud.ServiceClient
}

func (s *swiftCommonClient) BucketExists(ctx context.Context, bucket string) (bool, error) {
	err := containers.Get(ctx, s.client, bucket, containers.GetOpts{}).Err
	if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("unable to check if bucket exists: %w", err)
	}
	return true, nil
}

func (s *swiftCommonClient) ListBuckets(ctx context.Context) ([]string, error) {
	res := []string{}
	const pageSize = 1000
	pager := containers.List(s.client, containers.ListOpts{
		Limit: pageSize,
	})
	err := pager.EachPage(ctx, func(ctx context.Context, page pagination.Page) (bool, error) {
		containerList, err := containers.ExtractNames(page)
		if err != nil {
			return false, err
		}
		res = append(res, containerList...)
		// Continue to the next page
		return len(containerList) == pageSize, nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (s *swiftCommonClient) IsBucketVersioned(ctx context.Context, bucket string) (bool, error) {
	getResult, err := containers.Get(ctx, s.client, bucket, containers.GetOpts{}).Extract()
	if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
		return false, fmt.Errorf("%w: bucket %q not found", dom.ErrNotFound, bucket)
	}
	if err != nil {
		return false, fmt.Errorf("unable to get container: %w", err)
	}

	return getResult.VersionsEnabled, nil
}

func (s *swiftCommonClient) CreateBucket(ctx context.Context, bucket string) error {
	if _, err := containers.Create(ctx, s.client, bucket, containers.CreateOpts{}).Extract(); err != nil {
		return fmt.Errorf("unable to create bucket: %w", err)
	}
	return nil
}

func (s *swiftCommonClient) EnableBucketVersioning(ctx context.Context, bucket string) error {
	enabled := true
	if _, err := containers.Update(ctx, s.client, bucket, containers.UpdateOpts{VersionsEnabled: &enabled}).Extract(); err != nil {
		return fmt.Errorf("unable to enable versioning: %w", err)
	}
	return nil
}

func (s *swiftCommonClient) RemoveBucket(ctx context.Context, bucket string) error {
	if _, err := containers.Delete(ctx, s.client, bucket).Extract(); err != nil {
		return fmt.Errorf("unable to delete bucket: %w", err)
	}
	return nil
}

func (s *swiftCommonClient) ListObjects(ctx context.Context, bucket string, opts ...func(o *commonListOptions)) iter.Seq2[CommonObjectInfo, error] {
	o := listOptions(opts)
	pager := objects.List(s.client, bucket, objects.ListOpts{
		Delimiter: o.delimiter,
		Prefix:    o.prefix,
		Marker:    o.after,
		Versions:  o.versioned,
		Limit:     int(o.limit),
	})

	return func(yield func(CommonObjectInfo, error) bool) {
		if o.delimiter != "" && o.versioned {
			yield(CommonObjectInfo{}, dom.ErrNotImplemented)
			return
		}
		err := pager.EachPage(ctx, func(ctx context.Context, page pagination.Page) (bool, error) {
			objectList, err := objects.ExtractInfo(page)
			if err != nil {
				return false, fmt.Errorf("unable to extract info: %w", err)
			}
			// https://docs.openstack.org/swift/latest/middleware.html#module-swift.common.middleware.versioned_writes.object_versioning
			// For versioned buckets (with X-Versions-Enabled), when objects are listed with versioned=true,
			// for each listed object, a symlinks is listed alongside as version as well.
			// This does not apply to "folders".
			// Meaning the structure
			// /a/
			//  |- b - having 2 versions
			//	|- c - having 2 versions
			// will produce 9 records:
			// 4 for object b (2 objects, 2 symlinks)
			// 4 for object c (2 objects, 2 symlinks)
			// 1 for "folder" a
			// Object version list will look as follows
			// - symlinks record marked as latest
			// - actual object
			// - symlinks record
			// - actual object
			// - ...
			// Symlinks will have size 0 and md5 checksum d41d8cd98f00b204e9800998ecf8427e

			for _, object := range objectList {
				objectInfo := CommonObjectInfo{
					LastModified:   object.LastModified,
					Key:            object.Name,
					VersionID:      object.VersionID,
					Etag:           object.Hash,
					Size:           uint64(object.Bytes),
					IsLatest:       object.IsLatest,
					IsDeleteMarker: object.ContentType == swiftDeleteMarkerContentType,
				}
				if object.Subdir != "" {
					objectInfo.IsPrefix = true
					objectInfo.Key = object.Subdir
				}
				if objectInfo.Key == "" {
					return false, fmt.Errorf("%w: missing object name", dom.ErrStorageUnavailable)
				}
				if !yield(objectInfo, nil) {
					return false, nil
				}
			}
			return true, nil
		})

		if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
			yield(CommonObjectInfo{}, ErrBucketDoesntExist)
		} else if err != nil {
			yield(CommonObjectInfo{}, fmt.Errorf("unable iterate over pages: %w", err))
		}
	}
}

// Use the SDK request builders with explicit status codes. Download accepts
// a 304 without a body and Create accepts a 202 before the object is stored.
func (s *swiftCommonClient) objectURL(bucket, name string) (string, error) {
	if storage.CheckContainerName(bucket) != nil || storage.CheckObjectName(name) != nil {
		return "", fmt.Errorf("%w: invalid Swift container or object name", dom.ErrInvalidArg)
	}
	return s.client.ServiceURL(url.PathEscape(bucket), url.PathEscape(name)), nil
}

func (s *swiftCommonClient) GetObject(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (ObjectReader, error) {
	o, err := readOptions(name, opts)
	if err != nil {
		return nil, err
	}
	endpoint, err := s.objectURL(bucket, name)
	if err != nil {
		return nil, err
	}

	download := objects.DownloadOpts{
		ObjectVersionID: o.versionID,
		IfMatch:         o.ifMatch(),
		Range:           o.rangeHeader(),
	}
	headers, query, err := download.ToObjectDownloadParams()
	if err != nil {
		return nil, fmt.Errorf("unable to prepare Swift download: %w", err)
	}
	headers["Accept-Encoding"] = "identity"

	out, err := s.client.Get(ctx, endpoint+query, nil, &gophercloud.RequestOpts{
		MoreHeaders:      headers,
		OkCodes:          []int{o.readStatus()},
		KeepResponseBody: true,
	})
	if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
		return nil, dom.ErrNotFound
	}
	if err != nil || out.Body == nil {
		return nil, fmt.Errorf("%w: unable to read source object", dom.ErrStorageUnavailable)
	}

	reader, err := o.reader(out.Body, out.Header, "X-Object-Version-Id", "X-Object-Meta-")
	if err != nil {
		return nil, err
	}
	return reader, nil
}

func (s *swiftCommonClient) PutObject(ctx context.Context, bucket, name string, reader io.Reader, size uint64, opts ...PutObjectOption) error {
	if _, err := objects.Create(ctx, s.client, bucket, name, objects.CreateOpts{
		Content:       reader,
		ContentType:   putOptions(opts).contentType,
		ContentLength: int64(size),
	}).Extract(); err != nil {
		return fmt.Errorf("unable to put object: %w", err)
	}
	return nil
}

func (s *swiftCommonClient) ValidateObjectWrite(name string, size uint64) error {
	if name == "" {
		return fmt.Errorf("%w: missing object name", dom.ErrInvalidArg)
	}
	// A segmented upload would need a separate lifecycle for the segments.
	if size > objectPartSize {
		return fmt.Errorf("%w: staged Swift writes support a single part", dom.ErrNotImplemented)
	}
	return nil
}

func (s *swiftCommonClient) NewObjectWriter(ctx context.Context, bucket, name string, size uint64,
	h ObjectHeaders, options ObjectWriteOptions) (ObjectWriter, error) {
	if err := s.ValidateObjectWrite(name, size); err != nil {
		return nil, err
	}
	if len(options.Tags) > 0 || options.ACL != nil || options.KeepOwner ||
		options.VersionID != "" || h.Expires != nil || h.ContentLanguage != nil {
		return nil, fmt.Errorf("%w: unsupported Swift object properties", dom.ErrNotImplemented)
	}
	endpoint, err := s.objectURL(bucket, name)
	if err != nil {
		return nil, err
	}

	opts := objects.CreateOpts{ContentLength: int64(size)}
	if len(h.Metadata) > 0 {
		// Swift treats names case-insensitively and can drop or rewrite underscores.
		opts.Metadata = make(map[string]string, len(h.Metadata))
		for key, value := range h.Metadata {
			key = strings.ToLower(key)
			if _, exists := opts.Metadata[key]; exists || key == "" || strings.Contains(key, "_") {
				return nil, fmt.Errorf("%w: unsupported Swift metadata name", dom.ErrNotImplemented)
			}
			opts.Metadata[key] = value
		}
	}

	empty := func(v *string) bool { return v != nil && *v == "" }
	if empty(h.ContentType) || empty(h.ContentEncoding) || empty(h.ContentDisposition) || empty(h.CacheControl) {
		return nil, fmt.Errorf("%w: empty Swift content header", dom.ErrNotImplemented)
	}

	if h.ContentType != nil {
		opts.ContentType = *h.ContentType
	}
	if h.ContentEncoding != nil {
		opts.ContentEncoding = *h.ContentEncoding
	}
	if h.ContentDisposition != nil {
		opts.ContentDisposition = *h.ContentDisposition
	}
	if h.CacheControl != nil {
		opts.CacheControl = *h.CacheControl
	}

	w := newObjectWriter(ctx, size)
	w.publish = func(ctx context.Context, data []byte) (CommonObjectInfo, error) {
		opts.Content = bytes.NewReader(data)
		body, headers, query, err := opts.ToObjectCreateParams()
		if err != nil {
			return CommonObjectInfo{}, fmt.Errorf("unable to prepare Swift object PUT: %w", err)
		}

		result, err := s.client.Put(ctx, endpoint+query, body, nil, &gophercloud.RequestOpts{
			MoreHeaders: headers,
			OkCodes:     []int{http.StatusCreated},
		})
		if err != nil || result.Header.Get("ETag") == "" {
			return CommonObjectInfo{}, fmt.Errorf("%w: unable to confirm Swift object PUT", dom.ErrStorageUnavailable)
		}

		return CommonObjectInfo{
			Key:       name,
			Size:      size,
			Etag:      strings.Trim(result.Header.Get("ETag"), `"`),
			VersionID: result.Header.Get("X-Object-Version-Id"),
		}, nil
	}
	return w, nil
}

func (s *swiftCommonClient) ObjectExists(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (bool, error) {
	_, err := objects.Get(ctx, s.client, bucket, name, objects.GetOpts{
		ObjectVersionID: objectOptions(opts).versionID,
	}).Extract()
	if err == nil {
		return true, nil
	}
	if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
		return false, nil
	}
	return false, fmt.Errorf("unable to get object: %w", err)
}

func (s *swiftCommonClient) ObjectInfo(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (*CommonObjectInfo, error) {
	info, err := objects.Get(ctx, s.client, bucket, name, objects.GetOpts{
		ObjectVersionID: objectOptions(opts).versionID,
	}).Extract()
	if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
		return nil, dom.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("unable to get object: %w", err)
	}
	return &CommonObjectInfo{
		LastModified: info.LastModified,
		Key:          name,
		VersionID:    info.ObjectVersionID,
		Etag:         info.ETag,
		Size:         uint64(info.ContentLength),
	}, nil
}

func (s *swiftCommonClient) RemoveObject(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) error {
	if _, err := objects.Delete(ctx, s.client, bucket, name, objects.DeleteOpts{
		ObjectVersionID: objectOptions(opts).versionID,
	}).Extract(); err != nil {
		return fmt.Errorf("unable to remove object: %w", err)
	}
	return nil
}

func (s *swiftCommonClient) RemoveObjects(ctx context.Context, bucket string, names []string) []error {
	resp, err := objects.BulkDelete(ctx, s.client, bucket, names).Extract()
	if err != nil {
		return []error{fmt.Errorf("unable to delete objects: %w", err)}
	}
	removeErrs := []error{}
	for _, errorParts := range resp.Errors {
		if len(errorParts) == 0 {
			continue
		}
		removeErrs = append(removeErrs, fmt.Errorf("unable to delete object %+v", errorParts))
	}
	if len(removeErrs) > 0 {
		return removeErrs
	}
	return nil
}

func (s *swiftCommonClient) RemoveObjectsSingleErr(ctx context.Context, bucket string, names []string) error {
	removeErrs := s.RemoveObjects(ctx, bucket, names)
	if len(removeErrs) > 0 {
		return fmt.Errorf("unable to do bulk delete: %w", errors.Join(removeErrs...))
	}
	return nil
}

func (s *swiftCommonClient) RemoveVersionedObjects(ctx context.Context, bucket string, names []NameAndVersion) []error {
	// TODO bulk delete for versioned swift objects is not documented, but probably exists
	// there's a loop for now
	removeErrs := []error{}
	for _, name := range names {
		if _, err := objects.Delete(ctx, s.client, bucket, name.Name, objects.DeleteOpts{
			ObjectVersionID: name.Version,
		}).Extract(); err != nil {
			removeErrs = append(removeErrs, fmt.Errorf("unable to delete object: %w", err))
		}
	}
	return removeErrs
}

// Swift container permissions and user metadata do not represent object
// grants or tags. An unsupported read must not be interpreted as an empty set.
func (s *swiftCommonClient) ObjectTags(context.Context, string, string, ...func(*commonObjectOptions)) (map[string]string, error) {
	return nil, dom.ErrNotImplemented
}

func (s *swiftCommonClient) SetObjectTags(context.Context, string, string, map[string]string, ...func(*commonObjectOptions)) error {
	return dom.ErrNotImplemented
}

func (s *swiftCommonClient) CanSetObjectOwner() bool {
	return false
}

func (s *swiftCommonClient) SupportsObjectTags(context.Context, string, string) (bool, error) {
	return false, nil
}

func (s *swiftCommonClient) ObjectACL(context.Context, string, string, ...func(*commonObjectOptions)) (dom.ObjectACL, error) {
	return dom.ObjectACL{}, dom.ErrNotImplemented
}

func (s *swiftCommonClient) SetObjectACL(context.Context, string, string, dom.ObjectACL, ObjectACLOptions) error {
	return dom.ErrNotImplemented
}
