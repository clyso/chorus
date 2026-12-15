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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/objects"
	"github.com/minio/minio-go/v7"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/swift"
)

var (
	ErrBucketDoesntExist = errors.New("bucket doesn't exists")
)

type Config = StoragesConfig[*s3.Storage, *swift.Storage]
type Storage = GenericStorage[*s3.Storage, *swift.Storage]

type NameAndVersion struct {
	Name    string
	Version string
}

type CommonObjectInfo struct {
	LastModified   time.Time
	Key            string
	VersionID      string
	Etag           string
	Size           uint64
	IsDeleteMarker bool
}

type commonListOptions struct {
	prefix    string
	after     string
	versioned bool
	limit     uint32
}

func (r *commonListOptions) toSwiftListOptions() objects.ListOpts {
	return objects.ListOpts{
		Prefix:   r.prefix,
		Marker:   r.after,
		Versions: r.versioned,
		Limit:    int(r.limit),
	}
}

func (r *commonListOptions) toMinioListOptions() minio.ListObjectsOptions {
	return minio.ListObjectsOptions{
		Prefix:       r.prefix,
		StartAfter:   r.after,
		WithVersions: r.versioned,
		MaxKeys:      int(r.limit),
	}
}

func WithVersions() func(o *commonListOptions) {
	return func(o *commonListOptions) {
		o.versioned = true
	}
}

func WithPrefix(prefix string) func(o *commonListOptions) {
	return func(o *commonListOptions) {
		o.prefix = prefix
	}
}

func WithAfter(after string) func(o *commonListOptions) {
	return func(o *commonListOptions) {
		o.after = after
	}
}

func WithLimit(limit uint32) func(o *commonListOptions) {
	return func(o *commonListOptions) {
		o.limit = limit
	}
}

type commonObjectOptions struct {
	versionID string
}

func WithVersionID(versionID string) func(o *commonObjectOptions) {
	return func(o *commonObjectOptions) {
		o.versionID = versionID
	}
}

type commonPutOptions struct {
	unsignedPayload bool
}

func (r *commonPutOptions) toMinioPutOptions() minio.PutObjectOptions {
	return minio.PutObjectOptions{
		DisableContentSha256: r.unsignedPayload,
	}
}

type PutObjectOption func(o *commonPutOptions)

func WithUnsignedPayload() PutObjectOption {
	return func(o *commonPutOptions) {
		o.unsignedPayload = true
	}
}

type Clients interface {
	AsS3(ctx context.Context, storage, user string) (s3client.Client, error)
	AsSwift(ctx context.Context, storage, user string) (*gophercloud.ServiceClient, error)
	commonGetter
}

type commonGetter interface {
	AsCommon(ctx context.Context, storage string, user string) (Common, error)
}

// Common - common object storage client interface
type Common interface {
	CommonBase
	// ObjectVersions skips objects whose names only start with the given name.
	ObjectVersions(ctx context.Context, bucket string, name string) iter.Seq2[CommonObjectInfo, error]
}

type CommonBase interface {
	BucketExists(ctx context.Context, bucket string) (bool, error)
	IsBucketVersioned(ctx context.Context, bucket string) (bool, error)
	ListBuckets(ctx context.Context) ([]string, error)
	CreateBucket(ctx context.Context, bucket string) error
	RemoveBucket(ctx context.Context, bucket string) error
	EnableBucketVersioning(ctx context.Context, bucket string) error
	GetObject(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (io.Reader, error)
	PutObject(ctx context.Context, bucket string, name string, reader io.Reader, len uint64, opts ...PutObjectOption) error
	ObjectInfo(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (*CommonObjectInfo, error)
	ObjectExists(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (bool, error)
	RemoveObject(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) error
	RemoveObjects(ctx context.Context, bucket string, names []string) []error
	RemoveObjectsSingleErr(ctx context.Context, bucket string, names []string) error
	RemoveVersionedObjects(ctx context.Context, bucket string, objects []NameAndVersion) []error
	ListObjects(ctx context.Context, bucket string, opts ...func(o *commonListOptions)) iter.Seq2[CommonObjectInfo, error]
}

type commonClient struct {
	CommonBase
}

func (c commonClient) ObjectVersions(ctx context.Context, bucket string, name string) iter.Seq2[CommonObjectInfo, error] {
	return func(yield func(CommonObjectInfo, error) bool) {
		for object, err := range c.ListObjects(ctx, bucket, WithPrefix(name), WithVersions()) {
			if err == nil && object.Key != name {
				continue
			}
			if !yield(object, err) {
				return
			}
		}
	}
}

func NewRegistry(ctx context.Context, creds CredsService, metricsSvc metrics.Service) (*clients, error) {
	registry := &clients{
		metricsSvc: metricsSvc,
		credsSvc:   creds,
	}
	if service, ok := creds.(*credsSvc); ok {
		registry.views = service.views
	} else {
		// An external CredsService does not publish updates to our views.
		// Give each storage its own cache, checked on every acquisition.
		registry.views = make(map[string]*credentialView)
		for storage, kind := range creds.Storages() {
			registry.views[storage] = &credentialView{
				kind:       kind,
				configured: make(map[string]*credentialAlias),
			}
		}
	}

	// Named providers discover aliases asynchronously. Keep eager client
	// initialization for inline credentials and the implicit Redis overlay.
	for storageName, kind := range creds.Storages() {
		if view := registry.views[storageName]; view != nil && view.managed {
			continue
		}

		for _, user := range creds.ListUsers(storageName) {
			if _, err := registry.AsCommon(ctx, storageName, user); err != nil {
				return nil, fmt.Errorf("unable to initialize %s client for storage %q user %q: %w", kind, storageName, user, err)
			}
		}
	}

	return registry, nil
}

var _ Clients = (*clients)(nil)

type clients struct {
	metricsSvc metrics.Service
	credsSvc   CredsService
	views      map[string]*credentialView
}

func (r *clients) AsS3(ctx context.Context, storage, user string) (s3client.Client, error) {
	address, err := r.credsSvc.GetS3Address(storage)
	if err != nil {
		return nil, err
	}

	build := func(probeCtx context.Context, pair credentialPair) (credentialClient, error) {
		client, err := s3client.NewClient(probeCtx, r.metricsSvc, address, pair.s3, storage, user)
		return credentialClient{s3: client}, err
	}
	client, err := r.clientFor(ctx, storage, user, dom.S3, address.HttpTimeout, build)
	return client.s3, err
}

type buildCredentialClient func(context.Context, credentialPair) (credentialClient, error)

func (r *clients) clientFor(
	ctx context.Context, storage, alias string, kind dom.StorageType, timeout time.Duration, build buildCredentialClient,
) (credentialClient, error) {
	view := r.views[storage]
	if view == nil || view.kind != kind {
		return credentialClient{}, dom.ErrNotFound
	}

	if view.source == nil {
		if err := view.refreshExternalAlias(r.credsSvc, storage, alias); err != nil {
			return credentialClient{}, err
		}
	}
	return view.clientFor(ctx, alias, timeout, build)
}

func (v *credentialView) refreshExternalAlias(service CredsService, storage, alias string) error {
	v.lock.Lock()
	defer v.lock.Unlock()

	pair, err := lookupCredentialPair(service, v.kind, storage, alias)
	if previous := v.configured[alias]; previous != nil {
		if err == nil && previous.pair == pair {
			return nil
		}

		previous.cancelProbe()
		delete(v.configured, alias)
	}
	if err != nil {
		return err
	}

	v.configured[alias] = &credentialAlias{pair: pair}
	return nil
}

func (v *credentialView) clientFor(
	ctx context.Context, alias string, timeout time.Duration, buildClient buildCredentialClient,
) (credentialClient, error) {
	v.lock.Lock()
	entry := v.activeAliasLocked(alias)

	// Copy handlers skip objects on ErrNotFound. Reserve it for an absent
	// legacy alias so a rotation during the probe remains retryable.
	if entry == nil {
		v.lock.Unlock()
		if v.managed {
			return credentialClient{}, dom.ErrCredentialsUnavailable
		}
		return credentialClient{}, dom.ErrNotFound
	}

	for {
		if err := ctx.Err(); err != nil {
			v.lock.Unlock()
			return credentialClient{}, err
		}

		if entry.client.s3 != nil || entry.client.swift != nil {
			client := entry.client
			v.lock.Unlock()
			return client, nil
		}

		if entry.build == nil {
			return v.buildClientLocked(ctx, entry, alias, timeout, buildClient)
		}

		// Wait outside the lock so the builder can publish or discard its result.
		build := entry.build
		v.lock.Unlock()

		select {
		case <-ctx.Done():
			return credentialClient{}, ctx.Err()
		case <-build.done:
		}

		v.lock.Lock()
		if v.activeAliasLocked(alias) != entry {
			v.lock.Unlock()
			return credentialClient{}, dom.ErrCredentialsUnavailable
		}

		// If only the initiating caller canceled, a live waiter can try again.
		if build.err != nil && !build.canceled {
			v.lock.Unlock()
			return credentialClient{}, build.err
		}
	}
}

// The caller hands off the view lock. Release it during network I/O so a
// credential change can cancel this probe. Return with the lock released.
func (v *credentialView) buildClientLocked(
	ctx context.Context, entry *credentialAlias, alias string, timeout time.Duration, buildClient buildCredentialClient,
) (credentialClient, error) {
	// Bound Swift and S3 probes by the provider's stale limit when there is no HTTP timeout.
	if v.managed && timeout <= 0 {
		timeout = v.maxStale
	}

	var probeCtx context.Context
	var cancel context.CancelFunc
	if v.managed && timeout > 0 {
		probeCtx, cancel = context.WithTimeout(ctx, timeout)
	} else {
		probeCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	build := &credentialClientBuild{
		done:   make(chan struct{}),
		cancel: cancel,
	}
	entry.build = build
	v.lock.Unlock()

	client, err := buildClient(probeCtx, entry.pair)

	v.lock.Lock()
	defer v.lock.Unlock()

	switch {
	case v.activeAliasLocked(alias) != entry:
		// Even a permanent failure for the old pair says nothing about its successor.
		err = dom.ErrCredentialsUnavailable

	case ctx.Err() != nil:
		err = ctx.Err()
		build.canceled = true

	case v.managed && probeCtx.Err() != nil:
		err = dom.ErrCredentialsUnavailable

	case err != nil:
		if v.managed && retryableCredentialProbeError(err) {
			err = dom.ErrCredentialsUnavailable
		}

	default:
		entry.client = client
	}

	entry.build = nil
	build.err = err
	close(build.done)

	if err != nil {
		return credentialClient{}, err
	}
	return client, nil
}

func retryableCredentialProbeError(err error) bool {
	if response, ok := errors.AsType[minio.ErrorResponse](err); ok {
		switch response.Code {
		case "InvalidAccessKeyId", "SignatureDoesNotMatch":
			return true
		}
		return response.StatusCode == http.StatusBadGateway || response.StatusCode == http.StatusServiceUnavailable
	}

	if response, ok := errors.AsType[gophercloud.ErrUnexpectedResponseCode](err); ok {
		switch response.Actual {
		case http.StatusUnauthorized, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
	}

	if networkError, ok := errors.AsType[net.Error](err); ok && networkError.Timeout() {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}

	// A forward proxy can wrap a dial error in another network operation.
	opErr, isNetworkOp := errors.AsType[*net.OpError](err)
	for opErr != nil {
		switch opErr.Op {
		case "dial", "read", "write":
			return true
		}
		opErr, _ = errors.AsType[*net.OpError](opErr.Err)
	}
	if isNetworkOp {
		return false
	}

	transportErr, ok := errors.AsType[*url.Error](err)
	if !ok || !strings.EqualFold(transportErr.Op, http.MethodGet) || errors.Is(transportErr.Err, http.ErrSchemeMismatch) {
		return false
	}

	_, certificateError := errors.AsType[*tls.CertificateVerificationError](transportErr.Err)
	_, recordError := errors.AsType[tls.RecordHeaderError](transportErr.Err)
	_, alertError := errors.AsType[tls.AlertError](transportErr.Err)
	if certificateError || recordError || alertError {
		return false
	}

	// Go drops CONNECT status codes and MinIO replaces transport EOF with text.
	// Retry ambiguous transport failures to avoid dropping already queued work.
	switch transportErr.Err.Error() {
	case http.StatusText(http.StatusBadRequest), http.StatusText(http.StatusUnauthorized),
		http.StatusText(http.StatusForbidden), http.StatusText(http.StatusProxyAuthRequired):
		return false
	default:
		return true
	}
}

func (r *clients) AsSwift(ctx context.Context, storage string, user string) (*gophercloud.ServiceClient, error) {
	address, err := r.credsSvc.GetSwiftAddress(storage)
	if err != nil {
		return nil, err
	}

	build := func(probeCtx context.Context, pair credentialPair) (credentialClient, error) {
		client, err := swift.NewClient(probeCtx, address, pair.swift)
		return credentialClient{swift: client}, err
	}
	client, err := r.clientFor(ctx, storage, user, dom.Swift, 0, build)
	return client.swift, err
}

func (r *clients) AsCommon(ctx context.Context, storage string, user string) (Common, error) {
	storageType, ok := r.credsSvc.Storages()[storage]
	if !ok {
		return nil, fmt.Errorf("%w: unknown storage %q", dom.ErrInvalidArg, storage)
	}
	switch storageType {
	case dom.S3:
		client, err := r.AsS3(ctx, storage, user)
		if err != nil {
			return nil, err
		}
		return WrapS3common(client), nil
	case dom.Swift:
		client, err := r.AsSwift(ctx, storage, user)
		if err != nil {
			return nil, err
		}
		return WrapSwiftCommon(client), nil
	default:
		return nil, fmt.Errorf("%w: unsupported storage type %q for storage %q", dom.ErrInvalidStorageConfig, storageType, storage)
	}
}
