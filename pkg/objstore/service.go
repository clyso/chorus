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
	"errors"
	"fmt"
	"io"
	"iter"
	"sync"
	"time"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/objects"
	"github.com/minio/minio-go/v7"
	"golang.org/x/sync/semaphore"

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
	IsLatest       bool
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

	// Use a single revision for both the decision and the client probe.
	// Redis can replace a literal with a reference while another client
	// starts. Only a later task or request should fetch the new value.
	startup := creds.Snapshot()
	for storage, kind := range creds.Storages() {
		for _, info := range startup.ListCredentials(storage) {
			if info.UsesProvider {
				continue
			}

			var err error
			switch kind {
			case dom.S3:
				_, err = registry.s3Client(ctx, startup, storage, startup.S3Identity(storage, info.Alias))
			case dom.Swift:
				_, err = registry.swiftClient(ctx, startup, storage, info.Alias)
			default:
				return nil, fmt.Errorf("%w: unsupported storage type %q for storage %q", dom.ErrInvalidStorageConfig, kind, storage)
			}
			if err != nil {
				return nil, fmt.Errorf("unable to initialize %s client for storage %q user %q: %w", kind, storage, info.Alias, err)
			}
		}
	}
	return registry, nil
}

var _ Clients = (*clients)(nil)

type clients struct {
	metricsSvc   metrics.Service
	credsSvc     CredsService
	s3Clients    clientCache[s3.CredentialsV4, s3client.Client]
	swiftClients clientCache[swift.Credentials, *gophercloud.ServiceClient]
}

type clientKey struct {
	storage    string
	user       string
	credential string
}

type clientCache[Pair comparable, Client any] struct {
	slots map[clientKey]*clientSlot[Pair, Client]
	lock  sync.Mutex
}

type clientSlot[Pair comparable, Client any] struct {
	gate   *semaphore.Weighted
	pair   Pair
	client Client
	ready  bool
}

func (c *clientCache[Pair, Client]) slot(key clientKey) *clientSlot[Pair, Client] {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.slots == nil {
		c.slots = make(map[clientKey]*clientSlot[Pair, Client])
	}
	if c.slots[key] == nil {
		c.slots[key] = &clientSlot[Pair, Client]{gate: semaphore.NewWeighted(1)}
	}
	return c.slots[key]
}

// Every caller resolves the pair before consulting the client cache. Only
// callers for the same alias wait for its S3 probe or Keystone login.
func (c *clientCache[Pair, Client]) get(ctx context.Context, key clientKey, pair Pair, create func() (Client, error)) (Client, error) {
	slot := c.slot(key)
	if err := slot.gate.Acquire(ctx, 1); err != nil {
		var zero Client
		return zero, err
	}
	defer slot.gate.Release(1)

	if slot.ready && slot.pair == pair {
		return slot.client, nil
	}

	client, err := create()
	if err != nil {
		return client, err
	}

	slot.pair = pair
	slot.client = client
	slot.ready = true
	return client, nil
}

func (r *clients) AsS3(ctx context.Context, storage, user string) (s3client.Client, error) {
	return r.s3Client(ctx, r.credsSvc, storage, s3.Identity{
		User:       user,
		Credential: user,
	})
}

// AsProxyS3 checks the caller on the final destination before consulting the
// cache. A route change must never give a caller the policy owner's client.
func (r *clients) AsProxyS3(ctx context.Context, storage string, caller s3.Identity) (s3client.Client, error) {
	snapshot := r.credsSvc.Snapshot()
	if caller.User == "" || snapshot.S3Identity(storage, caller.Credential) != caller {
		return nil, dom.ErrAuth
	}
	return r.s3Client(ctx, snapshot, storage, caller)
}

func (r *clients) s3Client(ctx context.Context, source CredentialReader, storage string, caller s3.Identity) (s3client.Client, error) {
	pair, err := source.GetS3Credentials(ctx, storage, caller.Credential)
	if err != nil {
		return nil, err
	}

	key := clientKey{
		storage:    storage,
		user:       caller.User,
		credential: caller.Credential,
	}
	return r.s3Clients.get(ctx, key, pair, func() (s3client.Client, error) {
		address, err := r.credsSvc.GetS3Address(storage)
		if err != nil {
			return nil, err
		}
		return s3client.NewClient(ctx, r.metricsSvc, address, pair, storage, caller.User)
	})
}

func (r *clients) AsSwift(ctx context.Context, storage, user string) (*gophercloud.ServiceClient, error) {
	return r.swiftClient(ctx, r.credsSvc, storage, user)
}

func (r *clients) swiftClient(ctx context.Context, source CredentialReader, storage, user string) (*gophercloud.ServiceClient, error) {
	pair, err := source.GetSwiftCredentials(ctx, storage, user)
	if err != nil {
		return nil, err
	}

	key := clientKey{
		storage: storage,
		user:    user,
	}
	return r.swiftClients.get(ctx, key, pair, func() (*gophercloud.ServiceClient, error) {
		address, err := r.credsSvc.GetSwiftAddress(storage)
		if err != nil {
			return nil, err
		}
		return swift.NewClient(ctx, address, pair)
	})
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
