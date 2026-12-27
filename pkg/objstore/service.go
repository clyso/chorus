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
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gophercloud/gophercloud/v2"
	"golang.org/x/sync/semaphore"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/swift"
)

const objectPartSize = 16 << 20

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
	Tags           map[string]string
	TagCount       *int
	Key            string
	VersionID      string
	Etag           string
	Size           uint64
	IsLatest       bool
	IsDeleteMarker bool
	IsPrefix       bool
}

type commonListOptions struct {
	delimiter string
	prefix    string
	after     string
	versioned bool
	limit     uint32
}

func listOptions(opts []func(*commonListOptions)) commonListOptions {
	var o commonListOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// WithDelimiter groups current keys into prefixes. Prefixes have IsPrefix set.
func WithDelimiter(delimiter string) func(*commonListOptions) {
	return func(o *commonListOptions) {
		o.delimiter = delimiter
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

// ObjectHeaders preserves the difference between absent and empty content
// headers. VersionID and LastModified describe the revision that was read.
type ObjectHeaders struct {
	ContentType        *string
	ContentEncoding    *string
	ContentDisposition *string
	ContentLanguage    *string
	CacheControl       *string
	Expires            *time.Time
	Metadata           map[string]string
	LastModified       *time.Time
	VersionID          string
}

// The caller owns the body and must check read and close errors before publishing a copy.
type ObjectReader interface {
	io.ReadCloser
	Headers() ObjectHeaders
}

// ObjectWriter stages an exact number of bytes. Call Abort on exit, including
// after a failed Commit. A successful Commit makes Abort a no-op.
type ObjectWriter interface {
	io.Writer
	Commit(ctx context.Context) (CommonObjectInfo, error)
	Abort(ctx context.Context) error
}

// ObjectWriteOptions requests the original version and owner where the
// destination supports them. Tags are applied with the content.
type ObjectWriteOptions struct {
	Tags map[string]string
	ACL  *dom.ObjectACL
	// BeforeRetry can stop a replacement PUT after a rejected owner or grant.
	BeforeRetry func() error
	VersionID   string
	// KeepOwner asks the storage to keep the owner even when it rejects the grants.
	KeepOwner bool
}

type ObjectACLOptions struct {
	// BeforeWrite runs after the destination ACL read and before the update.
	BeforeWrite    func() error
	VersionID      string
	PreserveGrants bool
	// KeepOwnerAccess keeps the copy readable by the destination account.
	KeepOwnerAccess bool
}

type objectRange struct {
	offset uint64
	length uint64
}

type commonObjectOptions struct {
	revision  *CommonObjectInfo
	span      *objectRange
	versionID string
}

func objectOptions(opts []func(*commonObjectOptions)) commonObjectOptions {
	var o commonObjectOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// WithRevision pins GetObject to a known size and version or ETag.
func WithRevision(info CommonObjectInfo) func(*commonObjectOptions) {
	return func(o *commonObjectOptions) {
		o.revision = &info
	}
}

// WithRange requests exactly length bytes starting at offset.
func WithRange(offset, length uint64) func(*commonObjectOptions) {
	return func(o *commonObjectOptions) {
		o.span = &objectRange{
			offset: offset,
			length: length,
		}
	}
}

func WithVersionID(versionID string) func(o *commonObjectOptions) {
	return func(o *commonObjectOptions) {
		o.versionID = versionID
	}
}

type commonPutOptions struct {
	contentType     string
	unsignedPayload bool
}

type PutObjectOption func(o *commonPutOptions)

func putOptions(opts []PutObjectOption) commonPutOptions {
	var o commonPutOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

func WithContentType(contentType string) PutObjectOption {
	return func(o *commonPutOptions) {
		o.contentType = contentType
	}
}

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

	GetObject(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (ObjectReader, error)
	PutObject(ctx context.Context, bucket, name string, reader io.Reader, size uint64, opts ...PutObjectOption) error
	// ValidateObjectWrite checks local name and size limits without starting an upload.
	ValidateObjectWrite(name string, size uint64) error
	NewObjectWriter(ctx context.Context, bucket, name string, size uint64,
		headers ObjectHeaders, options ObjectWriteOptions) (ObjectWriter, error)

	ObjectInfo(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (*CommonObjectInfo, error)
	ObjectExists(ctx context.Context, bucket string, name string, opts ...func(o *commonObjectOptions)) (bool, error)
	ObjectTags(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (map[string]string, error)
	SetObjectTags(ctx context.Context, bucket, name string, tags map[string]string, opts ...func(*commonObjectOptions)) error
	CanSetObjectOwner() bool
	SupportsObjectTags(ctx context.Context, bucket, name string) (bool, error)
	ObjectACL(ctx context.Context, bucket, name string, opts ...func(*commonObjectOptions)) (dom.ObjectACL, error)
	SetObjectACL(ctx context.Context, bucket, name string, acl dom.ObjectACL, options ObjectACLOptions) error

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

func readOptions(name string, opts []func(*commonObjectOptions)) (commonObjectOptions, error) {
	o := objectOptions(opts)
	if span := o.span; span != nil && (span.length == 0 || span.offset > math.MaxInt64 || span.length > math.MaxInt64-span.offset) {
		return o, fmt.Errorf("%w: invalid object range", dom.ErrInvalidArg)
	}

	info := o.revision
	if info == nil {
		return o, nil
	}
	if info.Key != "" && info.Key != name ||
		o.versionID != "" && o.versionID != info.VersionID ||
		info.Size > math.MaxInt64 ||
		o.span != nil && o.span.offset+o.span.length > info.Size {
		return o, fmt.Errorf("%w: inconsistent object revision", dom.ErrInvalidArg)
	}

	o.versionID = info.VersionID
	if o.versionID == "" || o.versionID == "null" {
		// A null version can be overwritten while versioning is suspended.
		o.versionID = ""
		tag := strings.Trim(info.Etag, `"`)
		if tag == "" || strings.ContainsAny(tag, "\"\r\n") {
			return o, fmt.Errorf("%w: missing or invalid source ETag", dom.ErrInvalidArg)
		}
	}
	return o, nil
}

func (o commonObjectOptions) ifMatch() string {
	if o.revision == nil || o.versionID != "" {
		return ""
	}
	return `"` + strings.Trim(o.revision.Etag, `"`) + `"`
}

func (o commonObjectOptions) readStatus() int {
	if o.span != nil {
		return http.StatusPartialContent
	}
	return http.StatusOK
}

func (o commonObjectOptions) rangeHeader() string {
	if o.span == nil {
		return ""
	}
	return fmt.Sprintf("bytes=%d-%d", o.span.offset, o.span.offset+o.span.length-1)
}

type objectReader struct {
	body      io.ReadCloser
	next      func() (*objectReader, error)
	headers   ObjectHeaders
	remaining int64
}

// The SDKs collapse repeated headers. Check the original response before
// selecting a value that might become the only copy of a property.
func (o commonObjectOptions) reader(body io.ReadCloser, h http.Header, versionHeader, metadataPrefix string) (*objectReader, error) {
	out := &objectReader{
		body:      body,
		remaining: -1,
	}
	if err := out.checkResponse(o, h, versionHeader, metadataPrefix); err != nil {
		_ = body.Close()
		return nil, err
	}
	return out, nil
}

func (r *objectReader) checkResponse(o commonObjectOptions, h http.Header, versionHeader, metadataPrefix string) error {
	if length := h.Get("Content-Length"); length != "" {
		n, err := strconv.ParseInt(length, 10, 64)
		if err != nil || n < 0 {
			return fmt.Errorf("%w: invalid source length", dom.ErrStorageUnavailable)
		}
		r.remaining = n
	}

	r.headers.VersionID = h.Get(versionHeader)
	if src := o.revision; src != nil {
		if src.VersionID != "" && src.VersionID != r.headers.VersionID ||
			src.Etag != "" && strings.Trim(src.Etag, `"`) != strings.Trim(h.Get("ETag"), `"`) ||
			o.span == nil && r.remaining != int64(src.Size) {
			return fmt.Errorf("%w: source is incomplete or changed during transfer", dom.ErrStorageUnavailable)
		}
	}

	if span := o.span; span != nil {
		bounds, size, _ := strings.Cut(h.Get("Content-Range"), "/")
		total, err := strconv.ParseUint(size, 10, 64)
		end := span.offset + span.length
		if err != nil || total < end ||
			o.revision != nil && total != o.revision.Size ||
			bounds != fmt.Sprintf("bytes %d-%d", span.offset, end-1) ||
			r.remaining != int64(span.length) {
			return fmt.Errorf("%w: invalid source range", dom.ErrStorageUnavailable)
		}
	} else if h.Get("Content-Range") != "" {
		return fmt.Errorf("%w: unexpected source range", dom.ErrStorageUnavailable)
	}

	return r.readHeaders(h, versionHeader, metadataPrefix)
}

func (r *objectReader) readHeaders(h http.Header, versionHeader, metadataPrefix string) error {
	versionHeader = http.CanonicalHeaderKey(versionHeader)
	metadataPrefix = http.CanonicalHeaderKey(metadataPrefix)

	for name, values := range h {
		if len(values) != 1 {
			switch name {
			case "Content-Type", "Content-Encoding", "Content-Language", "Content-Disposition",
				"Cache-Control", "Expires", "Last-Modified", "Etag", "Content-Range", "Content-Length", versionHeader:
				return fmt.Errorf("%w: ambiguous object header", dom.ErrStorageUnavailable)
			}
		}

		field, found := strings.CutPrefix(name, metadataPrefix)
		if !found {
			continue
		}
		if field == "" || len(values) != 1 {
			return fmt.Errorf("%w: invalid object metadata", dom.ErrStorageUnavailable)
		}
		if r.headers.Metadata == nil {
			r.headers.Metadata = make(map[string]string)
		}
		r.headers.Metadata[strings.ToLower(field)] = values[0]
	}

	r.headers.ContentType = headerValue(h, "Content-Type")
	r.headers.ContentEncoding = headerValue(h, "Content-Encoding")
	r.headers.ContentLanguage = headerValue(h, "Content-Language")
	r.headers.ContentDisposition = headerValue(h, "Content-Disposition")
	r.headers.CacheControl = headerValue(h, "Cache-Control")

	if h.Values("Expires") != nil {
		expires, err := http.ParseTime(h.Get("Expires"))
		if err != nil {
			return fmt.Errorf("%w: invalid source Expires value", dom.ErrInvalidArg)
		}
		r.headers.Expires = &expires
	}
	if h.Values("Last-Modified") != nil {
		modified, err := http.ParseTime(h.Get("Last-Modified"))
		if err != nil {
			return fmt.Errorf("%w: invalid source modification time", dom.ErrStorageUnavailable)
		}
		r.headers.LastModified = &modified
	}
	return nil
}

func headerValue(h http.Header, name string) *string {
	if h.Values(name) == nil {
		return nil
	}
	return new(h.Get(name))
}

func (r *objectReader) Headers() ObjectHeaders {
	return r.headers
}

func (r *objectReader) Read(p []byte) (int, error) {
	if r.body == nil {
		if r.next == nil {
			return 0, io.ErrClosedPipe
		}
		part, err := r.next()
		if err != nil {
			return 0, err
		}
		r.body = part.body
		r.remaining = part.remaining
		r.next = part.next
	}

	n, err := r.body.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		return n, fmt.Errorf("%w: interrupted source read", dom.ErrStorageUnavailable)
	}
	if r.remaining >= 0 {
		r.remaining -= int64(n)
		if r.remaining < 0 || errors.Is(err, io.EOF) && r.remaining != 0 {
			return n, fmt.Errorf("%w: source range length mismatch", dom.ErrStorageUnavailable)
		}
	}

	if !errors.Is(err, io.EOF) || r.next == nil {
		return n, err
	}
	return n, r.closeBody()
}

func (r *objectReader) Close() error {
	r.next = nil
	return r.closeBody()
}

func (r *objectReader) closeBody() error {
	if r.body == nil {
		return nil
	}

	err := r.body.Close()
	r.body = nil
	if err != nil {
		return fmt.Errorf("%w: unable to close source", dom.ErrStorageUnavailable)
	}
	return nil
}

type objectWriter struct {
	ctx       context.Context
	err       error
	stage     func([]byte) error
	publish   func(context.Context, []byte) (CommonObjectInfo, error)
	discard   func(context.Context) error
	buffer    []byte
	remaining uint64
}

func newObjectWriter(ctx context.Context, size uint64) *objectWriter {
	return &objectWriter{
		ctx:       ctx,
		buffer:    make([]byte, 0, min(objectPartSize, size)),
		remaining: size,
	}
}

func (w *objectWriter) Write(data []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if uint64(len(data)) > w.remaining {
		w.err = fmt.Errorf("%w: oversized object data", dom.ErrInvalidArg)
		return 0, w.err
	}

	written := 0
	for len(data) > 0 {
		if w.err = w.ctx.Err(); w.err != nil {
			return written, w.err
		}
		n := min(len(data), cap(w.buffer)-len(w.buffer))
		w.buffer = append(w.buffer, data[:n]...)
		w.remaining -= uint64(n)
		written += n
		data = data[n:]

		// Commit must not start another part after the caller's final checks.
		if w.stage != nil && (w.remaining == 0 || len(w.buffer) == cap(w.buffer)) {
			if w.err = w.stage(w.buffer); w.err != nil {
				return written, w.err
			}
			w.buffer = w.buffer[:0]
		}
	}
	return written, nil
}

func (w *objectWriter) Commit(ctx context.Context) (CommonObjectInfo, error) {
	if w.err != nil {
		return CommonObjectInfo{}, w.err
	}

	w.err = io.ErrClosedPipe
	if err := w.ctx.Err(); err != nil {
		return CommonObjectInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return CommonObjectInfo{}, err
	}
	if w.remaining != 0 {
		return CommonObjectInfo{}, fmt.Errorf("%w: incomplete transfer", dom.ErrStorageUnavailable)
	}

	info, err := w.publish(ctx, w.buffer)
	if err == nil {
		w.discard = nil
	}
	w.buffer = nil
	return info, err
}

func (w *objectWriter) Abort(ctx context.Context) error {
	w.err = io.ErrClosedPipe
	w.buffer = nil

	discard := w.discard
	if discard == nil {
		return nil
	}
	w.discard = nil
	return discard(ctx)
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
