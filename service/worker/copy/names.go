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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/singleflight"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/objstore"
)

// chorus-v1 hides the full S3 key, including any slashes. The common
// prefix lets a writer find the naming key of an existing encrypted bucket. Each
// authenticated record carries that wrapped key and the original name.

const (
	maxObjectNameBytes = 1024
	maxCachedBuckets   = 256
	namePrefix         = "ch1."
	nameKeyLabel       = "chorus-v1/name-key"
	objectNameLabel    = "chorus-v1/object-name"
)

type bucketNames struct {
	bucket  string
	prefix  string
	wrapped string
	key     []byte
}

func openBucketNames(ctx context.Context, keys DataKeys, bucket, wrapped string) (*bucketNames, error) {
	if len(wrapped) == 0 || len(wrapped) > maxWrappedKey {
		return nil, fmt.Errorf("%w: invalid wrapped name key", dom.ErrInvalidArg)
	}
	key, err := keys.Unwrap(ctx, wrapped)
	if err != nil {
		return nil, fmt.Errorf("unable to open object name key: %w", err)
	}
	if len(key) != dataKeyBytes {
		return nil, fmt.Errorf("%w: invalid object name key length", dom.ErrInvalidArg)
	}

	group := sha256.Sum256(nameFields(nameKeyLabel, bucket, wrapped))
	return &bucketNames{
		bucket:  bucket,
		prefix:  namePrefix + base64.RawURLEncoding.EncodeToString(group[:]) + "/",
		wrapped: wrapped,
		key:     key,
	}, nil
}

func (n *bucketNames) stored(original string) string {
	mac := hmac.New(sha256.New, n.key)
	mac.Write(nameFields(objectNameLabel, n.bucket, original))
	return n.prefix + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func nameFields(label, bucket, value string) []byte {
	var result []byte
	for _, field := range []string{
		label,
		bucket,
		value,
	} {
		result = binary.BigEndian.AppendUint16(result, uint16(len(field)))
		result = append(result, field...)
	}
	return result
}

// A name is a hint for opening the record, never the source of a restored
// path. An ordinary S3 object can have exactly the same shape.
func mayHideName(key string) bool {
	digestLen := base64.RawURLEncoding.EncodedLen(sha256.Size)
	return len(key) == len(namePrefix)+2*digestLen+1 &&
		strings.HasPrefix(key, namePrefix) && key[len(namePrefix)+digestLen] == '/'
}

// InspectDestination finds the wrapped naming key before the new replication
// policy is sealed. A user replication shares one key across its buckets.
// Each bucket has its own prefix and object IDs.
func (r *S3CopySvc) InspectDestination(ctx context.Context, id entity.UniversalReplicationID, reader *Encryption) (string, error) {
	dst, err := r.clientRegistry.AsCommon(ctx, id.ToStorage(), id.User())
	if err != nil {
		return "", fmt.Errorf("unable to open destination storage: %w", err)
	}
	if reader.Mode != entity.ModeMigration {
		return reader.inspectBackup(ctx, dst, id)
	}
	if bucket, ok := id.AsBucketID(); ok {
		return reader.firstNameKey(ctx, dst, bucket.ToBucket)
	}

	src, err := r.clientRegistry.AsCommon(ctx, id.FromStorage(), id.User())
	if err != nil {
		return "", fmt.Errorf("unable to open source storage: %w", err)
	}
	buckets, err := src.ListBuckets(ctx)
	if err != nil {
		return "", fmt.Errorf("unable to list source buckets: %w", err)
	}

	for _, bucket := range buckets {
		wrapped, err := reader.firstNameKey(ctx, dst, bucket)
		if err != nil || wrapped != "" {
			return wrapped, err
		}
	}
	return "", nil
}

func (e *Encryption) firstNameKey(ctx context.Context, client objstore.Common, bucket string) (string, error) {
	var key string
	for object, err := range client.ListObjects(ctx, bucket, objstore.WithLimit(1)) {
		if errors.Is(err, objstore.ErrBucketDoesntExist) {
			return "", nil
		}
		if err != nil {
			return "", fmt.Errorf("unable to inspect encrypted bucket: %w", err)
		}
		if object.Key == "" {
			return "", fmt.Errorf("%w: incomplete encrypted bucket listing", dom.ErrStorageUnavailable)
		}
		key = object.Key
		break
	}
	if key == "" {
		return "", nil
	}
	if !mayHideName(key) {
		return "", fmt.Errorf("%w: encrypted bucket contains visible object names", dom.ErrInvalidArg)
	}

	sample, err := e.openRecord(ctx, client, bucket, key)
	if err != nil {
		if errors.Is(err, dom.ErrNotFound) {
			return "", fmt.Errorf("%w: encrypted bucket changed while reading its name key", dom.ErrStorageUnavailable)
		}
		return "", err
	}
	if err := sample.Close(); err != nil {
		return "", err
	}
	if sample.names == nil {
		return "", fmt.Errorf("%w: encrypted bucket contains visible object names", dom.ErrInvalidArg)
	}
	if err := e.checkNamePrefix(ctx, client, sample.names, false); err != nil {
		return "", err
	}
	return sample.names.wrapped, nil
}

// CheckBucketNames prevents a visible-name writer from mixing names in a
// bucket with obfuscated names, and a reader from applying rules to unrelated paths.
func (e *Encryption) CheckBucketNames(ctx context.Context, client objstore.Common, bucket string) error {
	if !e.Decrypting() || e.Options.ObfuscateNames {
		_, err := e.writerNames(ctx, client, bucket)
		return err
	}
	return e.checkVisibleNames(ctx, client, bucket)
}

func (e *Encryption) checkVisibleNames(ctx context.Context, client objstore.Common, bucket string) error {
	for object, err := range client.ListObjects(ctx, bucket, objstore.WithPrefix(namePrefix)) {
		if err != nil {
			return fmt.Errorf("unable to inspect encrypted bucket: %w", err)
		}
		if e.reserved(object.Key) || !mayHideName(object.Key) {
			continue
		}

		hidden, err := protectedRecord(ctx, client, bucket, object)
		if err != nil {
			return err
		}
		if !hidden {
			continue
		}
		if e.Decrypting() {
			return fmt.Errorf("%w: lifecycle and policy must be false when recovering hidden names", dom.ErrInvalidArg)
		}
		return fmt.Errorf("%w: encrypted bucket already uses obfuscated names", dom.ErrInvalidArg)
	}
	return nil
}

// A visible filename can look just like an identifier. A writer with only
// permission to generate data keys can check the public mode byte. A restore
// always authenticates it together with the original name and data.
func protectedRecord(ctx context.Context, client objstore.Common, bucket string, object objstore.CommonObjectInfo) (bool, error) {
	// A listing can report zero both for an empty object and for an omitted
	// size. Confirm it before allowing visible names in this bucket.
	if object.Size == 0 {
		info, err := client.ObjectInfo(ctx, bucket, object.Key)
		if err != nil {
			return false, fmt.Errorf("unable to confirm object size: %w", err)
		}
		object = *info
	}
	if object.Size < uint64(recordPreambleSize) {
		return false, nil
	}

	length := uint64(recordModeSize)
	body, err := client.GetObject(ctx, bucket, object.Key, objstore.WithRevision(object), objstore.WithRange(0, length))
	if err != nil {
		return false, fmt.Errorf("unable to check object name mode: %w", err)
	}

	header, err := io.ReadAll(io.LimitReader(body, int64(length)+1))
	if closeErr := body.Close(); closeErr != nil {
		return false, closeErr
	}
	if err != nil || uint64(len(header)) != length {
		return false, fmt.Errorf("%w: incomplete encrypted object header", dom.ErrStorageUnavailable)
	}
	return recordHidesName([recordModeSize]byte(header))
}

// ObjectTarget holds the authenticated beginning of a record while the
// handler acquires the destination lock. Copying continues the same stream.
type ObjectTarget struct {
	Name   string
	names  *bucketNames
	source storedObject
	input  objstore.ObjectReader
	stream *recordStream
}

func (t *ObjectTarget) Close() error {
	if t == nil || t.input == nil {
		return nil
	}
	in := t.input
	t.input = nil
	return in.Close()
}

// SourceVersion is only for reads. The restored version belongs to a
// different bucket and may have a different ID.
func (t *ObjectTarget) SourceVersion(fallback string) string {
	if t == nil || t.input == nil {
		return fallback
	}
	return t.source.info.VersionID
}

// CheckSource guards a separate tag or ACL read. A replacement can become
// visible in storage before its notification reaches the Worker.
func (t *ObjectTarget) CheckSource(ctx context.Context) error {
	if t == nil || t.input == nil {
		return nil
	}
	src := t.source
	stat, err := src.client.ObjectInfo(ctx, src.bucket, src.info.Key)
	if err != nil {
		return fmt.Errorf("unable to recheck encrypted object: %w", err)
	}
	return src.checkRevision(*stat)
}

func (e *Encryption) NeedsTarget(key string) bool {
	return e.Mode == entity.ModeRestore || !e.Decrypting() || mayHideName(key)
}

func (e *Encryption) PrepareTarget(ctx context.Context, client objstore.Common, bucket, key string) (*ObjectTarget, error) {
	if !e.Decrypting() {
		names, err := e.writerNames(ctx, client, bucket)
		if err != nil {
			return nil, err
		}
		if names == nil {
			return &ObjectTarget{Name: key}, nil
		}
		return &ObjectTarget{
			Name:  names.stored(key),
			names: names,
		}, nil
	}

	target, err := e.openRecord(ctx, client, bucket, key)
	if err != nil {
		return nil, err
	}

	props := target.stream.properties
	if e.Mode == entity.ModeRestore &&
		(props.Backup == nil || e.reserved(target.Name) || props.NameKey != e.Options.WrappedNameKey) {
		_ = target.Close()
		return nil, fmt.Errorf("%w: object does not belong to this backup", dom.ErrInvalidArg)
	}
	if target.names == nil {
		return target, nil
	}

	if e.Mode == entity.ModeMigration && (features.Policy(ctx) || features.Lifecycle(ctx)) {
		_ = target.Close()
		return nil, fmt.Errorf("%w: lifecycle and policy must be false when recovering hidden names", dom.ErrInvalidArg)
	}

	_, err = e.bucketNames.load(bucket, func() (*bucketNames, error) {
		if err := e.checkNamePrefix(ctx, client, target.names, false); err != nil {
			return nil, err
		}
		return target.names, nil
	})
	if err != nil {
		_ = target.Close()
		return nil, err
	}
	return target, nil
}

func (e *Encryption) openRecord(ctx context.Context, client objstore.Common, bucket, key string) (*ObjectTarget, error) {
	stat, err := client.ObjectInfo(ctx, bucket, key)
	if err != nil {
		return nil, fmt.Errorf("unable to stat encrypted object: %w", err)
	}

	names, _ := e.bucketNames.get(bucket)
	id := recordID{
		encryptedBucket: bucket,
		storedKey:       key,
		names:           names,
	}
	return id.open(ctx, e.Keys, client, *stat, nil)
}

func (id recordID) open(ctx context.Context, keys DataKeys, client objstore.Common,
	stat objstore.CommonObjectInfo, raw io.Writer) (*ObjectTarget, error) {
	in, err := client.GetObject(ctx, id.encryptedBucket, id.storedKey, objstore.WithRevision(stat))
	if err != nil {
		return nil, err
	}

	var body io.Reader = in
	if raw != nil {
		body = io.TeeReader(in, raw)
	}
	stream, err := id.decrypt(ctx, keys, int64(stat.Size), body)
	if err != nil {
		_ = in.Close()
		return nil, recordError(err)
	}

	return &ObjectTarget{
		Name:   stream.properties.Key,
		stream: stream,
		source: storedObject{
			client: client,
			bucket: id.encryptedBucket,
			info:   stat,
		},
		input: in,
		names: stream.names,
	}, nil
}

// Cache only successful checks. A user-level replication can visit many
// buckets. Eviction only repeats the check with the same policy key.
type bucketNameCache struct {
	once    sync.Once
	entries *lru.Cache[string, *bucketNames]
	pending singleflight.Group
}

func (c *bucketNameCache) get(bucket string) (*bucketNames, bool) {
	c.once.Do(func() {
		c.entries, _ = lru.New[string, *bucketNames](maxCachedBuckets)
	})
	return c.entries.Get(bucket)
}

func (c *bucketNameCache) load(bucket string, f func() (*bucketNames, error)) (*bucketNames, error) {
	if names, ok := c.get(bucket); ok {
		return names, nil
	}
	v, err, _ := c.pending.Do(bucket, func() (any, error) {
		if cached, ok := c.get(bucket); ok {
			return cached, nil
		}
		names, err := f()
		if err != nil {
			return nil, err
		}
		c.entries.Add(bucket, names)
		return names, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*bucketNames), nil
}

func (e *Encryption) writerNames(ctx context.Context, client objstore.Common, bucket string) (*bucketNames, error) {
	return e.bucketNames.load(bucket, func() (*bucketNames, error) {
		if !e.Options.ObfuscateNames {
			return nil, e.checkVisibleNames(ctx, client, bucket)
		}
		names, err := openBucketNames(ctx, e.Keys, bucket, e.Options.WrappedNameKey)
		if err != nil {
			return nil, err
		}
		if err := e.checkNamePrefix(ctx, client, names, true); err != nil {
			return nil, err
		}
		return names, nil
	})
}

func (e *Encryption) reserved(key string) bool {
	return e.BackupPrefix != "" && strings.HasPrefix(key, e.BackupPrefix)
}

// Inspect each level of the reserved path. Ignoring just its first component
// would also hide unrelated objects next to a nested backup prefix.
func (e *Encryption) checkNamePrefix(ctx context.Context, client objstore.Common, names *bucketNames, allowEmpty bool) error {
	if strings.HasPrefix(e.BackupPrefix, names.prefix) {
		return fmt.Errorf("%w: backup prefix overlaps the encrypted object names", dom.ErrInvalidArg)
	}
	found := false
	dir := ""
	for {
		next := ""
		entries := client.ListObjects(ctx, names.bucket,
			objstore.WithPrefix(dir), objstore.WithDelimiter("/"), objstore.WithLimit(3))
		for entry, err := range entries {
			if err != nil {
				return fmt.Errorf("unable to inspect encrypted bucket prefixes: %w", err)
			}
			switch {
			case entry.IsPrefix && entry.Key == names.prefix && !found:
				found = true
			case entry.IsPrefix && len(entry.Key) > len(dir) && strings.HasPrefix(e.BackupPrefix, entry.Key):
				next = entry.Key
			default:
				return fmt.Errorf("%w: encrypted bucket contains mixed object name formats or keys", dom.ErrInvalidArg)
			}
		}
		if next == "" || next == e.BackupPrefix {
			break
		}
		dir = next
	}
	if !found && !allowEmpty {
		return fmt.Errorf("%w: missing encrypted bucket prefix", dom.ErrInvalidArg)
	}
	return nil
}
