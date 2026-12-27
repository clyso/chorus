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
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/objstore"
)

// Initial replication and live updates use the same object transfer. The
// source revision supplies both the data and its properties. Publication
// waits for a verified end of input and a final policy check.

var metadataName = regexp.MustCompile("^[a-z0-9!#$%&'*+.^_`|~-]+$")

// Encryption is shared by tasks using the same replication settings and
// resolved credentials. Streams and target names belong to one copy attempt.
type Encryption struct {
	Mode         entity.ReplicationMode
	BackupPrefix string
	Options      entity.ReplicationEncryption
	Keys         DataKeys
	bucketNames  bucketNameCache
}

func (e *Encryption) Decrypting() bool {
	return e.Options.Decrypting(e.Mode)
}

type storedObject struct {
	client objstore.Common
	bucket string
	info   objstore.CommonObjectInfo
}

func (s storedObject) checkRevision(current objstore.CommonObjectInfo) error {
	if s.info.VersionID != current.VersionID || s.info.Etag != current.Etag || s.info.Size != current.Size {
		return fmt.Errorf("%w: encrypted object changed before recovery", dom.ErrStorageUnavailable)
	}
	return nil
}

func (s storedObject) tags(ctx context.Context) (map[string]string, error) {
	if len(s.info.Tags) != 0 || s.info.TagCount != nil && *s.info.TagCount == 0 {
		return s.info.Tags, nil
	}

	tags, err := s.client.ObjectTags(ctx, s.bucket, s.info.Key, objstore.WithVersionID(s.info.VersionID))
	if s.info.TagCount == nil && errors.Is(err, dom.ErrNotImplemented) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("unable to get object tags: %w", err)
	}
	return tags, nil
}

type encryptedCopy struct {
	target *ObjectTarget
	cipher entity.Cipher
	format string
	keys   DataKeys
	write  objstore.ObjectWriteOptions
	backup *backupProperties
	mtime  *time.Time
}

func (opts Options) encryptedCopy(from, to File) (encryptedCopy, error) {
	encryption := opts.Encryption
	if !encryption.Options.ValidFormat() {
		return encryptedCopy{}, fmt.Errorf("%w: unsupported encryption format", dom.ErrInvalidArg)
	}
	if from.Version != "" || to.Version != "" {
		return encryptedCopy{}, fmt.Errorf("%w: invalid encrypted object destination or version", dom.ErrInvalidArg)
	}
	if encryption.Keys == nil {
		return encryptedCopy{}, fmt.Errorf("%w: replication key is unavailable", dom.ErrCredentialsUnavailable)
	}

	if !encryption.Decrypting() && encryption.Options.ObfuscateNames {
		target := opts.Target
		if target == nil || target.names == nil || target.Name != to.Name ||
			target.names.bucket != to.Bucket || target.names.wrapped != encryption.Options.WrappedNameKey ||
			target.names.stored(from.Name) != to.Name {
			return encryptedCopy{}, fmt.Errorf("%w: invalid encrypted object destination", dom.ErrInvalidArg)
		}
	}

	c := encryptedCopy{
		target: opts.Target,
		cipher: encryption.Options.Cipher,
		format: encryption.Options.Format,
		keys:   encryption.Keys,
	}
	if encryption.Decrypting() {
		c.format = entity.FormatAuto
	}
	return c, nil
}

func (c encryptedCopy) transfer(ctx context.Context, src storedObject, dst objstore.Common,
	to File, authorize func() error) (info objstore.CommonObjectInfo, err error) {
	defer func() { err = encryptedObjectError(ctx, err) }()

	name := src.info.Key
	if name == "" || len(name) > maxObjectNameBytes || !utf8.ValidString(name) || src.info.Size > math.MaxInt64 {
		return info, fmt.Errorf("%w: invalid object name or length for encrypted transfer", dom.ErrInvalidArg)
	}

	if c.format == entity.FormatChorusV1 {
		// A short stored key must not hide an unrepresentable restore key.
		if err := src.client.ValidateObjectWrite(name, src.info.Size); err != nil {
			return info, err
		}
	}

	target := c.target
	if target == nil {
		target = &ObjectTarget{Name: name}
	}
	if target.Name != to.Name {
		return info, fmt.Errorf("%w: unexpected encrypted copy destination", dom.ErrInvalidArg)
	}

	stream := target.stream
	if target.input != nil {
		// The source may have changed while waiting for the destination lock.
		if c.format != entity.FormatAuto || target.source.bucket != src.bucket || target.source.info.Key != name {
			return info, fmt.Errorf("%w: unexpected encrypted copy source", dom.ErrInvalidArg)
		}
		if err := target.source.checkRevision(src.info); err != nil {
			return info, err
		}
	} else {
		in, err := src.client.GetObject(ctx, src.bucket, name, objstore.WithRevision(src.info))
		if err != nil {
			return info, err
		}
		target.input = in
		defer target.Close()

		stream, err = c.newStream(ctx, src, to, target)
		if err != nil {
			return info, recordError(err)
		}
	}

	if stream.properties.Key != to.Name {
		return info, fmt.Errorf("%w: object name differs from the locked destination", dom.ErrInvalidArg)
	}
	if err := stream.properties.validateHeaders(); err != nil {
		return info, err
	}

	return uploadEncrypted(ctx, dst, to.Bucket, stream, c.write, func() error {
		if err := target.Close(); err != nil {
			return err
		}
		return authorize()
	})
}

func (c encryptedCopy) newStream(ctx context.Context, src storedObject, to File, target *ObjectTarget) (*recordStream, error) {
	if c.format == entity.FormatAuto {
		id := recordID{
			encryptedBucket: src.bucket,
			storedKey:       src.info.Key,
		}
		return id.decrypt(ctx, c.keys, int64(src.info.Size), target.input)
	}

	headers := target.input.Headers()
	props := objectProperties{
		Key:                src.info.Key,
		Size:               new(int64(src.info.Size)),
		Backup:             c.backup,
		VersionID:          headers.VersionID,
		LastModified:       headers.LastModified,
		ContentType:        headers.ContentType,
		ContentEncoding:    headers.ContentEncoding,
		ContentDisposition: headers.ContentDisposition,
		ContentLanguage:    headers.ContentLanguage,
		CacheControl:       headers.CacheControl,
		Metadata:           headers.Metadata,
		Expires:            headers.Expires,
	}
	if err := props.validateHeaders(); err != nil {
		return nil, err
	}
	if c.mtime != nil {
		props.LastModified = c.mtime
	}

	id := recordID{
		encryptedBucket: to.Bucket,
		storedKey:       to.Name,
		cipher:          c.cipher,
		names:           target.names,
	}
	return id.encrypt(ctx, c.format, c.keys, props, target.input)
}

func uploadEncrypted(ctx context.Context, dst objstore.Common, bucket string, stream *recordStream,
	options objstore.ObjectWriteOptions, authorize func() error) (objstore.CommonObjectInfo, error) {
	p := stream.properties
	if p.Size == nil || *p.Size < 0 {
		return objstore.CommonObjectInfo{}, fmt.Errorf("%w: invalid object size", dom.ErrInvalidArg)
	}

	headers := objstore.ObjectHeaders{
		ContentType:        p.ContentType,
		ContentEncoding:    p.ContentEncoding,
		ContentDisposition: p.ContentDisposition,
		ContentLanguage:    p.ContentLanguage,
		CacheControl:       p.CacheControl,
		Expires:            p.Expires,
		Metadata:           p.Metadata,
	}

	out, err := dst.NewObjectWriter(ctx, bucket, p.Key, uint64(*p.Size), headers, options)
	if err != nil {
		return objstore.CommonObjectInfo{}, err
	}
	// The adapter logs a failed cleanup with its upload ID. Keep the transfer error.
	defer func() { _ = out.Abort(ctx) }()

	if err := stream.writeTo(out); err != nil {
		return objstore.CommonObjectInfo{}, recordError(err)
	}
	if err := authorize(); err != nil {
		return objstore.CommonObjectInfo{}, err
	}

	return out.Commit(ctx)
}

func (p objectProperties) validateHeaders() error {
	headerSize := 0
	validHeader := func(name string, value *string) bool {
		if value == nil {
			return true
		}
		headerSize += len(name) + len(*value)
		return headerSize <= maxProperties && objectHeaderValue(*value)
	}
	if !validHeader("Content-Type", p.ContentType) ||
		!validHeader("Content-Encoding", p.ContentEncoding) ||
		!validHeader("Content-Disposition", p.ContentDisposition) ||
		!validHeader("Content-Language", p.ContentLanguage) ||
		!validHeader("Cache-Control", p.CacheControl) {
		return fmt.Errorf("%w: invalid or oversized content headers", dom.ErrInvalidArg)
	}

	metadataSize := 0
	for name, value := range p.Metadata {
		metadataSize += len(name) + len(value)
		if !metadataName.MatchString(name) || !objectHeaderValue(value) || metadataSize > maxProperties {
			return fmt.Errorf("%w: unsupported user metadata", dom.ErrInvalidArg)
		}
	}
	return nil
}

func objectHeaderValue(s string) bool {
	if strings.TrimSpace(s) != s || strings.Contains(s, "=?") {
		return false
	}
	for i := range len(s) {
		if s[i] < ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

// Backup and restore compare the original content and headers. Encryption
// changes the size and ETag even when the file has not changed.
func (c encryptedCopy) backupObject(ctx context.Context, src storedObject, dst objstore.Common,
	to File, mode entity.ReplicationMode, authorize func() error) error {
	supportsTags := false
	if features.Tagging(ctx) {
		var err error
		supportsTags, err = dst.SupportsObjectTags(ctx, to.Bucket, to.Name)
		if err != nil {
			return destinationError(err)
		}
	}

	if err := c.setBackupProperties(mode, src.info, supportsTags); err != nil {
		return err
	}

	current, err := dst.ObjectInfo(ctx, to.Bucket, to.Name)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to stat destination object: %w", err)
	}

	var same bool
	var currentTags map[string]string
	if current != nil {
		target := storedObject{
			client: dst,
			bucket: to.Bucket,
			info:   *current,
		}

		if mode == entity.ModeBackup {
			same, err = c.matchesBackup(ctx, src, target)
		} else {
			same, err = c.matchesRestore(ctx, target)
		}
		if err != nil {
			return encryptedObjectError(ctx, err)
		}
		if same && supportsTags {
			currentTags, err = target.tags(ctx)
			if err != nil {
				return destinationError(err)
			}
		}
	}

	if same {
		to.Version = current.VersionID
		if err := authorize(); err != nil {
			return err
		}
		if supportsTags && !maps.Equal(c.write.Tags, currentTags) {
			if err := dst.SetObjectTags(ctx, to.Bucket, to.Name, c.write.Tags, objstore.WithVersionID(to.Version)); err != nil {
				return fmt.Errorf("unable to update object tags: %w", destinationError(err))
			}
		}
	} else {
		c.write.BeforeRetry = authorize
		written, err := c.transfer(ctx, src, dst, to, authorize)
		if err != nil {
			return err
		}
		to.Version = written.VersionID
	}

	if c.write.ACL == nil {
		return nil
	}

	err = dst.SetObjectACL(ctx, to.Bucket, to.Name, *c.write.ACL, objstore.ObjectACLOptions{
		VersionID:       to.Version,
		PreserveGrants:  mode == entity.ModeRestore || features.PreserveACLGrants(ctx),
		KeepOwnerAccess: true,
		BeforeWrite:     authorize,
	})
	if err == nil {
		return nil
	}
	err = destinationError(err)
	if errors.Is(err, dom.ErrStorageUnavailable) || errors.Is(err, dom.ErrPolicy) {
		return fmt.Errorf("unable to apply object ACL: %w", err)
	}
	zerolog.Ctx(ctx).Warn().Err(err).Msg(aclMessage(ctx, "the storage rejected the object ACL", aclRejected))
	return nil
}

// Store tags in the record only when they cannot be kept on the backup
// object. A restore must be able to apply them to the destination.
func (c *encryptedCopy) setBackupProperties(mode entity.ReplicationMode,
	info objstore.CommonObjectInfo, supportsTags bool) error {
	if mode == entity.ModeBackup {
		c.backup = &backupProperties{
			ETag: strings.Trim(info.Etag, `"`),
			ACL:  c.write.ACL,
		}
		c.write.VersionID = realVersion(info.VersionID)
		if !supportsTags {
			c.backup.Tags = c.write.Tags
			c.write.Tags = nil
		}
		return nil
	}

	props := c.target.stream.properties
	c.write.KeepOwner = true
	c.write.VersionID = realVersion(props.VersionID)
	if len(c.write.Tags) != 0 && !supportsTags {
		return fmt.Errorf("%w: destination cannot restore object tags", dom.ErrNotImplemented)
	}
	return nil
}

func (c *encryptedCopy) matchesBackup(ctx context.Context, src, dst storedObject) (bool, error) {
	id := recordID{
		encryptedBucket: dst.bucket,
		storedKey:       dst.info.Key,
		names:           c.target.names,
	}
	existing, err := id.open(ctx, c.keys, dst.client, dst.info, nil)
	if err != nil {
		return false, fmt.Errorf("unable to check previous backup: %w", destinationError(err))
	}
	defer existing.Close()

	p := existing.stream.properties
	if existing.Name != src.info.Key || p.Backup == nil || (existing.names != nil) != (c.target.names != nil) {
		return false, fmt.Errorf("%w: destination is not a backup of this object", dom.ErrInvalidArg)
	}

	same, err := matchesPlaintext(ctx, existing, src, entity.ModeBackup)
	if err != nil || !same {
		return false, err
	}

	// A metadata-only event can replace the record of an object that was restored.
	c.mtime = p.LastModified
	if acl := c.backup.ACL; acl != nil {
		if p.Backup.ACL == nil {
			return false, nil
		}
		want := *p.Backup.ACL
		if !src.client.CanSetObjectOwner() {
			want = want.RestoredAs(acl.Owner)
		}
		if !want.Equal(*acl) {
			return false, nil
		}
		// Keep the original owner for mapping grants on the backup. The
		// restored object's owner may be a different storage account.
		c.write.ACL = p.Backup.ACL
		c.backup.ACL = p.Backup.ACL
	}
	if features.Tagging(ctx) && !maps.Equal(c.backup.Tags, p.Backup.Tags) {
		return false, nil
	}
	return true, nil
}

func (c *encryptedCopy) matchesRestore(ctx context.Context, dst storedObject) (bool, error) {
	same, err := matchesPlaintext(ctx, c.target, dst, entity.ModeRestore)
	if err != nil || !same {
		return false, err
	}

	// Updating grants cannot change the owner. Reusing the wrong owner
	// would save it in the next backup.
	want := c.write.ACL
	if want == nil || want.Owner == "" || !dst.client.CanSetObjectOwner() {
		return true, nil
	}
	current, err := dst.client.ObjectACL(ctx, dst.bucket, dst.info.Key, objstore.WithVersionID(dst.info.VersionID))
	if err != nil {
		return false, fmt.Errorf("unable to read destination ACL: %w", destinationError(err))
	}
	if current.Equal(*want) {
		c.write.ACL = nil
	}
	return current.Owner == want.Owner, nil
}

// Always authenticate a previous backup before replacing or reusing it.
// On restore a changed object can continue directly into the staged writer.
// If comparison consumes the stream, transfer reopens the pinned revision.
func matchesPlaintext(ctx context.Context, protected *ObjectTarget, plain storedObject, mode entity.ReplicationMode) (bool, error) {
	p := protected.stream.properties
	sameSize := uint64(*p.Size) == plain.info.Size
	if !sameSize && mode == entity.ModeRestore {
		return false, nil
	}

	// A different multipart layout produces a different ETag for identical data.
	compare := sameSize && (p.Backup.ETag == "" || p.Backup.ETag != strings.Trim(plain.info.Etag, `"`))
	digest := sha256.New()
	sink := io.Discard
	if compare {
		sink = digest
	}

	if err := protected.stream.writeTo(sink); err != nil {
		if mode == entity.ModeBackup {
			err = destinationError(err)
		}
		return false, recordError(err)
	}
	if err := protected.Close(); err != nil || !sameSize {
		return false, err
	}

	// Opening both responses at once can leave the second one idle for
	// the entire transfer of a large object.
	input, err := plain.client.GetObject(ctx, plain.bucket, plain.info.Key, objstore.WithRevision(plain.info))
	if err != nil {
		if mode == entity.ModeRestore {
			err = destinationError(err)
		}
		return false, err
	}

	same := p.sameHeaders(input.Headers())
	if same && compare {
		body := sha256.New()
		if err := copyRecordBody(body, input, *p.Size); err != nil {
			_ = input.Close()
			if mode == entity.ModeRestore {
				err = destinationError(err)
			}
			return false, err
		}
		same = bytes.Equal(digest.Sum(nil), body.Sum(nil))
	}
	return same, input.Close()
}

func (p objectProperties) sameHeaders(h objstore.ObjectHeaders) bool {
	equal := func(a, b *string) bool {
		return a == b || a != nil && b != nil && *a == *b
	}
	return equal(p.ContentType, h.ContentType) &&
		equal(p.ContentDisposition, h.ContentDisposition) &&
		equal(p.ContentEncoding, h.ContentEncoding) &&
		equal(p.ContentLanguage, h.ContentLanguage) &&
		equal(p.CacheControl, h.CacheControl) &&
		maps.Equal(p.Metadata, h.Metadata) &&
		(p.Expires == h.Expires || p.Expires != nil && h.Expires != nil && p.Expires.Equal(*h.Expires))
}

func encryptedObjectError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, dom.ErrInvalidArg) {
		return invalidObjectError{err}
	}
	return err
}

// Only a missing source allows the task to finish without a copy.
func destinationError(err error) error {
	if errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("%w: destination object changed during the copy", dom.ErrStorageUnavailable)
	}
	return err
}

// Keep Chorus diagnostics, including unsupported versions, but never
// expose the underlying library's authentication or parsing errors.
func recordError(err error) error {
	if errors.Is(err, dom.ErrInvalidArg) || errors.Is(err, dom.ErrStorageUnavailable) ||
		errors.Is(err, dom.ErrNotFound) || errors.Is(err, dom.ErrCredentialsUnavailable) {
		return err
	}
	return fmt.Errorf("%w: invalid encrypted object or key", dom.ErrInvalidArg)
}
