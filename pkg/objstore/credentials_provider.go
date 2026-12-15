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

package objstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/rs/zerolog"
	"golang.org/x/sync/semaphore"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/swift"
)

var (
	errCredentialTransactionDenied = fmt.Errorf("unable to confirm the Redis transaction: %w", dom.ErrCredentialsWriteDenied)
	errCredentialTemporary         = errors.New("temporary credential provider failure")
	errCredentialPartial           = errors.New("credential provider view is incomplete")
)

type credentialPair struct {
	s3    s3.CredentialsV4
	swift swift.Credentials
}

func (p credentialPair) accessKey(kind dom.StorageType) string {
	if kind == dom.Swift {
		return p.swift.Username
	}
	return p.s3.AccessKeyID
}

type credentialRevision struct {
	version int64
	digest  [sha256.Size]byte
	revoked bool
}

type credentialRecord struct {
	pair     credentialPair
	revision credentialRevision
}

// Redis can load its hash once for all storages. A Vault prefix or filesystem
// directory is loaded independently so a failure stays local to one storage.
type credentialReader interface {
	readPair(ctx context.Context, storage, alias string) (credentialRecord, error)
	load(ctx context.Context) (map[string]*credentialLoad, error)
}

type credentialWriter interface {
	writePair(ctx context.Context, storage, alias string, pair credentialPair, expectedVersion int64) (credentialRevision, error)
}

// Backends without their own transactional write can hold a lock across
// the ownership check, replacement and confirming read.
type credentialWriteLocker interface {
	lockWrite(alias string) (io.Closer, error)
}

type credentialLoad struct {
	records    map[string]credentialRecord
	unreadable map[string]struct{}
	err        error
}

type configCredentialProvider map[string]*credentialLoad

func (c configCredentialProvider) readPair(_ context.Context, storage, alias string) (credentialRecord, error) {
	load := c[storage]
	if load == nil {
		return credentialRecord{}, dom.ErrNotFound
	}

	record, ok := load.records[alias]
	if !ok {
		return credentialRecord{}, dom.ErrNotFound
	}
	return record, nil
}

func (c configCredentialProvider) load(_ context.Context) (map[string]*credentialLoad, error) {
	return c, nil
}

// Serialize refreshes with writes so an earlier load cannot overwrite a newer pair.
// Separate view locks let callers use verified pairs during backend I/O.
type credentialSource struct {
	reader credentialReader
	writer credentialWriter
	views  map[string]*credentialView
	lock   *semaphore.Weighted
}

func newCredentialSource(reader credentialReader, writer credentialWriter) *credentialSource {
	return &credentialSource{
		reader: reader,
		writer: writer,
		views:  make(map[string]*credentialView),
		lock:   semaphore.NewWeighted(1),
	}
}

func (s *credentialSource) poll(ctx context.Context, interval time.Duration, immediate bool) {
	if immediate {
		s.refreshAndLog(ctx)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshAndLog(ctx)
		}
	}
}

func (s *credentialSource) refreshAndLog(ctx context.Context) {
	if err := s.refresh(ctx); err != nil && ctx.Err() == nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("credential provider refresh failed")
	}
}

func (s *credentialSource) refresh(ctx context.Context) error {
	return s.refreshViews(ctx, nil)
}

func (s *credentialSource) refreshViews(ctx context.Context, report func(string, *credentialView) bool) error {
	if err := s.lock.Acquire(ctx, 1); err != nil {
		return err
	}
	defer s.lock.Release(1)

	return s.refreshLocked(ctx, report)
}

func (s *credentialSource) refreshLocked(ctx context.Context, report func(string, *credentialView) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// Time spent reading the backend counts toward each storage's stale limit.
	readStarted := make(map[string]time.Time, len(s.views))
	for storage, view := range s.views {
		readStarted[storage] = view.now()
	}

	loads, loadErr := s.reader.load(ctx)
	if err := ctx.Err(); err != nil {
		// A caller that abandoned its scan must not replace the shared view.
		return err
	}

	// Refresh every binding even when the caller only needs errors from one storage.
	var refreshErr error
	for storage, view := range s.views {
		viewErr := loadErr
		if loadErr != nil {
			view.loadFailed(loadErr)
		} else {
			load := loads[storage]
			if load == nil {
				load = &credentialLoad{}
			}
			viewErr = view.publish(load, readStarted[storage])
		}

		if viewErr != nil && (report == nil || report(storage, view)) {
			refreshErr = errors.Join(refreshErr, fmt.Errorf("unable to refresh credentials for storage %q: %w", storage, viewErr))
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	return refreshErr
}

func (s *credentialSource) store(ctx context.Context, storage, alias string, pair credentialPair) (err error) {
	if err := s.lock.Acquire(ctx, 1); err != nil {
		return err
	}
	defer s.lock.Release(1)

	if locker, ok := s.writer.(credentialWriteLocker); ok {
		lock, lockErr := locker.lockWrite(alias)
		if lockErr != nil {
			return lockErr
		}
		defer func() {
			if closeErr := lock.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("unable to release the credential write lock: %w", dom.ErrCredentialsUnavailable))
			}
		}()
	}

	return s.storeLocked(ctx, storage, alias, pair)
}

func (s *credentialSource) storeLocked(ctx context.Context, storage, alias string, pair credentialPair) error {
	view := s.views[storage]
	reportTarget := func(name string, _ *credentialView) bool {
		return name == storage
	}

	var expectedVersion int64
	if view.managed {
		refreshErr := s.refreshLocked(ctx, reportTarget)
		version, err := view.prepareWrite(ctx, storage, alias, pair, refreshErr)
		if err != nil {
			return fmt.Errorf("unable to check the current credential: %w", err)
		}
		expectedVersion = version
	}

	// Until dispatch, cancellation can leave the verified view in place.
	if err := ctx.Err(); err != nil {
		return err
	}

	revision, err := s.writer.writePair(ctx, storage, alias, pair, expectedVersion)
	if err != nil {
		if errors.Is(err, dom.ErrCredentialsConflict) && expectedVersion > 0 {
			view.noteRevision(alias, credentialRevision{
				version: expectedVersion,
				revoked: true,
			})
		}

		// A conflict, rejected transaction or lost reply can leave the backend changed.
		uncertain := errors.Is(err, dom.ErrCredentialsConflict) ||
			errors.Is(err, dom.ErrCredentialsUnavailable) ||
			errors.Is(err, errCredentialTransactionDenied)
		if view.managed && uncertain {
			view.loadFailed(dom.ErrCredentialsUnavailable)
		}
		return fmt.Errorf("unable to write the credential pair: %w", err)
	}

	// Remember the accepted revision even if the caller cancels during readback.
	if revision.version > 0 {
		view.noteRevision(alias, revision)
	}

	err = s.refreshLocked(ctx, reportTarget)
	if err != nil && (!view.managed || !errors.Is(err, errCredentialPartial)) {
		view.loadFailed(dom.ErrCredentialsUnavailable)
		return fmt.Errorf("unable to refresh credentials after the write: %w", dom.ErrCredentialsUnavailable)
	}

	if !view.managed {
		return nil
	}

	// A partial refresh can still verify the alias that was just written.
	stored, err := view.recordForWrite(alias, pair.accessKey(view.kind))
	if errors.Is(err, dom.ErrCredentialsUnavailable) || (err == nil && stored.revision.version < revision.version) {
		return fmt.Errorf("unable to verify the stored credential revision: %w", dom.ErrCredentialsUnavailable)
	}

	if err != nil || stored.pair != pair {
		return fmt.Errorf("unable to verify the stored credential pair: %w", dom.ErrCredentialsConflict)
	}
	return nil
}

func (v *credentialView) prepareWrite(
	ctx context.Context, storage, alias string, pair credentialPair, refreshErr error,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	partial := errors.Is(refreshErr, errCredentialPartial)
	if refreshErr != nil && !partial {
		return 0, dom.ErrCredentialsUnavailable
	}

	key := pair.accessKey(v.kind)
	current, err := v.recordForWrite(alias, key)
	if errors.Is(err, dom.ErrCredentialsConflict) {
		return 0, fmt.Errorf("%w: access key is already assigned to another alias", dom.ErrInvalidArg)
	}
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return 0, err
	}

	if !partial {
		// A soft-deleted alias still has a revision for compare-and-set.
		return current.revision.version, nil
	}

	// With an incomplete index, only a verified rotation of the same key is safe.
	if err != nil || current.pair.accessKey(v.kind) != key {
		return 0, dom.ErrCredentialsUnavailable
	}

	observed, err := v.source.reader.readPair(ctx, storage, alias)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, ctxErr
	}
	if err == nil && observed == current {
		return current.revision.version, nil
	}

	v.retireAfterRead(alias, current.revision, observed.revision, err)
	if err != nil {
		return 0, dom.ErrCredentialsUnavailable
	}
	return 0, dom.ErrCredentialsConflict
}

type credentialView struct {
	source     *credentialSource
	configured map[string]*credentialAlias // Inline Redis overlay or aliases from an external CredsService
	now        func() time.Time
	snapshot   *credentialSnapshot
	previous   map[string]credentialRevision
	kind       dom.StorageType
	mode       CredentialProviderMode
	maxStale   time.Duration

	lock            sync.Mutex
	managed         bool // A named provider controls the entire credential set.
	discoverRecords bool
}

type credentialSnapshot struct {
	readAt      time.Time
	load        *credentialLoad
	users       map[string]*credentialAlias
	keys        map[string]string
	ambiguous   map[string]struct{}
	unavailable map[string]struct{}
	err         error
}

type credentialAlias struct {
	client credentialClient
	build  *credentialClientBuild
	pair   credentialPair
}

type credentialClient struct {
	s3    s3client.Client
	swift *gophercloud.ServiceClient
}

type credentialClientBuild struct {
	done     chan struct{}
	cancel   context.CancelFunc
	err      error
	canceled bool
}

func (a *credentialAlias) cancelProbe() {
	if a.build != nil {
		a.build.cancel()
	}
}

func (v *credentialView) loadFailed(err error) {
	v.lock.Lock()
	defer v.lock.Unlock()

	if !v.managed || errors.Is(err, errCredentialTemporary) {
		// Expire stale pairs even if the provider is temporarily unreachable.
		v.liveLocked()
		return
	}
	v.invalidateLocked()
}

func (v *credentialView) publish(load *credentialLoad, observed time.Time) error {
	v.lock.Lock()
	defer v.lock.Unlock()

	if load.err != nil && !v.managed {
		return load.err
	}

	// Redis returns the same load when the hash version has not changed.
	prior := v.liveLocked()
	if prior != nil && prior.err == nil && prior.load == load {
		prior.readAt = observed
		return prior.err
	}

	next := &credentialSnapshot{
		readAt:      observed,
		load:        load,
		users:       make(map[string]*credentialAlias, len(load.records)+len(v.configured)),
		keys:        make(map[string]string, len(load.records)+len(v.configured)),
		unavailable: maps.Clone(load.unreadable),
		err:         load.err,
	}

	for alias, entry := range v.configured {
		next.users[alias] = entry
		next.keys[entry.pair.accessKey(v.kind)] = alias
	}

	requireUniqueKey := v.managed && v.kind == dom.S3
	for alias, record := range load.records {
		if !v.observeRevisionLocked(alias, record.revision) {
			next.markUnavailable(alias)
			next.err = errors.Join(next.err, fmt.Errorf("%w: inconsistent credential revision", dom.ErrCredentialsUnavailable))
			continue
		}
		if record.revision.revoked {
			continue
		}

		// A legacy Redis key can authenticate requests even when YAML owns the alias.
		if v.discoverRecords {
			next.indexAccessKey(record.pair.accessKey(v.kind), alias, requireUniqueKey)
		}
		if _, configured := v.configured[alias]; configured {
			continue
		}

		// Keeping the alias object also preserves any client or probe in progress.
		if prior != nil {
			if active := prior.users[alias]; active != nil && active.pair == record.pair {
				next.users[alias] = active
				continue
			}
		}
		next.users[alias] = &credentialAlias{pair: record.pair}
	}

	// Remember deleted aliases so a stale read at the same revision cannot restore access.
	for alias, revision := range v.previous {
		_, unreadable := load.unreadable[alias]
		_, present := load.records[alias]
		if present || unreadable || revision.revoked {
			continue
		}

		v.previous[alias] = credentialRevision{
			version: revision.version,
			revoked: true,
		}
	}

	if prior != nil {
		for alias, entry := range prior.users {
			if next.users[alias] != entry {
				entry.cancelProbe()
			}
		}
	}

	if next.err != nil {
		next.err = errors.Join(errCredentialPartial, next.err)
	}

	v.snapshot = next
	return next.err
}

func (v *credentialView) observeRevisionLocked(alias string, incoming credentialRevision) bool {
	if incoming.version == 0 {
		return true
	}

	previous := v.previous[alias]
	if incoming.version < previous.version {
		return false
	}

	// An existing version can be revoked, but cannot acquire a different pair.
	if incoming.version == previous.version && !incoming.revoked {
		if previous.revoked || incoming.digest != previous.digest {
			return false
		}
	}

	if v.previous == nil {
		v.previous = make(map[string]credentialRevision)
	}
	v.previous[alias] = incoming
	return true
}

func (s *credentialSnapshot) markUnavailable(alias string) {
	if entry := s.users[alias]; entry != nil {
		entry.cancelProbe()
		delete(s.users, alias)
	}

	if s.unavailable == nil {
		s.unavailable = make(map[string]struct{})
	}
	s.unavailable[alias] = struct{}{}
}

func (s *credentialSnapshot) indexAccessKey(key, alias string, unique bool) {
	if unique {
		if _, ambiguous := s.ambiguous[key]; ambiguous {
			return
		}

		// A shared key cannot identify which alias signed an incoming request.
		if _, duplicate := s.keys[key]; duplicate {
			if s.ambiguous == nil {
				s.ambiguous = make(map[string]struct{})
			}
			s.ambiguous[key] = struct{}{}
			delete(s.keys, key)
			return
		}
	}
	s.keys[key] = alias
}

func (v *credentialView) noteRevision(alias string, revision credentialRevision) {
	v.lock.Lock()
	defer v.lock.Unlock()

	v.observeRevisionLocked(alias, revision)
}

func (v *credentialView) retireAfterRead(alias string, prior, observed credentialRevision, err error) {
	v.lock.Lock()
	defer v.lock.Unlock()

	if errors.Is(err, dom.ErrNotFound) && observed.version == 0 && prior.version > 0 {
		observed = credentialRevision{
			version: prior.version,
			revoked: true,
		}
	}

	if observed.version > 0 {
		v.observeRevisionLocked(alias, observed)
	}

	// Discovery already rejects the incomplete scan. Only the rechecked
	// alias lost its verification, so peers can still be read by name.
	if snapshot := v.liveLocked(); snapshot != nil {
		snapshot.markUnavailable(alias)
	}
}

// Check key ownership and the alias against the same snapshot both before
// dispatch and on readback. A concurrent writer may claim the key in between.
func (v *credentialView) recordForWrite(alias, key string) (credentialRecord, error) {
	v.lock.Lock()
	defer v.lock.Unlock()

	snapshot := v.liveLocked()
	if snapshot == nil {
		return credentialRecord{}, dom.ErrCredentialsUnavailable
	}
	if v.kind == dom.S3 && snapshot.accessKeyInUse(key, alias) {
		return credentialRecord{}, dom.ErrCredentialsConflict
	}
	if _, unavailable := snapshot.unavailable[alias]; unavailable {
		return credentialRecord{}, dom.ErrCredentialsUnavailable
	}

	if record, ok := snapshot.load.records[alias]; ok {
		if record.revision.revoked {
			return record, dom.ErrNotFound
		}
		return record, nil
	}

	if v.previous[alias].version > 0 {
		// A CAS 0 write would restart a history that replicas can still remember.
		return credentialRecord{}, dom.ErrCredentialsUnavailable
	}
	return credentialRecord{}, dom.ErrNotFound
}

func (v *credentialView) invalidateLocked() {
	if v.snapshot != nil {
		for alias, entry := range v.snapshot.users {
			if v.configured[alias] != entry {
				entry.cancelProbe()
			}
		}
	}
	v.snapshot = nil
}

func (v *credentialView) liveLocked() *credentialSnapshot {
	if v.snapshot != nil && v.maxStale > 0 && v.now().Sub(v.snapshot.readAt) >= v.maxStale {
		v.invalidateLocked()
	}
	return v.snapshot
}

func (v *credentialView) activeAliasLocked(alias string) *credentialAlias {
	if snapshot := v.liveLocked(); snapshot != nil {
		return snapshot.users[alias]
	}
	return v.configured[alias]
}

func (v *credentialView) get(alias string) (credentialPair, error) {
	v.lock.Lock()
	defer v.lock.Unlock()

	if entry := v.activeAliasLocked(alias); entry != nil {
		return entry.pair, nil
	}

	if v.snapshot == nil && v.managed {
		return credentialPair{}, dom.ErrCredentialsUnavailable
	}
	if v.snapshot != nil {
		if _, unavailable := v.snapshot.unavailable[alias]; unavailable {
			return credentialPair{}, dom.ErrCredentialsUnavailable
		}
	}
	return credentialPair{}, dom.ErrNotFound
}

func (v *credentialView) find(key string) (string, s3.CredentialsV4, error) {
	v.lock.Lock()
	defer v.lock.Unlock()

	snapshot := v.liveLocked()
	if snapshot == nil && !v.managed {
		return "", s3.CredentialsV4{}, dom.ErrNotFound
	}
	if snapshot == nil || snapshot.err != nil {
		return "", s3.CredentialsV4{}, dom.ErrCredentialsUnavailable
	}

	alias, ok := snapshot.keys[key]
	if !ok {
		return "", s3.CredentialsV4{}, dom.ErrNotFound
	}

	// Only Redis rows included in legacy discovery can override an inline key.
	if !v.managed && v.discoverRecords {
		if record, ok := snapshot.load.records[alias]; ok && record.pair.s3.AccessKeyID == key {
			return alias, record.pair.s3, nil
		}
	}
	return alias, snapshot.users[alias].pair.s3, nil
}

func (v *credentialView) identities() ([]UserIdentity, error) {
	v.lock.Lock()
	defer v.lock.Unlock()

	snapshot := v.liveLocked()
	if v.managed && (snapshot == nil || snapshot.err != nil) {
		return nil, dom.ErrCredentialsUnavailable
	}

	// Preserve the legacy order. Configured users precede the Redis aliases.
	var users []UserIdentity
	for _, alias := range slices.Sorted(maps.Keys(v.configured)) {
		entry := v.configured[alias]
		users = append(users, UserIdentity{
			Alias:     alias,
			AccessKey: entry.pair.accessKey(v.kind),
		})
	}

	if snapshot == nil || !v.discoverRecords {
		return users, nil
	}

	for _, alias := range slices.Sorted(maps.Keys(snapshot.load.records)) {
		entry := snapshot.users[alias]
		if entry == nil {
			continue
		}
		users = append(users, UserIdentity{
			Alias:     alias,
			AccessKey: entry.pair.accessKey(v.kind),
		})
	}
	return users, nil
}

func (s *credentialSnapshot) accessKeyInUse(key, alias string) bool {
	if _, ambiguous := s.ambiguous[key]; ambiguous {
		return true
	}

	owner, exists := s.keys[key]
	return exists && owner != alias
}
