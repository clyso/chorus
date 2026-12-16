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

package credentials

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"time"

	"golang.org/x/sync/errgroup"
)

// Limit cold scans so a storage with many referenced access IDs cannot
// open a connection per configured user at once.
const parallelDocumentReads = 8

// A provider reads one document. Selection happens afterwards so different
// fields from the same document can be resolved from one consistent read.
type reader interface {
	read(ctx context.Context, key string) (document, error)
}

type document interface {
	value(fields []string) (string, error)
	// A zero time means that the provider specified no expiry.
	validUntil() time.Time
}

// Resolver is shared by all credential consumers in one service.
type Resolver struct {
	lifetime context.Context
	profiles Providers
	caches   map[string]*documentCache
}

func NewResolver(lifetime context.Context, profiles Providers) (*Resolver, error) {
	if err := profiles.Validate(); err != nil {
		return nil, err
	}

	resolver := &Resolver{
		lifetime: lifetime,
		profiles: maps.Clone(profiles),
		caches:   make(map[string]*documentCache, len(profiles)),
	}
	for name, profile := range profiles {
		var source reader
		switch profile.Type {
		case Filesystem:
			source = fileReader{directory: profile.Directory}
		case Vault:
			client, err := newVaultReader(profile)
			if err != nil {
				return nil, fmt.Errorf("unable to configure credential provider %q: %w", name, err)
			}
			source = client
		}

		cache, err := newDocumentCache(lifetime, source, profile)
		if err != nil {
			return nil, err
		}
		resolver.caches[name] = cache
	}
	return resolver, nil
}

type documentKey struct {
	provider string
	key      string
}

type documentRead struct {
	doc        cachedDocument
	err        error
	finishedAt time.Time
}

func (d *documentRead) load(ctx context.Context, cache *documentCache, key string) {
	d.doc, d.err = cache.read(ctx, key)
	d.finishedAt = time.Now()
}

// Lookup pins each document for the duration of one credential lookup.
// Callers should start a new lookup for each request or task.
type Lookup struct {
	resolver  *Resolver
	documents map[documentKey]*documentRead
	shared    map[documentKey]*documentRead
}

func (r *Resolver) Lookup() *Lookup {
	return &Lookup{resolver: r}
}

// LookupMany reads distinct documents concurrently for a cold access ID
// scan. Parse and read failures belong to the individual fields, so Resolve
// can still return a healthy account when another is unavailable.
func (r *Resolver) LookupMany(ctx context.Context, values iter.Seq[string]) (*Lookup, error) {
	lookup := r.Lookup()
	lookup.documents = make(map[documentKey]*documentRead)

	var reads errgroup.Group
	reads.SetLimit(parallelDocumentReads)
	for value := range values {
		if ctx.Err() != nil {
			break
		}
		if _, literal := Literal(value); literal {
			continue
		}
		ref, err := r.profiles.parse(value)
		if err != nil {
			continue
		}

		key := ref.document()
		if _, exists := lookup.documents[key]; exists {
			continue
		}
		result := new(documentRead)
		lookup.documents[key] = result
		reads.Go(func() error {
			result.load(ctx, r.caches[key.provider], key.key)
			return ctx.Err()
		})
	}

	if err := reads.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return lookup, nil
}

// Fork lets each waiter resolve its signing key independently. The caller
// must finish populating the original lookup before sharing it.
func (l *Lookup) Fork() *Lookup {
	return &Lookup{
		resolver: l.resolver,
		shared:   l.documents,
	}
}

// CacheDeadline returns when a new caller must start another lookup and
// whether the result can be cached. Only callers already waiting when a
// read finishes can share a failure or a document with zero TTL.
func (l *Lookup) CacheDeadline() (time.Time, bool) {
	var deadline time.Time
	reusable := true
	for key, read := range l.documents {
		expiry := read.doc.expiresAt
		if read.err != nil || l.resolver.caches[key.provider].ttl == 0 {
			expiry = read.finishedAt
			reusable = false
		}

		if deadline.IsZero() || expiry.Before(deadline) {
			deadline = expiry
		}
	}

	return deadline, reusable && !deadline.IsZero()
}

func (l *Lookup) Resolve(ctx context.Context, value string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := l.resolver.lifetime.Err(); err != nil {
		return "", err
	}
	if literal, ok := Literal(value); ok {
		return literal, nil
	}

	ref, err := l.resolver.profiles.parse(value)
	if err != nil {
		return "", err
	}
	result := l.read(ctx, ref.document())
	if result.err != nil {
		return "", fmt.Errorf("unable to read credential provider %q: %w", ref.provider, result.err)
	}
	return result.doc.data.value(ref.fields)
}

func (l *Lookup) read(ctx context.Context, key documentKey) *documentRead {
	if result := l.documents[key]; result != nil {
		return result
	}

	cache := l.resolver.caches[key.provider]
	result := l.shared[key]
	// A cached version can expire while the other documents are loading.
	// An uncached read stays pinned for the callers admitted to this scan.
	if result == nil || result.doc.expired() {
		result = new(documentRead)
		result.load(ctx, cache, key.key)
	}

	if l.documents == nil {
		l.documents = make(map[documentKey]*documentRead)
	}
	l.documents[key] = result
	return result
}
