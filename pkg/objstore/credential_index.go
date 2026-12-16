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
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
)

// S3CredentialIndex belongs to one storage or to the Proxy's custom users.
// Its size depends only on configured aliases, never on submitted access IDs.
type S3CredentialIndex struct {
	lifetime   context.Context
	resolver   *credentials.Resolver
	pairs      map[string]s3.CredentialsV4
	literals   map[string]accessMatch
	referenced map[string]string

	cached  atomic.Pointer[referencedIDs]
	refresh singleflight.Group
}

type accessMatch struct {
	alias     string
	ambiguous bool
}

type referencedIDs struct {
	matches    map[string]accessMatch
	expiresAt  time.Time
	incomplete bool
}

// Only the callers sharing the cold read need the original documents.
// The longer-lived index holds ID mappings and their actual expiry alone.
type indexRead struct {
	ids    *referencedIDs
	lookup *credentials.Lookup
}

func (s *credsSvc) IndexS3Credentials(pairs map[string]s3.CredentialsV4) *S3CredentialIndex {
	idx := &S3CredentialIndex{
		lifetime:   s.lifetime,
		resolver:   s.resolver,
		pairs:      pairs,
		literals:   make(map[string]accessMatch),
		referenced: make(map[string]string),
	}
	for alias, pair := range pairs {
		id, literal := credentials.Literal(pair.AccessKeyID)
		if !literal {
			idx.referenced[alias] = pair.AccessKeyID
			continue
		}
		addAccessID(idx.literals, id, alias)
	}
	return idx
}

func addAccessID(ids map[string]accessMatch, id, alias string) {
	_, duplicate := ids[id]
	ids[id] = accessMatch{
		alias:     alias,
		ambiguous: duplicate,
	}
}

// Find prefers literal IDs. Only a literal miss can require provider reads
// to identify a user. An unavailable matching secret must not authorize a
// fallback to another set of credentials.
func (idx *S3CredentialIndex) Find(ctx context.Context, accessKey string) (string, s3.CredentialsV4, error) {
	if err := ctx.Err(); err != nil {
		return "", s3.CredentialsV4{}, err
	}
	if err := idx.lifetime.Err(); err != nil {
		return "", s3.CredentialsV4{}, err
	}

	match, ok := idx.literals[accessKey]
	lookup := idx.resolver.Lookup()
	if !ok {
		if len(idx.referenced) == 0 {
			return "", s3.CredentialsV4{}, dom.ErrNotFound
		}

		result, err := idx.resolveIDs(ctx)
		if err != nil {
			return "", s3.CredentialsV4{}, err
		}

		match, ok = result.ids.matches[accessKey]
		if !ok {
			if result.ids.incomplete {
				return "", s3.CredentialsV4{}, dom.ErrCredentialsUnavailable
			}
			return "", s3.CredentialsV4{}, dom.ErrNotFound
		}

		if result.lookup != nil {
			lookup = result.lookup.Fork()
		}
	}

	if match.ambiguous {
		return "", s3.CredentialsV4{}, fmt.Errorf("%w: multiple users have the same access key ID", dom.ErrAuth)
	}

	pair, err := resolveS3(ctx, lookup, idx.pairs[match.alias])
	if err != nil {
		return "", s3.CredentialsV4{}, err
	}
	if pair.AccessKeyID != accessKey {
		// Eviction can force an earlier read of a rotated ID document.
		idx.cached.Store(nil)
		return "", s3.CredentialsV4{}, dom.ErrCredentialsUnavailable
	}

	return match.alias, pair, nil
}

func (idx *S3CredentialIndex) currentIDs() *referencedIDs {
	current := idx.cached.Load()
	if current == nil || !time.Now().Before(current.expiresAt) {
		return nil
	}
	return current
}

func (idx *S3CredentialIndex) resolveIDs(ctx context.Context) (indexRead, error) {
	if current := idx.currentIDs(); current != nil {
		return indexRead{ids: current}, nil
	}

	requested := time.Now()
	result, err := idx.scanIDs(ctx)
	if err != nil {
		return indexRead{}, err
	}

	// A scan may still be running after a document expired or a failed
	// read finished. Retry once for a later caller so a stale miss cannot
	// fall through to a custom user instead of the storage account.
	deadline := result.ids.expiresAt
	if !deadline.IsZero() && !requested.Before(deadline) {
		return idx.scanIDs(ctx)
	}
	return result, nil
}

func (idx *S3CredentialIndex) scanIDs(ctx context.Context) (indexRead, error) {
	if err := ctx.Err(); err != nil {
		return indexRead{}, err
	}

	// Every access ID miss needs the same set of candidates. A single flight
	// per storage keeps concurrent requests from scanning it repeatedly.
	pending := idx.refresh.DoChan("ids", func() (any, error) {
		return idx.loadIDs()
	})
	select {
	case <-ctx.Done():
		return indexRead{}, ctx.Err()
	case <-idx.lifetime.Done():
		return indexRead{}, idx.lifetime.Err()
	case result := <-pending:
		if result.Err != nil {
			return indexRead{}, result.Err
		}
		return result.Val.(indexRead), nil
	}
}

func (idx *S3CredentialIndex) loadIDs() (indexRead, error) {
	if current := idx.currentIDs(); current != nil {
		return indexRead{ids: current}, nil
	}

	lookup, err := idx.resolver.LookupMany(idx.lifetime, maps.Values(idx.referenced))
	if err != nil {
		return indexRead{}, err
	}

	ids := &referencedIDs{matches: make(map[string]accessMatch, len(idx.referenced))}
	for alias, reference := range idx.referenced {
		if err := idx.lifetime.Err(); err != nil {
			return indexRead{}, err
		}
		id, err := lookup.Resolve(idx.lifetime, reference)
		if err != nil {
			ids.incomplete = true
			continue
		}
		addAccessID(ids.matches, id, alias)
	}

	deadline, reusable := lookup.CacheDeadline()
	ids.expiresAt = deadline
	if !ids.incomplete && reusable && time.Now().Before(deadline) {
		idx.cached.Store(ids)
	}
	return indexRead{
		ids:    ids,
		lookup: lookup,
	}, nil
}
