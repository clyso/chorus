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
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/singleflight"

	"github.com/clyso/chorus/pkg/dom"
)

// Each configured provider owns a separate budget. Reads never move the deadline.
const maxCachedDocuments = 256

type cachedDocument struct {
	data      document
	expiresAt time.Time
}

// A zero deadline belongs to an uncached read shared only by its callers.
func (d cachedDocument) expired() bool {
	return !d.expiresAt.IsZero() && !time.Now().Before(d.expiresAt)
}

type documentCache struct {
	lifetime context.Context
	reader   reader
	requests singleflight.Group

	entries *lru.Cache[string, cachedDocument]
	ttl     time.Duration
	timeout time.Duration
}

func newDocumentCache(lifetime context.Context, source reader, config Config) (*documentCache, error) {
	cache := &documentCache{
		lifetime: lifetime,
		reader:   source,
		ttl:      config.cacheTTL(),
		timeout:  config.requestTimeout(),
	}
	if cache.ttl > 0 {
		entries, err := lru.New[string, cachedDocument](maxCachedDocuments)
		if err != nil {
			return nil, fmt.Errorf("unable to create the credential document cache: %w", err)
		}
		cache.entries = entries
	}
	return cache, nil
}

func (c *documentCache) current(key string) (cachedDocument, bool) {
	if c.entries == nil {
		return cachedDocument{}, false
	}
	doc, ok := c.entries.Get(key)
	return doc, ok && !doc.expired()
}

func (c *documentCache) read(ctx context.Context, key string) (cachedDocument, error) {
	if err := ctx.Err(); err != nil {
		return cachedDocument{}, err
	}
	if err := c.lifetime.Err(); err != nil {
		return cachedDocument{}, err
	}
	if doc, ok := c.current(key); ok {
		return doc, nil
	}

	// A task can leave independently. The provider deadline and service
	// lifetime bound the shared read even if the first task goes away.
	pending := c.requests.DoChan(key, func() (any, error) {
		return c.load(key)
	})
	select {
	case <-ctx.Done():
		return cachedDocument{}, ctx.Err()
	case <-c.lifetime.Done():
		return cachedDocument{}, c.lifetime.Err()
	case result := <-pending:
		if err := ctx.Err(); err != nil {
			return cachedDocument{}, err
		}
		if err := c.lifetime.Err(); err != nil {
			return cachedDocument{}, err
		}
		if result.Err != nil {
			return cachedDocument{}, result.Err
		}
		return result.Val.(cachedDocument), nil
	}
}

func (c *documentCache) load(key string) (cachedDocument, error) {
	// Another call can finish between the first cache check and joining the flight.
	if doc, ok := c.current(key); ok {
		return doc, nil
	}

	ctx, cancel := context.WithTimeout(c.lifetime, c.timeout)
	defer cancel()

	data, err := c.reader.read(ctx, key)
	if ctx.Err() != nil {
		return cachedDocument{}, fmt.Errorf("%w: provider read interrupted: %w", dom.ErrCredentialsUnavailable, ctx.Err())
	}
	if err != nil {
		return cachedDocument{}, err
	}

	doc := cachedDocument{
		data:      data,
		expiresAt: data.validUntil(),
	}
	if doc.expired() {
		return cachedDocument{}, fmt.Errorf("%w: the credential document expired during the read", dom.ErrCredentialsUnavailable)
	}

	// A KV version can already have a scheduled deletion when published.
	// Neither the document nor a derived access ID should outlive it.
	if c.entries != nil {
		deadline := time.Now().Add(c.ttl)
		if doc.expiresAt.IsZero() || deadline.Before(doc.expiresAt) {
			doc.expiresAt = deadline
		}
		c.entries.Add(key, doc)
	}
	return doc, nil
}
