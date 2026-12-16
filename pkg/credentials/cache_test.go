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
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	concurrentJobs  = 50
	slowDocumentKey = "blocked"
	firstDocument   = "first"
	secondDocument  = "second"
)

type countedReader struct {
	calls   atomic.Int64
	release chan struct{}
	fail    atomic.Bool
	holdAll bool
}

func (r *countedReader) read(ctx context.Context, key string) (document, error) {
	r.calls.Add(1)
	if r.holdAll || key == slowDocumentKey {
		select {
		case <-r.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if r.fail.Load() {
		return nil, dom.ErrCredentialsUnavailable
	}
	return fileContents(key), nil
}

type readOutcome struct {
	value string
	err   error
}

func startRead(ctx context.Context, cache *documentCache, key string, results chan<- readOutcome) {
	go func() {
		result, err := cache.read(ctx, key)
		if err != nil {
			results <- readOutcome{err: err}
			return
		}
		text, err := result.data.value(nil)
		results <- readOutcome{
			value: text,
			err:   err,
		}
	}()
}

func TestSharedProviderReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		reader := &countedReader{release: make(chan struct{})}
		cache, err := newDocumentCache(ctx, reader, Config{})
		r.NoError(err)

		t.Log("Holding the first read open until fifty tasks are waiting on the same document")
		requests := make(chan readOutcome, concurrentJobs)
		first, cancel := context.WithCancel(ctx)
		defer cancel()
		startRead(first, cache, slowDocumentKey, requests)
		synctest.Wait()
		for i := 1; i < concurrentJobs; i++ {
			startRead(ctx, cache, slowDocumentKey, requests)
		}
		synctest.Wait()
		r.EqualValues(1, reader.calls.Load())

		t.Log("Canceling the original caller while another document is immediately available")
		cancel()
		r.ErrorIs((<-requests).err, context.Canceled)
		_, err = cache.read(ctx, firstDocument)
		r.NoError(err)
		r.EqualValues(2, reader.calls.Load())

		close(reader.release)
		for i := 1; i < concurrentJobs; i++ {
			outcome := <-requests
			r.NoError(outcome.err)
			r.Equal(slowDocumentKey, outcome.value)
		}
		r.EqualValues(2, reader.calls.Load())

		t.Log("Successive tasks must reuse the completed read without moving its deadline")
		time.Sleep(defaultCacheTTL - time.Nanosecond)
		for range concurrentJobs {
			_, err = cache.read(ctx, slowDocumentKey)
			r.NoError(err)
		}
		r.EqualValues(2, reader.calls.Load())
		time.Sleep(time.Nanosecond)
		_, err = cache.read(ctx, slowDocumentKey)
		r.NoError(err)
		r.EqualValues(3, reader.calls.Load(), "a hit must never extend expiry")

		time.Sleep(time.Hour)
		r.EqualValues(3, reader.calls.Load(), "idle time must not trigger provider polling")
	})
}

func TestConcurrentReadFailureAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		reader := &countedReader{release: make(chan struct{})}
		reader.fail.Store(true)
		cache, err := newDocumentCache(ctx, reader, Config{})
		r.NoError(err)

		t.Log("Sharing an unsuccessful read only while it is in flight")
		results := make(chan readOutcome, concurrentJobs)
		for range concurrentJobs {
			startRead(ctx, cache, slowDocumentKey, results)
		}
		synctest.Wait()
		close(reader.release)
		for range concurrentJobs {
			r.ErrorIs((<-results).err, dom.ErrCredentialsUnavailable)
		}
		r.EqualValues(1, reader.calls.Load())

		reader.fail.Store(false)
		_, err = cache.read(ctx, slowDocumentKey)
		r.NoError(err)
		r.EqualValues(2, reader.calls.Load())

		t.Log("A revoked read after expiration must not fall back to the last value")
		time.Sleep(defaultCacheTTL)
		reader.fail.Store(true)
		result, err := cache.read(ctx, slowDocumentKey)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.Nil(result.data)
		r.EqualValues(3, reader.calls.Load())
	})
}

func TestProviderCacheCapacity(t *testing.T) {
	r := require.New(t)
	reader := &countedReader{}
	cache, err := newDocumentCache(t.Context(), reader, Config{CacheTTL: new(time.Hour)})
	r.NoError(err)

	t.Log("Retaining only the most recently used documents")
	_, err = cache.read(t.Context(), firstDocument)
	r.NoError(err)
	for i := range maxCachedDocuments {
		_, err = cache.read(t.Context(), strconv.Itoa(i))
		r.NoError(err)
	}
	_, err = cache.read(t.Context(), firstDocument)
	r.NoError(err)
	r.EqualValues(maxCachedDocuments+2, reader.calls.Load())
}

func TestProviderCacheDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		reader := &countedReader{release: make(chan struct{})}
		cache, err := newDocumentCache(t.Context(), reader, Config{CacheTTL: new(time.Duration)})
		r.NoError(err)

		t.Log("A zero TTL still coalesces overlapping calls")
		requests := make(chan readOutcome, concurrentJobs)
		for range concurrentJobs {
			startRead(t.Context(), cache, slowDocumentKey, requests)
		}
		synctest.Wait()
		r.EqualValues(1, reader.calls.Load())
		close(reader.release)
		for range concurrentJobs {
			r.NoError((<-requests).err)
		}

		_, err = cache.read(t.Context(), slowDocumentKey)
		r.NoError(err)
		r.EqualValues(2, reader.calls.Load())
	})
}

func TestProviderReadLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		reader := &countedReader{release: make(chan struct{})}
		service, stop := context.WithCancel(t.Context())
		defer stop()
		cache, err := newDocumentCache(service, reader, Config{})
		r.NoError(err)

		abandoned, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = cache.read(abandoned, secondDocument)
		r.ErrorIs(err, context.Canceled)
		r.Zero(reader.calls.Load())

		t.Log("The shared request has a deadline even without a caller deadline")
		_, err = cache.read(t.Context(), slowDocumentKey)
		r.ErrorIs(err, context.DeadlineExceeded)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		_, err = cache.read(t.Context(), firstDocument)
		r.NoError(err)

		t.Log("Stopping the service cancels pending work and blocks new cache hits")
		requests := make(chan readOutcome, 1)
		startRead(t.Context(), cache, slowDocumentKey, requests)
		synctest.Wait()
		stop()
		r.ErrorIs((<-requests).err, context.Canceled)
		_, err = cache.read(t.Context(), firstDocument)
		r.ErrorIs(err, context.Canceled)
	})
}
