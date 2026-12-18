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

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/testutil"
)

func TestReplicationStatusLockKeyFields(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	locker := NewReplicationStatusLocker(client, 0)
	policy := entity.NewBucketReplicationPolicy("alice", "main", "tenant:photos", "east", "backup")
	id := entity.UniversalFromBucketReplication(policy)

	t.Log("holding a replication lock while another caller requests the same ID")
	lock, err := locker.Lock(ctx, id)
	r.NoError(err)

	_, err = locker.Lock(ctx, id)
	var contention *dom.ErrRateLimitExceeded
	r.ErrorAs(err, &contention)

	t.Log("locking a bucket whose name contains a literal percent escape")
	policy.FromBucket = "tenant%3Aphotos"
	percentLock, err := locker.Lock(ctx, entity.UniversalFromBucketReplication(policy))
	r.NoError(err)

	keys, err := client.Keys(ctx, "lk:repl:*").Result()
	r.NoError(err)
	r.ElementsMatch([]string{
		"lk:repl:alice:main:east:tenant%3Aphotos:backup",
		"lk:repl:alice:main:east:tenant%253Aphotos:backup",
	}, keys)

	lock.Release(ctx)
	percentLock.Release(ctx)
	keys, err = client.Keys(ctx, "lk:repl:*").Result()
	r.NoError(err)
	r.Empty(keys)
}

func TestReplicationStatusLockUserFields(t *testing.T) {
	r := require.New(t)
	locker := NewReplicationStatusLocker(testutil.SetupRedis(t), 0)
	policy := entity.NewUserReplicationPolicy("alice", "main", "east")
	key, err := locker.MakeKey(entity.UniversalFromUserReplication(policy))
	r.NoError(err)
	r.Equal("lk:repl:alice:main:east", key)

	policy.User = "a+b %*"
	id := entity.UniversalFromUserReplication(policy)
	key, err = locker.MakeKey(id)
	r.NoError(err)
	r.Equal("lk:repl:a%2Bb+%25%2A:main:east", key)

	restored, err := locker.RestoreID(key)
	r.NoError(err)
	r.Equal(id, restored)

	_, err = locker.RestoreID("lk:repl:alice:main:east:photos")
	r.ErrorIs(err, dom.ErrInternal)
}

func TestSwiftMetaLockKey(t *testing.T) {
	r := require.New(t)
	client := testutil.SetupRedis(t)
	userLocker := NewUserLocker(client, 0)
	metaLocker := NewSwiftMetaLocker(client, 0)

	userKey, err := userLocker.MakeKey("updbob")
	r.NoError(err)
	r.Equal("lk:user:updbob", userKey)

	metaKey, err := metaLocker.MakeKey("bob")
	r.NoError(err)
	r.Equal("lk:swiftmeta:bob", metaKey)

	t.Log("distinguishing a colon from the literal text of its escape")
	colonKey, err := metaLocker.MakeKey("a:b")
	r.NoError(err)
	r.Equal("lk:swiftmeta:a%3Ab", colonKey)

	percentKey, err := metaLocker.MakeKey("a%3Ab")
	r.NoError(err)
	r.Equal("lk:swiftmeta:a%253Ab", percentKey)

	user, err := metaLocker.RestoreID(colonKey)
	r.NoError(err)
	r.Equal("a:b", user)

	user, err = metaLocker.RestoreID(percentKey)
	r.NoError(err)
	r.Equal("a%3Ab", user)
}

func TestLock_DoWaitsForWorkAfterCancel(t *testing.T) {
	r := require.New(t)
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	locker := NewUserLocker(client, 100*time.Millisecond)

	const (
		lockDuration = 200 * time.Millisecond
		refresh      = 50 * time.Millisecond
	)
	ctx, cancel := context.WithCancel(t.Context())
	lock, err := locker.Lock(ctx, "user", WithDuration(lockDuration))
	r.NoError(err)

	workErr := errors.New("work error")
	workStarted := make(chan struct{})
	finishWork := make(chan struct{})
	doErr := make(chan error, 1)
	go func() {
		doErr <- lock.Do(ctx, refresh, func() error {
			close(workStarted)
			<-finishWork
			return workErr
		})
	}()
	<-workStarted
	cancel()

	for range 5 {
		// miniredis expires keys only on fast-forward: without refresh the lock would expire here
		mr.FastForward(refresh)
		time.Sleep(2 * refresh)
		select {
		case err := <-doErr:
			t.Fatalf("Do returned before work finished: %v", err)
		default:
		}
		_, err := locker.Lock(t.Context(), "user", WithDuration(lockDuration))
		var rateLimitErr *dom.ErrRateLimitExceeded
		r.ErrorAs(err, &rateLimitErr, "lock must be held while work is running")
	}

	close(finishWork)
	select {
	case err := <-doErr:
		r.ErrorIs(err, workErr)
	case <-time.After(5 * time.Second):
		t.Fatal("Do did not return after work finished")
	}
}
