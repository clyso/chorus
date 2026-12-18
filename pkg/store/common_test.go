package store

import (
	"fmt"
	"net/url"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/suite"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/test/env"
	"github.com/clyso/chorus/test/gen"
)

const (
	commonStoreRedis = "miniredis-common"
	commonIDAlphabet = "abcdefghijklmopqrspuvwxyz/."

	commonMinIDLength  = 1
	commonMaxIDLength  = 100
	commonMinKeyCount  = 0
	commonMaxKeyCount  = 1000
	largeStoreKeyCount = 12_000

	executorKey      = "same-key"
	originalValue    = "original"
	replacementValue = "replacement"
)

type commonStoreSuite struct {
	suite.Suite
	client *redis.Client
}

func TestCommonStoreSuite(t *testing.T) {
	suite.Run(t, new(commonStoreSuite))
}

func (s *commonStoreSuite) SetupSuite() {
	r := s.Require()
	t := s.T()
	fixture, err := env.NewTestEnvironment(t.Context(), map[string]env.ComponentCreationConfig{
		commonStoreRedis: env.AsMiniRedis(),
	})
	r.NoError(err)
	access, err := fixture.GetMiniRedisAccessConfig(commonStoreRedis)
	r.NoError(err)
	s.client = redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%d", access.Host, access.Port),
		Password: access.Password,
	})
	t.Cleanup(func() { r.NoError(s.client.Close()) })
}

func (s *commonStoreSuite) SetupTest() {
	r := s.Require()
	r.NoError(s.client.FlushDB(s.T().Context()).Err())
}

func (s *commonStoreSuite) TestKeyParts() {
	r := s.Require()
	store := NewRedisCommonStore(s.client, "test:keys")

	r.Equal("test:keys", store.MakeKey())
	parts, err := store.SplitKey("test:keys")
	r.NoError(err)
	r.Empty(parts)

	r.Equal("test:keys:", store.MakeKey(""))
	parts, err = store.SplitKey("test:keys:")
	r.NoError(err)
	r.Equal([]string{""}, parts)

	input := []string{
		"tenant:photos",
		"monthly report",
		"photos/2026+archive",
		"100%",
		"sample%3A1",
		"",
	}
	key := store.MakeKey(input...)
	r.Equal("test:keys:tenant%3Aphotos:monthly+report:photos%2F2026%2Barchive:100%25:sample%253A1:", key)

	parts, err = store.SplitKey(key)
	r.NoError(err)
	r.Equal(input, parts)
}

func (s *commonStoreSuite) TestRestoreIDRejectsInvalidEscape() {
	r := s.Require()
	store := newStringStore(s.client)

	_, err := store.RestoreID("strings:100%")
	r.ErrorIs(err, url.EscapeError("%"))
}

func (s *commonStoreSuite) TestMigrationCursorSelectors() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()
	cursors := NewMigrationObjectListStateStore(s.client)

	t.Log("saving cursors for album[1] and album1, which Redis would match with an unescaped pattern")
	id := entity.NewMigrationObjectID("alice", "main", "tenant:photos", "backup", "album[1]", "photos/")
	neighbor := id
	neighbor.ToBucket = "album1"
	r.NoError(cursors.Set(ctx, id, "first.jpg"))
	r.NoError(cursors.Set(ctx, neighbor, "second.jpg"))

	t.Log("scanning and purging only the cursor for album[1]")
	parts := []string{
		id.User,
		id.FromStorage,
		id.ToStorage,
		id.FromBucket,
		id.ToBucket,
	}
	r.Equal("m:objectlist:alice:main:backup:tenant%3Aphotos:album%5B1%5D:*", cursors.MakeWildcardSelector(parts...))

	ids, err := cursors.GetAllIDs(ctx, parts...)
	r.NoError(err)
	r.Equal([]entity.MigrationObjectID{id}, ids)

	found, err := cursors.HasIDs(ctx, parts...)
	r.NoError(err)
	r.True(found)

	removed, err := cursors.DropIDs(ctx, parts...)
	r.NoError(err)
	r.EqualValues(1, removed)

	found, err = cursors.HasIDs(ctx, parts...)
	r.NoError(err)
	r.False(found, "album1 must not match the selector for album[1]")

	ids, err = cursors.GetAllIDs(ctx)
	r.NoError(err)
	r.Equal([]entity.MigrationObjectID{neighbor}, ids)
}

func (s *commonStoreSuite) TestDropIDs() {
	r := s.Require()
	t := s.T()
	ctx := t.Context()
	seed, err := gen.TestSeed()
	r.NoError(err)
	t.Logf("replay with -seed=%d", seed)
	rnd := gen.NewRnd(seed)
	keyPrefix := rnd.VarLengthStringFromAlphabet(commonIDAlphabet, commonMinIDLength, commonMaxIDLength)
	store := NewRedisIDCommonStore(s.client, keyPrefix, StringToSingleTokenConverter, SingleTokenToStringConverter)
	recordCount := rnd.Int64InRange(commonMinKeyCount, commonMaxKeyCount)
	for i := range recordCount {
		id := rnd.VarLengthStringFromAlphabet(commonIDAlphabet, commonMinIDLength, commonMaxIDLength)
		key, err := store.MakeKey(id)
		r.NoError(err)
		r.NoError(s.client.Set(ctx, key, i, 0).Err())
	}

	keys, err := s.client.Keys(ctx, "*").Result()
	r.NoError(err)
	storedKeyCount := len(keys)
	r.LessOrEqual(int64(storedKeyCount), recordCount)
	r.GreaterOrEqual(storedKeyCount, commonMinKeyCount)

	affected, err := store.DropIDs(ctx)
	r.NoError(err)
	r.EqualValues(storedKeyCount, affected)
	keys, err = s.client.Keys(ctx, "*").Result()
	r.NoError(err)
	r.Empty(keys)
}

func newStringStore(client redis.Cmdable) *RedisIDKeyValue[string, string] {
	return NewRedisIDKeyValue(client, "strings", StringToSingleTokenConverter, SingleTokenToStringConverter,
		StringValueConverter, StringValueConverter)
}

func (s *commonStoreSuite) TestDropIDsLargeStore() {
	r := s.Require()
	ctx := s.T().Context()
	store := newStringStore(s.client)
	exec := store.GroupExecutor()
	queued := newStringStore(exec.Get())
	for i := range largeStoreKeyCount {
		queued.SetOp(ctx, strconv.Itoa(i), "value")
	}
	r.NoError(exec.Exec(ctx))

	affected, err := store.DropIDs(ctx)
	r.NoError(err)
	r.EqualValues(largeStoreKeyCount, affected)
	affected, err = store.DropIDs(ctx)
	r.NoError(err)
	r.Zero(affected)
}

func (s *commonStoreSuite) TestDropIDsOpWaitsForGroupExec() {
	store := newStringStore(s.client)
	s.requireDeferredDropIDs(store, store.GroupExecutor())
}

func (s *commonStoreSuite) TestDropIDsOpWaitsForTransactionExec() {
	store := newStringStore(s.client)
	s.requireDeferredDropIDs(store, store.TxExecutor())
}

func (s *commonStoreSuite) requireDeferredDropIDs(store *RedisIDKeyValue[string, string], exec *RedisExecutor) {
	s.T().Helper()
	r := s.Require()
	ctx := s.T().Context()
	r.NoError(store.Set(ctx, executorKey, originalValue))
	queued := newStringStore(exec.Get())
	drop := queued.DropIDsOp(ctx)
	write := queued.SetOp(ctx, executorKey, replacementValue)
	value, err := store.Get(ctx, executorKey)
	r.NoError(err)
	r.Equal(originalValue, value)

	r.NoError(exec.Exec(ctx))
	affected, err := drop.Get()
	r.NoError(err)
	r.EqualValues(1, affected)
	r.NoError(write.Get())
	value, err = store.Get(ctx, executorKey)
	r.NoError(err)
	r.Equal(replacementValue, value)

	queued.DropIDsOp(ctx)
	r.NoError(exec.Exec(ctx))
	_, err = store.Get(ctx, executorKey)
	r.ErrorIs(err, dom.ErrNotFound)
}
