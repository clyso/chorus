package store

import (
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/suite"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/test/env"
	"github.com/clyso/chorus/test/gen"
)

const (
	diffStoreRedis       = "miniredis-diff"
	diffIDAlphabet       = "abcdefghijklmopqrspuvwxyz/."
	diffMinStringLength  = 0
	diffMaxStringLength  = 10
	diffMinKeyCount      = 1
	diffMaxKeyCount      = 100
	diffMinSize          = 0
	diffMaxSize          = 10000
	diffMinLocationCount = 2
	diffMaxLocationCount = 10

	diffMainStorage       = "main"
	diffSecondaryStorage  = "f1"
	diffSourceBucket      = "src-cb-test"
	diffDestinationBucket = "dst-cb-test"
	diffSharedBucket      = "restart1"
)

type diffStoreSuite struct {
	suite.Suite
	client *redis.Client
}

func TestDiffStoreSuite(t *testing.T) {
	suite.Run(t, new(diffStoreSuite))
}

func (s *diffStoreSuite) SetupSuite() {
	r := s.Require()
	t := s.T()
	fixture, err := env.NewTestEnvironment(t.Context(), map[string]env.ComponentCreationConfig{
		diffStoreRedis: env.AsMiniRedis(),
	})
	r.NoError(err)
	access, err := fixture.GetMiniRedisAccessConfig(diffStoreRedis)
	r.NoError(err)
	s.client = redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%d", access.Host, access.Port),
		Password: access.Password,
	})
	t.Cleanup(func() { r.NoError(s.client.Close()) })
}

func (s *diffStoreSuite) SetupTest() {
	r := s.Require()
	r.NoError(s.client.FlushDB(s.T().Context()).Err())
}

func (s *diffStoreSuite) TestDiffSetRemovesMatchingRecords() {
	r := s.Require()
	t := s.T()
	ctx := t.Context()
	seed, err := gen.TestSeed()
	r.NoError(err)
	t.Logf("replay with -seed=%d", seed)
	rnd := gen.NewRnd(seed)
	store := NewDiffSetStore(s.client)
	locationCount := rnd.Int64InRange(diffMinLocationCount, diffMaxLocationCount)
	locations := make([]entity.DiffLocation, 0, locationCount)
	for i := range locationCount {
		storage := fmt.Sprintf("%d-%s", i, rnd.VarLengthStringFromAlphabet(diffIDAlphabet, diffMinStringLength, diffMaxStringLength))
		bucket := rnd.VarLengthStringFromAlphabet(diffIDAlphabet, diffMinStringLength, diffMaxStringLength)
		locations = append(locations, entity.NewDiffLocation(storage, bucket))
	}
	diffID := entity.NewDiffID(locations...)

	keyCount := rnd.Int64InRange(diffMinKeyCount, diffMaxKeyCount)
	ids := make([]entity.DiffSetID, 0, keyCount)
	for i := range keyCount {
		object := fmt.Sprintf("%d-%s", i, rnd.VarLengthStringFromAlphabet(diffIDAlphabet, diffMinStringLength, diffMaxStringLength))
		etag := rnd.VarLengthStringFromAlphabet(diffIDAlphabet, diffMinStringLength, diffMaxStringLength)
		size := uint64(rnd.Int64InRange(diffMinSize, diffMaxSize))
		ids = append(ids, entity.NewEtagDiffSetID(diffID, object, size, etag))
	}

	for _, location := range locations[:locationCount-1] {
		for _, key := range ids {
			err := store.Add(ctx, key, entity.NewDiffSetEntry(location, false), uint8(locationCount))
			r.NoError(err)
		}
	}

	keys, err := s.client.Keys(ctx, "*").Result()
	r.NoError(err)
	r.Len(keys, int(keyCount))

	lastLocation := locations[locationCount-1]
	for idx, key := range ids {
		err := store.Add(ctx, key, entity.NewDiffSetEntry(lastLocation, false), uint8(locationCount))
		r.NoError(err)
		keys, err := s.client.Keys(ctx, "*").Result()
		r.NoError(err)
		r.Len(keys, int(keyCount)-idx-1)
	}
}

func (s *diffStoreSuite) TestDiffObjectIDRoundTripsWithDifferentBucketsOnSameStorage() {
	r := s.Require()
	diffID := entity.NewDiffID(
		entity.NewDiffLocation(diffMainStorage, diffSourceBucket),
		entity.NewDiffLocation(diffMainStorage, diffDestinationBucket),
	)
	id := entity.NewDiffObjectID(diffID, diffMainStorage, diffSourceBucket, "")
	tokens, err := DiffObjectIDToTokensConverter(id)
	r.NoError(err)
	decoded, err := TokensToDiffObjectIDConverter(tokens)
	r.NoError(err)
	r.Equal(id, decoded)
}

func (s *diffStoreSuite) TestDiffObjectIDRoundTripsWithPrefix() {
	r := s.Require()
	diffID := entity.NewDiffID(
		entity.NewDiffLocation(diffSecondaryStorage, diffSharedBucket),
		entity.NewDiffLocation(diffMainStorage, diffSharedBucket),
	)
	id := entity.NewDiffObjectID(diffID, diffMainStorage, diffSharedBucket, "photo/")
	tokens, err := DiffObjectIDToTokensConverter(id)
	r.NoError(err)
	decoded, err := TokensToDiffObjectIDConverter(tokens)
	r.NoError(err)
	r.Equal(id, decoded)
}

func (s *diffStoreSuite) TestDiffObjectIDDistinguishesBucketsOnSameStorage() {
	r := s.Require()
	diffID := entity.NewDiffID(
		entity.NewDiffLocation(diffMainStorage, diffSourceBucket),
		entity.NewDiffLocation(diffMainStorage, diffDestinationBucket),
	)
	src, err := DiffObjectIDToTokensConverter(entity.NewDiffObjectID(diffID, diffMainStorage, diffSourceBucket, ""))
	r.NoError(err)
	dst, err := DiffObjectIDToTokensConverter(entity.NewDiffObjectID(diffID, diffMainStorage, diffDestinationBucket, ""))
	r.NoError(err)
	r.NotEqual(src, dst, "locations on the same storage must not share a listing cursor")
}

func (s *diffStoreSuite) TestDiffIDRoundTripsWithSameBucketOnDifferentStorages() {
	r := s.Require()
	id := entity.NewDiffID(
		entity.NewDiffLocation(diffSecondaryStorage, diffSharedBucket),
		entity.NewDiffLocation(diffMainStorage, diffSharedBucket),
	)
	tokens, err := DiffIDToTokensConverter(id)
	r.NoError(err)
	decoded, err := TokensToDiffIDConverter(tokens)
	r.NoError(err)
	r.Equal(id, decoded)
}

func (s *diffStoreSuite) TestDiffIDStoreGetPropagatesRedisError() {
	r := s.Require()
	ctx := s.T().Context()
	client := s.client
	ids := NewDiffIDStore(client)
	key, err := ids.MakeKey(struct{}{})
	r.NoError(err)
	r.NoError(client.Set(ctx, key, "invalid set value", 0).Err())
	_, err = ids.Get(ctx, struct{}{})
	r.ErrorContains(err, "WRONGTYPE")
}
