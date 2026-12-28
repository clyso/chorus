package store

import (
	"fmt"
	"net/url"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/suite"

	"github.com/clyso/chorus/pkg/dom"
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
	diffPhotoObject       = "photo.jpg"
	diffNotesObject       = "notes.txt"
	diffObjectETag        = "900150983cd24fb0d6963f7d28e17f72"
	diffVersionReport     = `{"Locations":[{"Storage":"f1","Bucket":"backup:*"},{"Storage":"main","Bucket":"photos:current"}]}`
	diffVersionKeySuffix  = ":admin%3Amain%3Af1%3Aphotos%253Acurrent%3Abackup%253A%252A:photos%3Acurrent:photo%3A%5B1%5D%253A.jpg"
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

	tokens, err := DiffIDToTokensConverter(diffID)
	r.NoError(err)
	selector := store.MakeWildcardSelector(tokens...)
	keys, err := s.client.Keys(ctx, selector).Result()
	r.NoError(err)
	r.Len(keys, int(keyCount))

	lastLocation := locations[locationCount-1]
	for idx, key := range ids {
		err := store.Add(ctx, key, entity.NewDiffSetEntry(lastLocation, false), uint8(locationCount))
		r.NoError(err)
		keys, err := s.client.Keys(ctx, selector).Result()
		r.NoError(err)
		r.Len(keys, int(keyCount)-idx-1)
	}

	t.Log("replaying one location after all locations matched")
	retry := NewDiffSetStore(s.client)
	r.NoError(retry.Add(ctx, ids[0], entity.NewDiffSetEntry(locations[0], false), uint8(locationCount)))
	members, err := retry.Get(ctx, ids[0])
	r.NoError(err)
	r.Empty(members)

	keys, err = s.client.Keys(ctx, "*").Result()
	r.NoError(err)
	r.Equal([]string{"cc:matched:" + url.QueryEscape(tokens[0])}, keys)
	matches, err := NewDiffMatchSetStore(s.client).Len(ctx, diffID)
	r.NoError(err)
	r.Equal(uint64(keyCount), matches)
}

func (s *diffStoreSuite) TestDiffSetPreservesObjectNamesAndETags() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	source := entity.NewDiffLocation(diffMainStorage, diffSourceBucket)
	target := entity.NewDiffLocation(diffSecondaryStorage, diffDestinationBucket)
	diffID := entity.NewDiffID(source, target)
	sets := NewDiffSetStore(s.client)
	locationCount := uint8(len(diffID.Locations))

	t.Log("matching one version before comparing neighboring versions and names")
	matched := entity.NewVersionedEtagDiffSetID(diffID, "sample:1", 1, 3, diffObjectETag)
	r.NoError(sets.Add(ctx, matched, entity.NewVersionedDiffSetEntry(source, "source-match"), locationCount))
	r.NoError(sets.Add(ctx, matched, entity.NewVersionedDiffSetEntry(target, "target-match"), locationCount))

	t.Log("saving differences found only on the source")
	ids := []entity.DiffSetID{
		entity.NewVersionedEtagDiffSetID(diffID, "sample:1", 2, 3, diffObjectETag),
		entity.NewVersionedEtagDiffSetID(diffID, "sample%3A1", 1, 3, diffObjectETag),
		entity.NewVersionedEtagDiffSetID(diffID, "sample%3A1", 2, 3, diffObjectETag),
		entity.NewVersionedEtagDiffSetID(diffID, "sample", 2, 3, diffObjectETag),
		entity.NewVersionedNameDiffSetID(diffID, ":photos/λ::", 0),
	}

	entry := entity.NewVersionedDiffSetEntry(source, "source-version")
	for _, id := range ids {
		r.NoError(sets.Add(ctx, id, entry, locationCount))
	}

	t.Log("looking up the members of each result returned by the report scan")
	prefix, err := DiffIDToTokensConverter(diffID)
	r.NoError(err)

	stored, err := sets.GetAllIDs(ctx, prefix...)
	r.NoError(err)
	r.ElementsMatch(ids, stored)

	for _, id := range stored {
		members, err := sets.Get(ctx, id)
		r.NoError(err)
		r.Equal([]entity.DiffSetEntry{entry}, members)
	}
}

func (s *diffStoreSuite) TestDiffSetKeyEncoding() {
	r := s.Require()
	diffID := entity.NewDiffID(
		entity.NewDiffLocation(diffMainStorage, diffSourceBucket),
		entity.NewDiffLocation(diffSecondaryStorage, diffDestinationBucket),
	)
	report, err := DiffIDToStringConverter(diffID)
	r.NoError(err)

	id := entity.NewVersionedEtagDiffSetID(diffID, "sample:1", 2, 3, diffObjectETag)
	tokens, err := DiffSetIDToTokensConverter(id)
	r.NoError(err)

	r.Equal([]string{
		report,
		id.Object,
		"2",
		"3",
		id.Etag,
	}, tokens)

	sets := NewDiffSetStore(s.client)
	key, err := sets.MakeKey(id)
	r.NoError(err)
	r.Equal(fmt.Sprintf("cc:set:%s:%s:2:3:%s", url.QueryEscape(report), "sample%3A1", id.Etag), key)

	restored, err := sets.RestoreID(key)
	r.NoError(err)
	r.Equal(id, restored)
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
	r.Equal([]string{
		id.Storage,
		id.Bucket,
		id.Prefix,
	}, tokens[1:])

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

func (s *diffStoreSuite) TestDiffFixSetsDistinguishBucketsOnSameStorage() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	source := entity.NewDiffLocation(diffMainStorage, diffSourceBucket)
	backup := entity.NewDiffLocation(diffSecondaryStorage, diffDestinationBucket)
	mirror := entity.NewDiffLocation(diffSecondaryStorage, diffSharedBucket)
	report := entity.NewDiffID(source, backup, mirror)

	backupFix := entity.NewDiffFixID(report, backup)
	mirrorFix := entity.NewDiffFixID(report, mirror)
	copies := NewDiffFixCopySetStore(s.client)
	removals := NewDiffFixRemoveSetStore(s.client)

	t.Log("planning different copies and removals for two destinations on one storage")
	photo := entity.NewDiffFixCopyObject(diffPhotoObject, false)
	notes := entity.NewDiffFixCopyObject(diffNotesObject, false)

	_, err := copies.Add(ctx, backupFix, photo)
	r.NoError(err)
	_, err = copies.Add(ctx, mirrorFix, notes)
	r.NoError(err)

	_, err = removals.Add(ctx, backupFix, diffNotesObject)
	r.NoError(err)
	_, err = removals.Add(ctx, mirrorFix, diffPhotoObject)
	r.NoError(err)

	t.Log("retrying the backup plan and checking its members")
	added, err := copies.Add(ctx, backupFix, photo)
	r.NoError(err)
	r.Zero(added)
	added, err = removals.Add(ctx, backupFix, diffNotesObject)
	r.NoError(err)
	r.Zero(added)

	toCopy, err := copies.Get(ctx, backupFix)
	r.NoError(err)
	r.Equal([]entity.DiffFixCopyObject{photo}, toCopy)
	toRemove, err := removals.Get(ctx, backupFix)
	r.NoError(err)
	r.Equal([]string{diffNotesObject}, toRemove)

	t.Log("dropping the backup sets and checking the mirror plan is intact")
	dropped, err := copies.Drop(ctx, backupFix)
	r.NoError(err)
	r.Equal(uint64(1), dropped)
	dropped, err = removals.Drop(ctx, backupFix)
	r.NoError(err)
	r.Equal(uint64(1), dropped)

	toCopy, err = copies.Get(ctx, mirrorFix)
	r.NoError(err)
	r.Equal([]entity.DiffFixCopyObject{notes}, toCopy)
	toRemove, err = removals.Get(ctx, mirrorFix)
	r.NoError(err)
	r.Equal([]string{diffPhotoObject}, toRemove)
}

func (s *diffStoreSuite) TestDiffFixKeyEncoding() {
	r := s.Require()
	source := entity.NewDiffLocation(diffMainStorage, diffSourceBucket)
	target := entity.NewDiffLocation("main:archive", "photos:current")
	report := entity.NewDiffID(source, target)
	token, err := DiffIDToStringConverter(report)
	r.NoError(err)

	fix := entity.NewDiffFixID(report, target)
	tokens, err := DiffFixIDToTokensConverter(fix)
	r.NoError(err)
	r.Equal([]string{
		token,
		target.Storage,
		target.Bucket,
	}, tokens)

	copies := NewDiffFixCopySetStore(s.client)
	copyKey, err := copies.MakeKey(fix)
	r.NoError(err)
	r.Equal("cc:fixcopyset:"+url.QueryEscape(token)+":main%3Aarchive:photos%3Acurrent", copyKey)
	restored, err := copies.RestoreID(copyKey)
	r.NoError(err)
	r.Equal(fix, restored)

	removals := NewDiffFixRemoveSetStore(s.client)
	removeKey, err := removals.MakeKey(fix)
	r.NoError(err)
	r.Equal("cc:fixremoveset:"+url.QueryEscape(token)+":main%3Aarchive:photos%3Acurrent", removeKey)
	restored, err = removals.RestoreID(removeKey)
	r.NoError(err)
	r.Equal(fix, restored)

	_, err = removals.RestoreID(removeKey + ":extra")
	r.ErrorIs(err, dom.ErrInternal)
}

func (s *diffStoreSuite) TestDiffFixVersionLists() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	source := entity.NewDiffLocation(diffMainStorage, "photos:current")
	target := entity.NewDiffLocation(diffSecondaryStorage, "backup:*")
	report := entity.NewDiffID(source, target)
	other := entity.NewDiffID(source, target, entity.NewDiffLocation("west", "archive"))
	policy := entity.NewBucketReplicationPolicy("admin", source.Storage, source.Bucket, target.Storage, target.Bucket)
	id := entity.NewVersionedObjectID(entity.UniversalFromBucketReplication(policy), source.Bucket, "photo:[1]%3A.jpg")

	migration := NewObjectVersionInfoStore(s.client)
	repairs := NewDiffFixVersionInfoStore(s.client)
	pair := entity.NewDiffFixVersionID(report, id)
	triple := entity.NewDiffFixVersionID(other, id)

	t.Log("checking the report prefix and the existing directed object suffix")
	key, err := migration.MakeKey(id)
	r.NoError(err)
	r.Equal("p:repl:objectversion"+diffVersionKeySuffix, key)

	tokens, err := DiffIDToTokensConverter(report)
	r.NoError(err)
	r.Equal([]string{diffVersionReport}, tokens)
	key, err = repairs.MakeKey(pair)
	r.NoError(err)
	r.Equal("cc:fixversions:"+url.QueryEscape(diffVersionReport)+diffVersionKeySuffix, key)

	restored, err := repairs.RestoreID(key)
	r.NoError(err)
	r.Equal(pair, restored)
	_, err = repairs.RestoreID(key + ":extra")
	r.ErrorIs(err, dom.ErrInternal)
	_, err = repairs.RestoreID("cc:fixversions:" + url.QueryEscape(tokens[0]))
	r.ErrorIs(err, dom.ErrInternal)

	t.Log("replacing one report's list within a transaction")
	r.NoError(migration.AddLeft(ctx, id, entity.ObjectVersionInfo{Version: "migration"}))
	r.NoError(repairs.AddLeft(ctx, triple, entity.ObjectVersionInfo{Version: "triple"}))
	r.NoError(repairs.AddLeft(ctx, pair, entity.ObjectVersionInfo{Version: "stale"}))

	tx := repairs.TxExecutor()
	inTx := repairs.WithExecutor(tx)
	_ = inTx.DropOp(ctx, pair)
	_ = inTx.AddLeftOp(ctx, pair, entity.ObjectVersionInfo{Version: "pair"})
	got, err := repairs.GetAll(ctx, pair)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "stale"}}, got)
	r.NoError(tx.Exec(ctx))

	ids, err := repairs.GetAllIDs(ctx, tokens...)
	r.NoError(err)
	r.Equal([]entity.DiffFixVersionID{pair}, ids)
	got, err = repairs.GetAll(ctx, pair)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "pair"}}, got)

	t.Log("purging only the smaller report")
	exec := repairs.GroupExecutor()
	drop := repairs.WithExecutor(exec).DropIDsOp(ctx, tokens...)
	r.NoError(exec.Exec(ctx))
	count, err := drop.Get()
	r.NoError(err)
	r.Equal(uint64(1), count)

	got, err = repairs.GetAll(ctx, pair)
	r.NoError(err)
	r.Empty(got)
	got, err = repairs.GetAll(ctx, triple)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "triple"}}, got)
	got, err = migration.GetAll(ctx, id)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "migration"}}, got)
}

func (s *diffStoreSuite) TestDiffFixIgnoresStorageOnlyKey() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	backup := entity.NewDiffLocation("1", "backup")
	mirror := entity.NewDiffLocation("east", "mirror")
	source := entity.NewDiffLocation(diffMainStorage, diffSourceBucket)
	report := entity.NewDiffID(source, backup, mirror)
	token, err := DiffIDToStringConverter(report)
	r.NoError(err)

	t.Log("seeding a storage-only removal set whose suffix matches the mirror's index")
	removals := NewDiffFixRemoveSetStore(s.client)
	legacyKey := removals.RedisCommonStore.MakeKey(token, backup.Storage)
	r.NoError(s.client.SAdd(ctx, legacyKey, diffPhotoObject).Err())

	for _, target := range []entity.DiffLocation{
		backup,
		mirror,
	} {
		members, err := removals.Get(ctx, entity.NewDiffFixID(report, target))
		r.NoError(err)
		r.Empty(members, "removals for %s/%s", target.Storage, target.Bucket)
	}

	_, err = removals.RestoreID(legacyKey)
	r.ErrorIs(err, dom.ErrInternal)
}

func (s *diffStoreSuite) TestDiffLocationKeysWithColons() {
	t := s.T()
	r := s.Require()
	ctx := t.Context()

	first := entity.NewDiffLocation("main:archive", "photos")
	second := entity.NewDiffLocation(diffMainStorage, "archive:photos")
	report := entity.NewDiffID(first, second)
	cursors := NewDiffListStateStore(s.client)

	t.Log("advancing one listing without changing the other location's cursor")
	start := entity.NewDiffObjectID(report, first.Storage, first.Bucket, "")
	other := entity.NewDiffObjectID(report, second.Storage, second.Bucket, "")
	r.NoError(cursors.Set(ctx, start, diffPhotoObject))
	removed, err := cursors.Drop(ctx, other)
	r.NoError(err)
	r.Zero(removed)

	stored, err := cursors.GetAllIDs(ctx)
	r.NoError(err)
	r.Equal([]entity.DiffObjectID{start}, stored)

	t.Log("recovering each location from its stored key")
	for _, location := range report.Locations {
		listing := entity.NewDiffObjectID(report, location.Storage, location.Bucket, "photos/")
		key, err := cursors.MakeKey(listing)
		r.NoError(err)
		restored, err := cursors.RestoreID(key)
		r.NoError(err)
		r.Equal(listing, restored)
	}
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
