package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/testutil"
)

func TestReplicationGenerationStore(t *testing.T) {
	r := require.New(t)
	c := testutil.SetupRedis(t)
	ctx := t.Context()
	store := NewReplicationGenerationStore(c)

	userPolicy := entity.NewUserReplicationPolicy("user", "main", "follower")
	bucketPolicy := entity.NewBucketReplicationPolicy("user", "main", "bucket", "follower", "other-bucket")
	userID := entity.UniversalFromUserReplication(userPolicy)
	bucketID := entity.UniversalFromBucketReplication(bucketPolicy)

	for _, id := range []entity.UniversalReplicationID{userID, bucketID} {
		gen, err := store.Get(ctx, id)
		r.NoError(err)
		r.Zero(gen)
	}
	userGens, err := store.GetUserOp(ctx, "user").Get()
	r.NoError(err)
	r.Empty(userGens)
	bucketGens, err := store.GetBucketOp(ctx, bucketPolicy.LookupID()).Get()
	r.NoError(err)
	r.Empty(bucketGens)

	gen, err := store.IncrementOp(ctx, userID).Get()
	r.NoError(err)
	r.EqualValues(1, gen)
	gen, err = store.IncrementOp(ctx, userID).Get()
	r.NoError(err)
	r.EqualValues(2, gen)
	gen, err = store.IncrementOp(ctx, bucketID).Get()
	r.NoError(err)
	r.EqualValues(1, gen)

	gen, err = store.Get(ctx, userID)
	r.NoError(err)
	r.EqualValues(2, gen)
	gen, err = store.Get(ctx, bucketID)
	r.NoError(err)
	r.EqualValues(1, gen)

	userGens, err = store.GetUserOp(ctx, "user").Get()
	r.NoError(err)
	r.Equal(map[string]int64{"follower": 2}, userGens)
	bucketGens, err = store.GetBucketOp(ctx, bucketPolicy.LookupID()).Get()
	r.NoError(err)
	r.Equal(map[entity.BucketReplicationPolicyDestination]int64{bucketPolicy.Destination(): 1}, bucketGens)

	userGens, err = store.GetUserOp(ctx, "other-user").Get()
	r.NoError(err)
	r.Empty(userGens)
	bucketGens, err = store.GetBucketOp(ctx, entity.NewBucketReplicationPolicyID("user", "other-bucket")).Get()
	r.NoError(err)
	r.Empty(bucketGens)
}

func TestBucketDestinationGenerations(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	store := NewReplicationGenerationStore(client)

	first := entity.NewBucketReplicationPolicy("alice", "main", "inbox", "east+1", "tenant:my photos")
	second := entity.NewBucketReplicationPolicy("alice", "main", "inbox", "east+1:tenant", "my photos")
	firstID := entity.UniversalFromBucketReplication(first)
	secondID := entity.UniversalFromBucketReplication(second)

	t.Log("advancing independent generations for two destinations of the same source")
	_, err := store.IncrementOp(ctx, firstID).Get()
	r.NoError(err)
	_, err = store.IncrementOp(ctx, firstID).Get()
	r.NoError(err)
	generation, err := store.IncrementOp(ctx, secondID).Get()
	r.NoError(err)
	r.EqualValues(1, generation)

	fields, err := client.HKeys(ctx, "p:repl_bucket_gen:alice:inbox").Result()
	r.NoError(err)
	r.ElementsMatch([]string{
		"east%2B1:tenant%3Amy+photos",
		"east%2B1%3Atenant:my+photos",
	}, fields)

	t.Log("checking exact and bulk generation lookups")
	generation, err = store.Get(ctx, firstID)
	r.NoError(err)
	r.EqualValues(2, generation)

	generations, err := store.GetBucketOp(ctx, first.LookupID()).Get()
	r.NoError(err)
	r.Equal(map[entity.BucketReplicationPolicyDestination]int64{
		first.Destination():  2,
		second.Destination(): 1,
	}, generations)
}
