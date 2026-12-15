package migration

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const (
	activeCopyObjectCount   = 3000
	activeListObjectCount   = 8000
	leftoverObjectCount     = 200
	bucketUploadConcurrency = 32
	bucketObjectNameFormat  = "obj-%06d"
	activeCopyThreshold     = 50
	activeCopyPoll          = 5 * time.Millisecond
	deletionSettleIntervals = 5
	leftoverListTail        = 50
)

func fillBucket(t *testing.T, c *mclient.Client, bucket string, n, size int) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	t.Logf("upload %d objects to %s before starting replication", n, bucket)
	r.NoError(c.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{Region: "us-east"}))

	data := bytes.Repeat([]byte("x"), size)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(bucketUploadConcurrency)
	for i := range n {
		g.Go(func() error {
			name := fmt.Sprintf(bucketObjectNameFormat, i)
			options := mclient.PutObjectOptions{ContentType: "binary/octet-stream"}
			_, err := c.PutObject(gctx, bucket, name, bytes.NewReader(data), int64(len(data)), options)
			return err
		})
	}
	r.NoError(g.Wait())
}

func countObjs(r *require.Assertions, client *mclient.Client, bucket string) int {
	objects, err := listObjects(client, bucket, "")
	// A list task can be active before the first copy creates the destination.
	if err != nil && mclient.ToErrorResponse(err).Code == "NoSuchBucket" {
		return 0
	}
	r.NoError(err, "unable to count replicated objects in %q", bucket)

	return len(objects)
}

func logQueues(t *testing.T, insp *asynq.Inspector, stage string, queues []string) {
	t.Helper()
	r := require.New(t)

	for _, queue := range queues {
		info, err := insp.GetQueueInfo(queue)
		if errors.Is(err, asynq.ErrQueueNotFound) {
			t.Logf("[%s] queue %s is absent", stage, queue)
			continue
		}
		r.NoError(err, "unable to inspect queue %s", queue)

		t.Logf("[%s] queue %s active=%d pending=%d retry=%d paused=%v",
			stage, queue, info.Active, info.Pending, info.Retry, info.Paused)
	}
}

// Use the same replication for management API calls and queue or metadata lookups.
func bucketReplicationIDs(bucket string) (*pb.ReplicationID, entity.UniversalReplicationID) {
	policy := entity.NewBucketReplicationPolicy(user, app.EmbeddedMain, bucket, app.EmbeddedFirstFollower, bucket)
	id := &pb.ReplicationID{
		User:        policy.User,
		FromStorage: policy.FromStorage,
		ToStorage:   policy.ToStorage,
		FromBucket:  &policy.FromBucket,
		ToBucket:    &policy.ToBucket,
	}
	return id, entity.UniversalFromBucketReplication(policy)
}

func newInspector(t *testing.T) *asynq.Inspector {
	t.Helper()
	r := require.New(t)

	insp := asynq.NewInspector(util.NewRedisAsynq(workerConf.Redis, workerConf.Redis.QueueDB))
	t.Cleanup(func() { r.NoError(insp.Close()) })

	return insp
}

func TestDeleteReplication_InFlightMigration_ActiveTasks(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)

	bucket := "del-inflight-a"
	fillBucket(t, e.MainClient, bucket, activeCopyObjectCount, 4*1024)

	id, uid := bucketReplicationIDs(bucket)
	queues := tasks.AllReplicationQueues(uid)
	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	t.Log("delete during active copy work and check that all replication queues disappear")
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		check.GreaterOrEqual(countObjs(check, e.F1Client, bucket), activeCopyThreshold)
	}, e.WaitLong, activeCopyPoll)
	logQueues(t, insp, "before delete", queues)

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)

	atDelete := countObjs(r, e.F1Client, bucket)
	r.GreaterOrEqual(atDelete, activeCopyThreshold, "deleting a replication must preserve copied objects")
	logQueues(t, insp, "after delete", queues)

	all, err := insp.Queues()
	r.NoError(err)
	for _, q := range queues {
		r.NotContains(all, q, "replication queue must be removed after delete")
	}
	assertNoCopiesAfterDelete(t, e, bucket, atDelete)
}

func TestDeleteReplication_InFlightMigration_ActiveListTask(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)

	bucket := "del-inflight-b"
	fillBucket(t, e.MainClient, bucket, activeListObjectCount, 512)

	id, uid := bucketReplicationIDs(bucket)
	queues := tasks.AllReplicationQueues(uid)
	listQueue := tasks.InitMigrationListQueue(uid)
	copyQueue := tasks.InitMigrationCopyQueue(uid)

	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	t.Log("delete while the list task is active and less than half the bucket is queued")
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		info, err := insp.GetQueueInfo(listQueue)
		check.NoError(err)
		check.Equal(1, info.Active)
	}, e.WaitLong, time.Millisecond)

	listed := countObjs(r, e.F1Client, bucket)
	copyInfo, err := insp.GetQueueInfo(copyQueue)
	if !errors.Is(err, asynq.ErrQueueNotFound) {
		r.NoError(err)
		listed += copyInfo.Pending + copyInfo.Active
	}
	r.Less(listed, activeListObjectCount/2, "list task must be far from completion at delete")

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)

	atDelete := countObjs(r, e.F1Client, bucket)
	logQueues(t, insp, "after delete", queues)
	assertNoCopiesAfterDelete(t, e, bucket, atDelete)

	t.Log("recreate the replication and check that it resumes without inheriting a pause")
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	rep, err := e.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.False(rep.IsPaused, "re-added replication must not inherit paused state of deleted one")
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		check.Equal(activeListObjectCount, countObjs(check, e.F1Client, bucket))
	}, e.WaitLong, e.RetryShort, "re-added replication must copy all objects")
}

// asynq releases a canceled task without waiting for its handler, so up to Concurrency
// already sent copies can land after delete returned.
func assertNoCopiesAfterDelete(t *testing.T, e app.EmbeddedEnv, bucket string, atDelete int) {
	t.Helper()
	r := require.New(t)

	time.Sleep(deletionSettleIntervals * workerConf.Worker.QueueUpdateInterval)
	final := countObjs(r, e.F1Client, bucket)
	t.Logf("dest objects: at delete=%d final=%d", atDelete, final)
	r.GreaterOrEqual(final, atDelete, "copied objects must remain at the destination")
	r.LessOrEqual(final-atDelete, workerConf.Concurrency, "objects must not be copied after replication delete")
}

// Leftover metadata (late write of a canceled copy task, interrupted delete) must not make a re-added replication skip objects.
func TestAddReplication_IgnoresLeftoverMetadata(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)

	bucket := "readd-leftover"
	fillBucket(t, e.MainClient, bucket, leftoverObjectCount, 64)

	id, uid := bucketReplicationIDs(bucket)
	metaDB := util.NewRedis(workerConf.Redis, workerConf.Redis.MetaDB)
	t.Cleanup(func() { r.NoError(metaDB.Close()) })

	t.Log("simulate matching versions left by the old replication for half the objects")
	source := meta.Destination{
		Storage: app.EmbeddedMain,
		Bucket:  bucket,
	}
	destination := meta.Destination{
		Storage: app.EmbeddedFirstFollower,
		Bucket:  bucket,
	}

	versionSvc := meta.NewVersionService(metaDB)
	for i := range leftoverObjectCount / 2 {
		obj := dom.Object{
			Bucket: bucket,
			Name:   fmt.Sprintf(bucketObjectNameFormat, i),
		}
		ver, err := versionSvc.IncrementObj(ctx, uid, obj, source)
		r.NoError(err)
		r.NoError(versionSvc.UpdateIfGreater(ctx, uid, obj, destination, ver))
	}

	t.Log("leave a listing cursor near the end and require a fresh migration of the entire bucket")
	listState := store.NewMigrationObjectListStateStore(metaDB)
	cursor := fmt.Sprintf(bucketObjectNameFormat, leftoverObjectCount-leftoverListTail)
	listID := entity.NewMigrationObjectIDFromUniversalReplicationID(uid, bucket, "")
	r.NoError(listState.Set(ctx, listID, cursor))

	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		rep, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && rep.IsInitDone
	}, e.WaitLong, e.RetryShort)
	r.Equal(leftoverObjectCount, countObjs(r, e.F1Client, bucket), "re-added replication must copy all objects")
}
