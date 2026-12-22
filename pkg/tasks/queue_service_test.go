package tasks

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	diffFixBucket     = "multiple"
	diffTaskLocations = "east:multiple:main:multiple:west:multiple"
	diffFixReport     = `{"Locations":[{"Storage":"east","Bucket":"multiple"},{"Storage":"main","Bucket":"multiple"},{"Storage":"west","Bucket":"multiple"}]}` + "\n"
	diffFixUser       = "admin"
	diffFixObject     = "photo.jpg"
	diffOtherObject   = "other.jpg"
	diffTaskTimeout   = 5 * time.Second
	diffTaskPoll      = 10 * time.Millisecond
	cancelChannel     = "asynq:cancel"
)

func Test_queueService_UnprocessedCount(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	client := asynq.NewClientFromRedisClient(c)
	t.Cleanup(func() {
		client.Close()
		inspector.Close()
	})
	qs := NewQueueService(client, inspector)

	r := require.New(t)
	queueName := "test-queue-is-empty"

	// validate arguments
	_, err := qs.UnprocessedCount(ctx, false)
	r.ErrorIs(err, dom.ErrInvalidArg, "expected error for empty queue name")

	// check non-existing queue
	_, err = qs.UnprocessedCount(ctx, false, queueName)
	r.ErrorIs(err, dom.ErrNotFound, "expected error for non-existing queue")

	// check non-existing queue with ignoreNotFound
	count, err := qs.UnprocessedCount(ctx, true, queueName)
	r.NoError(err, "expected no error for non-existing queue with ignoreNotFound")
	r.Zero(count, "expected count to be zero for non-existing queue with ignoreNotFound")

	// create queue
	_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queueName))
	r.NoError(err, "failed to enqueue task to create queue")

	// check count of unprocessed tasks
	count, err = qs.UnprocessedCount(ctx, false, queueName)
	r.NoError(err, "failed to check if queue is empty")
	r.Equal(1, count, "expected queue to have 1 unprocessed task")
	count, err = qs.UnprocessedCount(ctx, true, queueName)
	r.NoError(err, "failed to check if queue is empty")
	r.Equal(1, count, "expected queue to have 1 unprocessed task")

	// dequeue all tasks
	archieved, err := inspector.DeleteAllPendingTasks(queueName)
	r.NoError(err, "failed to archive all pending tasks")
	r.Equal(1, archieved, "expected to archive 1 task")

	// check if queue is empty again
	count, err = qs.UnprocessedCount(ctx, false, queueName)
	r.NoError(err, "failed to check if queue is empty")
	r.Zero(count, "expected queue to be empty after archiving tasks")
	count, err = qs.UnprocessedCount(ctx, true, queueName)
	r.NoError(err, "failed to check if queue is empty")
	r.Zero(count, "expected queue to be empty after archiving tasks")

	t.Run("multiple queues", func(t *testing.T) {
		c.FlushAll(ctx)
		r := require.New(t)
		q1, q2 := "test-queue-1", "test-queue-2"
		queues := []string{q1, q2}

		// both queues do not exist
		_, err := qs.UnprocessedCount(ctx, false, queues...)
		r.ErrorIs(err, dom.ErrNotFound, "expected error for non-existing queues")
		count, err := qs.UnprocessedCount(ctx, true, queues...)
		r.NoError(err, "expected no error for non-existing queues with ignoreNotFound")
		r.Zero(count, "expected count to be zero for non-existing queues with ignoreNotFound")

		// create first queue
		_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task-1", nil), asynq.Queue(q1))
		r.NoError(err, "failed to enqueue task to create first queue")

		// check count of unprocessed tasks in first queue
		count, err = qs.UnprocessedCount(ctx, false, q1)
		r.NoError(err, "failed to check if first queue is empty")
		r.Equal(1, count, "expected first queue to have 1 unprocessed task")

		// check count of unprocessed tasks in second queue
		count, err = qs.UnprocessedCount(ctx, false, q2)
		r.ErrorIs(err, dom.ErrNotFound, "expected error for non-existing second queue")

		// check count of unprocessed tasks in both queues
		count, err = qs.UnprocessedCount(ctx, false, queues...)
		r.ErrorIs(err, dom.ErrNotFound, "expected error for non-existing second queue in multiple queues check")

		// check count of unprocessed tasks in both queues with ignoreNotFound
		count, err = qs.UnprocessedCount(ctx, true, queues...)
		r.NoError(err, "expected no error for multiple queues with ignoreNotFound")
		r.Equal(1, count, "expected count to be 1 for first queue and 0 for second queue with ignoreNotFound")

		// create second queue
		_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task-2", nil), asynq.Queue(q2))
		r.NoError(err, "failed to enqueue task to create second queue")

		// check count of unprocessed tasks in both queues again
		count, err = qs.UnprocessedCount(ctx, false, queues...)
		r.NoError(err, "failed to check if both queues are empty")
		r.Equal(2, count, "expected both queues to have 2 unprocessed tasks")
		count, err = qs.UnprocessedCount(ctx, true, queues...)
		r.NoError(err, "failed to check if both queues are empty with ignoreNotFound")
		r.Equal(2, count, "expected both queues to have 2 unprocessed tasks with ignoreNotFound")
	})
}

func Test_queueService_RetriedTasksCountAsUnprocessed(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)

	r := require.New(t)
	queueName := "test-queue-is-empty-with-retry"

	// create queue
	_, err := client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queueName))
	r.NoError(err, "failed to enqueue task to create queue")

	//register a handler to return a retryable error
	stop := registerHandler(t, ctx, c, queueName, func(ctx context.Context, t *asynq.Task) error {
		return dom.ErrNotFound
	})

	r.Eventually(func() bool {
		info, err := inspector.GetQueueInfo(queueName)
		if err != nil {
			return false
		}
		return info.Retry > 0
	}, time.Second, 100*time.Millisecond, "expected task to be retried")
	stop()

	// check if queue is empty
	count, err := qs.UnprocessedCount(ctx, false, queueName)
	r.NoError(err, "failed to check if queue is empty")
	r.Equal(1, count, "expected queue to have 1 unprocessed task")

	// dequeue all retry tasks
	archieved, err := inspector.DeleteAllRetryTasks(queueName)
	r.NoError(err, "failed to archive all pending tasks")
	r.Equal(1, archieved, "expected to archive 1 task")

	// check if queue is empty again
	count, err = qs.UnprocessedCount(ctx, false, queueName)
	r.NoError(err, "failed to check if queue is empty after archiving tasks")
	r.Zero(count, "expected queue to be empty after archiving tasks")
}

func registerHandler(t *testing.T, ctx context.Context, redisClient redis.UniversalClient, queue string, handler asynq.HandlerFunc) func() {
	t.Helper()
	srv := asynq.NewServerFromRedisClient(redisClient, asynq.Config{
		Concurrency: 1,
		BaseContext: func() context.Context {
			return ctx
		},
		IsFailure: func(err error) bool {
			return !errors.Is(err, dom.ErrNotFound)
		},
		Queues: map[string]int{
			queue: 1,
		},
		ShutdownTimeout: time.Microsecond,
	})
	err := srv.Start(handler)
	if err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	return srv.Shutdown
}

func Test_queueService_PauseResume(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)

	r := require.New(t)
	queueName := "test-queue-pause-resume"

	// queue not found
	_, err := qs.IsPaused(ctx, queueName)
	r.ErrorIs(err, dom.ErrNotFound, "expected error for non-existing queue")

	// create queue
	_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queueName))
	r.NoError(err, "failed to enqueue task to create queue")

	// check if queue is paused
	paused, err := qs.IsPaused(ctx, queueName)
	r.NoError(err, "failed to check if queue is paused")
	r.False(paused, "expected queue to be not paused")

	// resume non-paused queue
	err = qs.Resume(ctx, queueName)
	r.NoError(err, "expected no error when resuming non-paused queue")
	// still not paused
	paused, err = qs.IsPaused(ctx, queueName)
	r.NoError(err, "failed to check if queue is paused after resuming")
	r.False(paused, "expected queue to be not paused after resuming")

	// pause queue
	err = qs.Pause(ctx, queueName)
	r.NoError(err, "failed to pause queue")
	// check if queue is paused
	paused, err = qs.IsPaused(ctx, queueName)
	r.NoError(err, "failed to check if queue is paused after pausing")
	r.True(paused, "expected queue to be paused after pausing")

	// pause already paused queue
	err = qs.Pause(ctx, queueName)
	r.NoError(err, "expected no error when pausing already paused queue")
	// check if queue is still paused
	paused, err = qs.IsPaused(ctx, queueName)
	r.NoError(err, "failed to check if queue is paused after pausing again")
	r.True(paused, "expected queue to be still paused after pausing again")

	// resume paused queue
	err = qs.Resume(ctx, queueName)
	r.NoError(err, "failed to resume queue")
	// check if queue is resumed
	paused, err = qs.IsPaused(ctx, queueName)
	r.NoError(err, "failed to check if queue is paused after resuming")
	r.False(paused, "expected queue to be not paused after resuming")
}

func Test_queueService_Stats(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)

	r := require.New(t)
	queueName := "test-queue-stats"

	// queue not found
	_, err := qs.Stats(ctx, queueName)
	r.ErrorIs(err, dom.ErrNotFound, "expected error for non-existing queue")

	// create queue
	_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queueName))
	r.NoError(err, "failed to enqueue task to create queue")

	// check stats of unprocessed tasks
	stats, err := qs.Stats(ctx, queueName)
	r.NoError(err, "failed to get stats for queue")

	count, err := qs.UnprocessedCount(ctx, false, queueName)
	r.NoError(err, "failed to check unprocessed count for queue")
	r.Equal(1, count, "expected queue to have 1 unprocessed task")

	paused, err := qs.IsPaused(ctx, queueName)
	r.NoError(err, "failed to check if queue is paused")
	r.False(paused, "expected queue to be not paused")

	// check stats unproccessed and paused match
	r.Equal(count, stats.Unprocessed, "expected stats unprocessed count to match")
	r.Equal(paused, stats.Paused, "expected stats paused to match")
	r.NotZero(stats.Latency, "expected stats latency to be non-zero")

	// pause queue
	err = qs.Pause(ctx, queueName)
	r.NoError(err, "failed to pause queue")

	// check stats after pausing
	stats, err = qs.Stats(ctx, queueName)
	r.NoError(err, "failed to get stats for queue after pausing")
	r.True(stats.Paused, "expected queue to be paused after pausing")
	r.Equal(1, stats.Unprocessed, "expected stats unprocessed count to match after pausing")
	r.NotZero(stats.Latency, "expected stats latency to be non-zero after pausing")

	// compare with inspector info
	info, err := inspector.GetQueueInfo(queueName)
	r.NoError(err, "failed to get queue info from inspector")
	r.Equal(info.ProcessedTotal, stats.ProcessedTotal, "expected stats processed total to match inspector info")
	r.Equal(info.MemoryUsage, stats.MemoryUsage, "expected stats memory usage to match inspector info")
}

func Test_queueService_Enqueue(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)

	r := require.New(t)

	err := qs.EnqueueTask(ctx, entity.UniversalReplicationID{})
	r.ErrorIs(err, dom.ErrNotImplemented, "expected error for unsupported payload type")

	payload := BucketCreatePayload{
		replicationID: replicationID{},
		Bucket:        "",
		Location:      "",
	}
	err = qs.EnqueueTask(ctx, payload)
	r.ErrorIs(err, dom.ErrInternal, "expected error when replication ID is not set")
	err = qs.EnqueueTask(ctx, &payload)
	r.ErrorIs(err, dom.ErrInternal, "expected error when replication ID is not set")

	payload.SetReplicationID(entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
		User:        "u",
		FromStorage: "fs",
		FromBucket:  "fb",
		ToStorage:   "ts",
		ToBucket:    "tb",
	}), 0)
	err = qs.EnqueueTask(ctx, payload)
	r.NoError(err, "expected no error when replication ID is set")
	err = qs.EnqueueTask(ctx, &payload)
	r.NoError(err, "expected no error when replication ID is set")
}

func Test_queueService_SwiftObjectMigrationTaskIDs(t *testing.T) {
	r := require.New(t)
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	qs := NewQueueService(asynq.NewClientFromRedisClient(client), inspector)

	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("tenant:alice", "main", "east"))
	payload := func(container, object string) SwiftObjectMigrationPayload {
		p := SwiftObjectMigrationPayload{
			Bucket:  container,
			ObjName: object,
		}
		p.SetReplicationID(id, 1)
		return p
	}
	want := map[string]SwiftObjectMigrationPayload{
		"mgr:sw:o:tenant%3Aalice:main:east:foo:bar%3Abaz":   payload("foo", "bar:baz"),
		"mgr:sw:o:tenant%3Aalice:main:east:foo%3Abar:baz":   payload("foo:bar", "baz"),
		"mgr:sw:o:tenant%3Aalice:main:east:foo:bar%253Abaz": payload("foo", "bar%3Abaz"),
		"mgr:sw:o:tenant%3Aalice:main:east:foo%253Abar:baz": payload("foo%3Abar", "baz"),
	}

	t.Log("retrying each Swift object while all copies are still pending")
	for _, p := range want {
		for range 2 {
			r.NoError(qs.EnqueueTask(t.Context(), p))
		}
	}

	pending, err := inspector.ListPendingTasks("migr_copy_obj:tenant%3Aalice:main:east")
	r.NoError(err)
	r.Len(pending, len(want))
	got := make(map[string]SwiftObjectMigrationPayload, len(pending))
	for _, task := range pending {
		r.Equal(TypeSwiftObjectMigration, task.Type)
		var p SwiftObjectMigrationPayload
		r.NoError(json.Unmarshal(task.Payload, &p))
		got[task.ID] = p
	}
	r.Equal(want, got)
}

func Test_queueService_DiffFixDestinations(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	redisClient := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(redisClient)
	qs := NewQueueService(asynq.NewClientFromRedisClient(redisClient), inspector)

	id := entity.NewDiffID(
		entity.NewDiffLocation("east", diffFixBucket),
		entity.NewDiffLocation("main", diffFixBucket),
		entity.NewDiffLocation("west", diffFixBucket),
	)
	collect := DiffFixCollectObjectsPayload{
		DiffID:      id,
		StorageType: dom.S3,
		User:        diffFixUser,
		SourceIndex: 1,
	}

	t.Log("retrying the collector while it is still pending")
	for range 2 {
		r.NoError(qs.EnqueueTask(ctx, collect))
	}

	t.Log("queueing both stages for east and west, then retrying east")
	targets := []int{
		0,
		2,
		0,
	}
	for _, target := range targets {
		remove := DiffFixRemoveObjectsPayload{
			StorageType: collect.StorageType,
			User:        collect.User,
			DiffID:      collect.DiffID,
			SourceIndex: collect.SourceIndex,
			RemoveIndex: target,
		}
		r.NoError(qs.EnqueueTask(ctx, remove))
		r.NoError(qs.EnqueueTask(ctx, DiffFixEnsureObjectsRemovedPayload(remove)))
	}

	pending, err := inspector.ListPendingTasks(DiffFixQueue(id))
	r.NoError(err)

	var collectors []string
	removals := make(map[string]int)
	verifications := make(map[string]int)
	for _, task := range pending {
		switch task.Type {
		case TypeDiffFixCollectObjects:
			var payload DiffFixCollectObjectsPayload
			r.NoError(json.Unmarshal(task.Payload, &payload))
			r.Equal(collect, payload)
			collectors = append(collectors, task.ID)
		case TypeDiffFixRemoveObjects:
			var payload DiffFixRemoveObjectsPayload
			r.NoError(json.Unmarshal(task.Payload, &payload))
			r.Equal(collect.Locations, payload.Locations)
			r.Equal(collect.SourceIndex, payload.SourceIndex)
			removals[task.ID] = payload.RemoveIndex
		case TypeDiffFixEnsureRemove:
			var payload DiffFixEnsureObjectsRemovedPayload
			r.NoError(json.Unmarshal(task.Payload, &payload))
			r.Equal(collect.Locations, payload.Locations)
			r.Equal(collect.SourceIndex, payload.SourceIndex)
			verifications[task.ID] = payload.RemoveIndex
		default:
			t.Fatalf("unexpected repair task %q", task.Type)
		}
	}

	r.Equal([]string{"diff:fixcollect:east:multiple:main:multiple:west:multiple"}, collectors)
	r.Equal(map[string]int{
		"diff:fixremove:east:multiple:main:multiple:west:multiple:0": 0,
		"diff:fixremove:east:multiple:main:multiple:west:multiple:2": 2,
	}, removals)
	r.Equal(map[string]int{
		"diff:fixensure:east:multiple:main:multiple:west:multiple:0": 0,
		"diff:fixensure:east:multiple:main:multiple:west:multiple:2": 2,
	}, verifications)
}

func Test_queueService_DiffTaskIDs(t *testing.T) {
	r := require.New(t)
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	qs := NewQueueService(asynq.NewClientFromRedisClient(client), inspector)

	id := entity.NewDiffID(
		entity.NewDiffLocation("west", diffFixBucket),
		entity.NewDiffLocation("main", diffFixBucket),
		entity.NewDiffLocation("east", diffFixBucket),
	)
	queueID := base64.StdEncoding.EncodeToString([]byte(diffFixReport))
	checkQueue := "diff:" + queueID
	fixQueue := "diff_fix:" + queueID
	r.Equal(checkQueue, DiffQueue(id))
	r.Equal(fixQueue, DiffFixQueue(id))

	t.Log("submitting each task twice while the first attempt is pending")
	requirePendingDiffTask(t, qs, checkQueue, TypeDiff, "diff:check:"+diffTaskLocations, DiffPayload{
		DiffID: id,
		User:   diffFixUser,
	})
	requirePendingDiffTask(t, qs, checkQueue, TypeDiffListObjects, "diff:lo:"+diffTaskLocations+":1:", DiffListObjectsPayload{
		DiffID: id,
		User:   diffFixUser,
		Index:  1,
	})
	requirePendingDiffTask(t, qs, checkQueue, TypeDiffListVersions, "diff:lv:"+diffTaskLocations+":1:photo.jpg", DiffListVersionsPayload{
		DiffID: id,
		User:   diffFixUser,
		Index:  1,
		Prefix: diffFixObject,
	})

	repair := DiffFixCopyPayload{
		DiffID:           id,
		User:             diffFixUser,
		SourceIndex:      1,
		DestinationIndex: 0,
		Object:           diffFixObject,
	}
	west := repair
	west.DestinationIndex = 2
	fromWest := repair
	fromWest.SourceIndex = 2

	requirePendingDiffTask(t, qs, fixQueue, TypeDiffFixCopyS3, "diff:fixcopys3:"+diffTaskLocations+":1:0:photo.jpg", DiffFixS3CopyPayload(repair))
	requirePendingDiffTask(t, qs, fixQueue, TypeDiffFixCopyS3, "diff:fixcopys3:"+diffTaskLocations+":1:2:photo.jpg", DiffFixS3CopyPayload(west))
	requirePendingDiffTask(t, qs, fixQueue, TypeDiffFixCopyS3, "diff:fixcopys3:"+diffTaskLocations+":2:0:photo.jpg", DiffFixS3CopyPayload(fromWest))
	requirePendingDiffTask(t, qs, fixQueue, TypeDiffFixCopySwift, "diff:fixcopyswift:"+diffTaskLocations+":1:0:photo.jpg", DiffFixSwiftCopyPayload(repair))
	requirePendingDiffTask(t, qs, fixQueue, TypeDiffFixS3ListVersions, "diff:fixlistversionss3:"+diffTaskLocations+":1:0:photo.jpg", DiffFixS3ListVersionsPayload(repair))
	requirePendingDiffTask(t, qs, fixQueue, TypeDiffFixS3CopyVersions, "diff:fixcopyversionss3:"+diffTaskLocations+":1:0:photo.jpg", DiffFixS3CopyVersionsPayload(repair))

	checks, err := inspector.ListPendingTasks(checkQueue)
	r.NoError(err)
	r.Len(checks, 3)
	repairs, err := inspector.ListPendingTasks(fixQueue)
	r.NoError(err)
	r.Len(repairs, 6)
}

func requirePendingDiffTask[T TaskPayload](t *testing.T, qs *queueService, queue, taskType, id string, payload T) {
	t.Helper()
	r := require.New(t)
	for range 2 {
		r.NoError(qs.EnqueueTask(t.Context(), payload))
	}

	task, err := qs.inspector.GetTaskInfo(queue, id)
	r.NoError(err)
	r.Equal(taskType, task.Type)

	want, err := json.Marshal(payload)
	r.NoError(err)
	r.JSONEq(string(want), string(task.Payload))
}

func Test_queueService_DiffTaskEscaping(t *testing.T) {
	r := require.New(t)
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	qs := NewQueueService(asynq.NewClientFromRedisClient(client), inspector)

	id := entity.NewDiffID(
		entity.NewDiffLocation("main", "backup:photos"),
		entity.NewDiffLocation("main", "origin%3Aphotos"),
	)
	queue := DiffFixQueue(id)
	p := DiffFixSwiftCopyPayload{
		DiffID:           id,
		User:             diffFixUser,
		SourceIndex:      1,
		DestinationIndex: 0,
		Object:           "a:b",
	}
	requirePendingDiffTask(t, qs, queue, TypeDiffFixCopySwift, "diff:fixcopyswift:main:backup%3Aphotos:main:origin%253Aphotos:1:0:a%3Ab", p)

	p.Object = "a%3Ab"
	requirePendingDiffTask(t, qs, queue, TypeDiffFixCopySwift, "diff:fixcopyswift:main:backup%3Aphotos:main:origin%253Aphotos:1:0:a%253Ab", p)

	pending, err := inspector.ListPendingTasks(queue)
	r.NoError(err)
	r.Len(pending, 2)
}

func Test_queueService_StopIsolatesQueues(t *testing.T) {
	east := entity.NewDiffLocation("east", "backup")
	main := entity.NewDiffLocation("main", "origin")
	west := entity.NewDiffLocation("west", "archive")
	pair := entity.NewDiffID(east, main)
	triple := entity.NewDiffID(east, main, west)
	firstQueue := DiffFixQueue(pair)
	secondQueue := DiffFixQueue(triple)

	first := DiffFixS3CopyPayload{
		DiffID:           pair,
		User:             diffFixUser,
		Object:           diffFixObject,
		SourceIndex:      1,
		DestinationIndex: 0,
	}
	second := first
	second.DiffID = triple

	t.Run("overlapping repairs", func(t *testing.T) {
		requireIsolatedStop(t, firstQueue, secondQueue, first, second)
	})
	t.Run("different object", func(t *testing.T) {
		other := second
		other.Object = diffOtherObject
		requireIsolatedStop(t, firstQueue, secondQueue, first, other)
	})

	policy := entity.NewBucketReplicationPolicy(diffFixUser, main.Storage, main.Bucket, east.Storage, east.Bucket)
	id := entity.UniversalFromBucketReplication(policy)
	migration := MigrateVersionedObjectPayload{
		Bucket: main.Bucket,
		Prefix: diffFixObject,
	}
	migration.SetReplicationID(id, 1)
	repair := DiffFixS3CopyVersionsPayload(first)

	t.Run("versioned repair and migration", func(t *testing.T) {
		requireIsolatedStop(t, firstQueue, InitMigrationCopyQueue(id), repair, migration)
	})
	t.Run("overlapping versioned repairs", func(t *testing.T) {
		other := DiffFixS3CopyVersionsPayload(second)
		requireIsolatedStop(t, firstQueue, secondQueue, repair, other)
	})

	t.Run("version listing with colons in the object name", func(t *testing.T) {
		a := entity.NewDiffLocation("0", "aaa")
		b := entity.NewDiffLocation("0", "bbb")
		c := entity.NewDiffLocation("0", "ccc")
		short := DiffListVersionsPayload{
			DiffID: entity.NewDiffID(a, b),
			Prefix: "ccc:0:" + diffFixObject,
		}
		long := DiffListVersionsPayload{
			DiffID: entity.NewDiffID(a, b, c),
			Prefix: diffFixObject,
		}
		requireIsolatedStop(t, DiffQueue(short.DiffID), DiffQueue(long.DiffID), short, long)
	})
}

func requireIsolatedStop[A, B TaskPayload](t *testing.T, stoppedQueue, runningQueue string, stoppedTask A, runningTask B) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	qs := NewQueueService(asynq.NewClientFromRedisClient(client), inspector)

	r.NoError(qs.EnqueueTask(ctx, stoppedTask))
	r.NoError(qs.EnqueueTask(ctx, runningTask))

	finish, release := context.WithCancel(ctx)
	defer release()
	start := func(queue string) <-chan context.Context {
		started := make(chan context.Context, 1)
		stop := registerHandler(t, ctx, client, queue, func(taskCtx context.Context, _ *asynq.Task) error {
			started <- taskCtx
			select {
			case <-taskCtx.Done():
				return taskCtx.Err()
			case <-finish.Done():
				return nil
			}
		})
		t.Cleanup(stop)
		return started
	}

	stopped := start(stoppedQueue)
	running := start(runningQueue)
	r.Eventually(func() bool {
		counts, err := client.PubSubNumSub(ctx, cancelChannel).Result()
		return err == nil && counts[cancelChannel] == 2 && len(stopped) == 1 && len(running) == 1
	}, diffTaskTimeout, diffTaskPoll, "both handlers must be active and subscribed before stopping either queue")

	first := <-stopped
	second := <-running
	r.NoError(first.Err())
	r.NoError(second.Err())

	firstID, ok := asynq.GetTaskID(first)
	r.True(ok)
	secondID, ok := asynq.GetTaskID(second)
	r.True(ok)

	r.NoError(qs.Stop(ctx, stoppedQueue))
	r.NoError(qs.Purge(ctx, stoppedQueue))

	r.ErrorIs(first.Err(), context.Canceled)
	r.NoError(second.Err(), "stopping %s interrupted the other queue's %s", firstID, secondID)
	r.NotEqual(firstID, secondID)
	active, err := inspector.ListActiveTasks(runningQueue)
	r.NoError(err)
	r.Len(active, 1)
	r.Equal(secondID, active[0].ID)

	release()
	r.Eventually(func() bool {
		stats, err := qs.Stats(ctx, runningQueue)
		return err == nil && stats.ProcessedTotal == 1 && stats.FailedTotal == 0 && stats.Unprocessed == 0
	}, diffTaskTimeout, diffTaskPoll, "the other task must complete on its first attempt")
}

func Test_queueService_StopPurge(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)

	r := require.New(t)
	queueName, missingQueue := "test-queue-stop", "test-queue-stop-missing"

	_, err := client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queueName))
	r.NoError(err)
	_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queueName))
	r.NoError(err)

	started := make(chan struct{}, 2)
	canceled := make(chan struct{}, 2)
	stop := registerHandler(t, ctx, c, queueName, func(ctx context.Context, t *asynq.Task) error {
		started <- struct{}{}
		<-ctx.Done()
		canceled <- struct{}{}
		return ctx.Err()
	})
	defer stop()
	<-started

	r.NoError(qs.Stop(ctx, queueName, missingQueue))
	r.Eventually(func() bool { return len(canceled) == 1 }, time.Second, 10*time.Millisecond, "active task is canceled")
	info, err := inspector.GetQueueInfo(queueName)
	r.NoError(err)
	r.Zero(info.Active, "no active tasks after stop")
	r.True(info.Paused, "stopped queue stays paused")
	r.Equal(2, info.Size, "stop keeps tasks in queue")
	r.Never(func() bool { return len(started) != 0 }, 200*time.Millisecond, 20*time.Millisecond, "stopped queue does not start tasks")

	r.NoError(qs.Purge(ctx, queueName, missingQueue))
	queues, err := inspector.Queues()
	r.NoError(err)
	r.NotContains(queues, queueName, "purge removes queue")

	_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(missingQueue))
	r.NoError(err)
	paused, err := qs.IsPaused(ctx, missingQueue)
	r.NoError(err)
	r.False(paused, "queue created after purge is not paused")
}

func Test_queueService_RemoveTasks(t *testing.T) {
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)
	r := require.New(t)
	const queue = "test-queue-remove"

	active, err := qs.RemoveTasks(ctx, queue)
	r.NoError(err, "missing queue has no tasks to remove")
	r.Zero(active)

	enqueue := func(id string, opts ...asynq.Option) {
		t.Helper()
		_, err := client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), append(opts, asynq.Queue(queue), asynq.TaskID(id))...)
		r.NoError(err)
	}
	enqueue("retry")
	enqueue("active")
	started := make(chan struct{}, 10)
	stop := registerHandler(t, ctx, c, queue, func(ctx context.Context, t *asynq.Task) error {
		if id, _ := asynq.GetTaskID(ctx); id == "retry" {
			return errors.New("failed")
		}
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	defer stop()
	<-started
	enqueue("pending")
	enqueue("scheduled", asynq.ProcessIn(time.Hour))
	enqueue("archived", asynq.ProcessIn(time.Hour))
	r.NoError(inspector.ArchiveTask(queue, "archived"))
	info, err := inspector.GetQueueInfo(queue)
	r.NoError(err)
	r.Equal(1, info.Active)
	r.Equal(1, info.Pending)
	r.Equal(1, info.Scheduled)
	r.Equal(1, info.Retry)
	r.Equal(1, info.Archived)

	active, err = qs.RemoveTasks(ctx, queue)
	r.NoError(err)
	r.Zero(active, "canceled task is no longer active")
	info, err = inspector.GetQueueInfo(queue)
	r.NoError(err)
	r.Zero(info.Size, "all tasks are removed, including the canceled one returned for retry")
	r.False(info.Paused, "queue is not paused")

	for _, id := range []string{"active", "pending", "scheduled", "retry", "archived"} {
		_, err = client.EnqueueContext(ctx, asynq.NewTask("test-task", nil), asynq.Queue(queue), asynq.TaskID(id), asynq.ProcessIn(time.Hour))
		r.NoError(err, "ID of removed task %s can be reused", id)
	}
}

func Test_ReplicationScheduleTask_Enqueue(t *testing.T) {
	r := require.New(t)
	c := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(c)
	defer inspector.Close()
	client := asynq.NewClientFromRedisClient(c)
	defer client.Close()
	qs := NewQueueService(client, inspector)
	r.NoError(qs.EnqueueTask(t.Context(), ReplicationSchedulePayload{}))
	r.NoError(qs.EnqueueTask(t.Context(), ReplicationSchedulePayload{}), "every worker enqueues the task")
	pending, err := inspector.ListPendingTasks(string(QueueAPI))
	r.NoError(err)
	r.Len(pending, 1)
	r.Equal(math.MaxInt32, pending[0].MaxRetry, "retries must not run out: asynq would archive the task")
}
