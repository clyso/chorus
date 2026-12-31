package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/testutil"
)

func Test_ReplicationMiddleware(t *testing.T) {
	features.Set(&features.Config{Tagging: false})
	t.Cleanup(func() { features.Set(nil) })
	replicationStatus := entity.ReplicationStatus{
		CreatedAt: entity.TimeNow(),
		Tagging:   new(true),
	}
	replID := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
		User:        "user",
		FromStorage: "main",
		ToStorage:   "follower",
	})
	payloadWithGeneration := func(generation int64) []byte {
		payload := ObjectSyncPayload{}
		payload.SetReplicationID(replID, generation)
		bytes, err := json.Marshal(payload)
		require.NoError(t, err)
		return bytes
	}
	errHandler := errors.New("handler failed")
	tests := []struct {
		generationErr     error
		handlerErr        error
		name              string
		queue             string
		wantDropped       Queue
		payload           []byte
		maxRetry          *int
		currentGeneration int64
		lastAttempt       bool
		timeout           bool
		wantProcessed     bool
		wantGenerationGet bool
		wantRetry         bool
		wantArchived      bool
		wantTagging       bool
	}{
		{
			name:              "current generation",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
		},
		{
			name:              "deleted replication",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(1),
			currentGeneration: 2,
			wantGenerationGet: true,
		},
		{
			name:              "previous replication with the same id",
			queue:             InitMigrationCopyQueue(replID),
			payload:           payloadWithGeneration(1),
			currentGeneration: 3,
			wantGenerationGet: true,
		},
		{
			name:              "task of deleted replication on last attempt",
			queue:             InitMigrationCopyQueue(replID),
			payload:           payloadWithGeneration(1),
			currentGeneration: 2,
			lastAttempt:       true,
			handlerErr:        errHandler,
			wantGenerationGet: true,
		},
		{
			name:              "legacy task of legacy replication",
			queue:             InitMigrationListQueue(replID),
			payload:           []byte(fmt.Sprintf(`{"ID":%q}`, replID.AsString())),
			currentGeneration: 0,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
		},
		{
			name:              "legacy task of replication created after upgrade",
			queue:             EventMigrationQueue(replID),
			payload:           []byte(fmt.Sprintf(`{"ID":%q}`, replID.AsString())),
			currentGeneration: 1,
			wantGenerationGet: true,
		},
		{
			name:              "not replication queue",
			queue:             string(QueueDiffFix) + ":test",
			payload:           payloadWithGeneration(0),
			currentGeneration: 2,
			wantProcessed:     true,
		},
		{
			name:          "not replication queue, non-retryable error",
			queue:         string(QueueDiffFix) + ":test",
			payload:       payloadWithGeneration(0),
			handlerErr:    fmt.Errorf("%w: %w", errHandler, asynq.SkipRetry),
			wantProcessed: true,
			wantArchived:  true,
		},
		{
			name:          "not replication queue, last attempt",
			queue:         string(QueueDiffFix) + ":test",
			payload:       payloadWithGeneration(0),
			handlerErr:    errHandler,
			lastAttempt:   true,
			wantProcessed: true,
			wantArchived:  true,
		},
		{
			name:              "generation get error",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			generationErr:     errors.New("redis is down"),
			wantGenerationGet: true,
			wantRetry:         true,
		},
		{
			name:              "generation get error on last attempt",
			queue:             InitMigrationListQueue(replID),
			payload:           payloadWithGeneration(2),
			generationErr:     errors.New("redis is down"),
			lastAttempt:       true,
			wantGenerationGet: true,
			wantDropped:       QueueMigrateListObjectsPrefix,
		},
		{
			name:    "unparseable payload",
			queue:   EventMigrationQueue(replID),
			payload: []byte("not json"),
		},
		{
			name:              "handler error",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        errHandler,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantRetry:         true,
		},
		{
			name:              "handler error on last attempt",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        errHandler,
			lastAttempt:       true,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantDropped:       QueueEventsPrefix,
		},
		{
			name:              "handler error on custom max retry",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        errHandler,
			maxRetry:          new(0),
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantDropped:       QueueEventsPrefix,
		},
		{
			name:              "handler error on last attempt with higher custom max retry",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        errHandler,
			lastAttempt:       true,
			maxRetry:          new(5),
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantDropped:       QueueEventsPrefix,
		},
		{
			name:              "non-retryable handler error",
			queue:             InitMigrationCopyQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        fmt.Errorf("%w: %w", errHandler, asynq.SkipRetry),
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantDropped:       QueueMigrateCopyObjectPrefix,
		},
		{
			name:              "rate limit",
			queue:             InitMigrationCopyQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        &dom.ErrRateLimitExceeded{RetryIn: time.Minute},
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantRetry:         true,
		},
		{
			name:              "rate limit on last attempt after failed retries is dropped",
			queue:             InitMigrationCopyQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			handlerErr:        &dom.ErrRateLimitExceeded{RetryIn: time.Minute},
			lastAttempt:       true,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantDropped:       QueueMigrateCopyObjectPrefix,
		},
		{
			name:          "switch queue, last attempt",
			queue:         string(QueueAPI),
			payload:       payloadWithGeneration(2),
			handlerErr:    errHandler,
			lastAttempt:   true,
			wantProcessed: true,
			wantArchived:  true,
		},
		{
			name:          "diff queue, last attempt",
			queue:         string(QueueDiff) + ":test",
			payload:       payloadWithGeneration(2),
			handlerErr:    errHandler,
			lastAttempt:   true,
			wantProcessed: true,
			wantArchived:  true,
		},
		{
			name:              "timeout on last attempt is archived, not counted",
			queue:             InitMigrationCopyQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			lastAttempt:       true,
			timeout:           true,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantArchived:      true,
		},
		{
			name:              "timeout before last attempt is retried",
			queue:             EventMigrationQueue(replID),
			payload:           payloadWithGeneration(2),
			currentGeneration: 2,
			timeout:           true,
			wantProcessed:     true,
			wantGenerationGet: true,
			wantTagging:       true,
			wantRetry:         true,
		},
	}
	type dropped struct {
		id    entity.UniversalReplicationID
		queue Queue
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			client := asynq.NewClientFromRedisClient(c)
			defer client.Close()
			inspector := asynq.NewInspectorFromRedisClient(c)
			defer inspector.Close()

			var mu sync.Mutex
			var requestedIDs []entity.UniversalReplicationID
			var droppedTasks []dropped
			generationAndStatus := func(_ context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error) {
				mu.Lock()
				defer mu.Unlock()
				requestedIDs = append(requestedIDs, id)
				return tt.currentGeneration, replicationStatus, tt.generationErr
			}
			countDropped := func(_ context.Context, id entity.UniversalReplicationID, queue Queue) error {
				mu.Lock()
				defer mu.Unlock()
				droppedTasks = append(droppedTasks, dropped{id: id, queue: queue})
				return nil
			}
			var processed, tagging atomic.Bool
			handler := ReplicationMiddleware(generationAndStatus, countDropped, tt.maxRetry)(func(ctx context.Context, t *asynq.Task, _ Replication) error {
				tagging.Store(features.Tagging(ctx))
				processed.Store(true)
				if tt.timeout {
					<-ctx.Done()
					return ctx.Err()
				}
				return tt.handlerErr
			})
			stop := registerHandler(t, ctx, c, tt.queue, handler.ProcessTask)
			defer stop()

			opts := []asynq.Option{asynq.Queue(tt.queue)}
			if tt.lastAttempt {
				opts = append(opts, asynq.MaxRetry(0))
			}
			if tt.timeout {
				opts = append(opts, asynq.Timeout(time.Second))
			}
			_, err := client.EnqueueContext(ctx, asynq.NewTask(TypeObjectSync, tt.payload), opts...)
			r.NoError(err)

			wantRetry, wantArchived := 0, 0
			if tt.wantRetry {
				wantRetry = 1
			}
			if tt.wantArchived {
				wantArchived = 1
			}
			r.Eventually(func() bool {
				info, err := inspector.GetQueueInfo(tt.queue)
				return err == nil && info.ProcessedTotal == 1 && info.Size == wantRetry+wantArchived && info.Retry == wantRetry && info.Archived == wantArchived
			}, 5*time.Second, 10*time.Millisecond, "task reaches expected state")
			r.Equal(tt.wantProcessed, processed.Load())
			r.Equal(tt.wantTagging, tagging.Load(), "replication options apply only to tasks in replication queues")

			mu.Lock()
			defer mu.Unlock()
			if tt.wantGenerationGet {
				r.Equal([]entity.UniversalReplicationID{replID}, requestedIDs)
			} else {
				r.Empty(requestedIDs)
			}
			if tt.wantDropped != "" {
				r.Equal([]dropped{{id: replID, queue: tt.wantDropped}}, droppedTasks)
			} else {
				r.Empty(droppedTasks, "only failed last attempts of replication tasks are counted")
			}
		})
	}
}

func TestReplicationTaskSSE(t *testing.T) {
	r := require.New(t)
	features.Set(&features.Config{SSE: dom.SSEModeCopy})
	t.Cleanup(func() { features.Set(nil) })
	r.Equal(dom.SSEModeCopy, features.SSE(withFeatures(t.Context(), entity.ReplicationStatus{})))
	for _, mode := range []dom.SSEMode{dom.SSEModeNone, dom.SSEModeAlways} {
		r.Equal(mode, features.SSE(withFeatures(t.Context(), entity.ReplicationStatus{SSE: &mode})))
	}
}

func TestReplicationTaskEncryption(t *testing.T) {
	r := require.New(t)
	features.Set(&features.Config{Versioning: true})
	t.Cleanup(func() { features.Set(nil) })
	ctx := t.Context()
	id := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
		User:        "user",
		FromStorage: "main",
		ToStorage:   "follower",
	})
	task := replicationID{
		ID:         id,
		Generation: 2,
	}
	status := entity.ReplicationStatus{
		CreatedAt: entity.TimeNow(),
		Encryption: &entity.ReplicationEncryption{
			Format: entity.FormatChorusV1,
			Cipher: entity.DefaultCipher,
		},
		Versioning: new(false),
	}
	get := func(context.Context, entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error) {
		return task.Generation, status, nil
	}
	var seen *entity.ReplicationEncryption
	next := func(ctx context.Context, _ *asynq.Task, repl Replication) error {
		r.Equal(id, repl.ID)
		r.Equal(task.Generation, repl.Generation)
		r.Empty(xctx.GetReplicationGenerations(ctx), "dispatch must preserve the caller's replication metadata")
		if repl.Encryption.KeyReference == "unknown" {
			return dom.ErrInvalidArg
		}
		seen = repl.Encryption
		return nil
	}
	run := func(encoded *asynq.Task, err error) error {
		r.NoError(err)
		seen = nil
		return processReplicationTask(ctx, encoded, task, QueueEventsPrefix, get, next)
	}

	object := dom.Object{
		Bucket: "photos",
		Name:   "trips/lake.jpg",
	}
	put := ObjectSyncPayload{
		replicationID: task,
		Object:        object,
	}
	remove := ObjectSyncPayload{
		replicationID: task,
		Object:        object,
		Deleted:       true,
	}
	r.NoError(run(objectSync.Encode(ctx, put)))
	r.Equal(status.Encryption, seen)
	r.NoError(run(objectSync.Encode(ctx, remove)))
	r.Equal(status.Encryption, seen, "a live encrypting replication propagates deletes")

	t.Log("A backup saves name-based rules for the restore instead of applying them to hidden names")
	status.Mode = entity.ModeBackup
	status.Lifecycle = new(true)
	status.Encryption.ObfuscateNames = true
	r.NoError(run(objectSync.Encode(ctx, put)))
	r.Equal(status.Encryption, seen)
	status.Mode = entity.ModeRestore
	r.NoError(run(objectSync.Encode(ctx, put)))
	r.Nil(seen, "events during restore must be ignored before opening a key")
	status.Lifecycle = nil
	status.Mode = entity.ModeMigration
	status.Encryption.ObfuscateNames = false

	t.Log("A stale task must not reach the encryption handler")
	status.Encryption.KeyReference = "unknown"
	stale := put
	stale.Generation--
	encoded, err := objectSync.Encode(ctx, stale)
	r.NoError(err)
	r.NoError(processReplicationTask(ctx, encoded, stale.replicationID, QueueEventsPrefix, get, next))

	status.Encryption = &entity.ReplicationEncryption{
		Format:  entity.FormatAuto,
		Decrypt: true,
	}
	r.NoError(run(migrateObjCopy.Encode(ctx, MigrateObjCopyPayload{
		replicationID: task,
		Bucket:        object.Bucket,
		Obj:           ObjPayload{Name: object.Name},
	})))
	r.Equal(status.Encryption, seen)

	t.Log("Recovery ignores deletes and disabled metadata even without access to the key")
	status.Encryption.KeyReference = "unknown"
	r.NoError(run(objectSync.Encode(ctx, remove)))
	r.NoError(run(bucketDelete.Encode(ctx, BucketDeletePayload{
		replicationID: task,
		Bucket:        object.Bucket,
	})))
	previous := object
	previous.Version = "old"
	tags := ObjSyncTagsPayload{
		replicationID: task,
		Object:        previous,
	}
	acl := ObjSyncACLPayload{
		replicationID: task,
		Object:        previous,
	}
	r.NoError(run(objSyncTags.Encode(ctx, tags)))
	r.NoError(run(objSyncACL.Encode(ctx, acl)))
	r.NoError(run(bucketSyncTags.Encode(ctx, BucketSyncTagsPayload{
		replicationID: task,
		Bucket:        object.Bucket,
	})))
	r.NoError(run(bucketSyncACL.Encode(ctx, BucketSyncACLPayload{
		replicationID: task,
		Bucket:        object.Bucket,
	})))

	status.Encryption.KeyReference = ""
	status.Tagging = new(true)
	status.ACL = new(true)
	r.ErrorIs(run(objectSync.Encode(ctx, ObjectSyncPayload{
		replicationID: task,
		Object:        previous,
	})), asynq.SkipRetry)
	r.ErrorIs(run(objSyncTags.Encode(ctx, tags)), asynq.SkipRetry)
	r.ErrorIs(run(objSyncACL.Encode(ctx, acl)), asynq.SkipRetry)
	r.ErrorIs(run(listObjectVersions.Encode(ctx, ListObjectVersionsPayload{
		replicationID: task,
		Bucket:        object.Bucket,
	})), asynq.SkipRetry)
	r.ErrorIs(run(migrateVersionedObject.Encode(ctx, MigrateVersionedObjectPayload{
		replicationID: task,
		Bucket:        object.Bucket,
	})), asynq.SkipRetry)

	status.Versioning = nil
	r.ErrorIs(run(bucketCreate.Encode(ctx, BucketCreatePayload{
		replicationID: task,
		Bucket:        object.Bucket,
	})), asynq.SkipRetry)
	status.Versioning = new(false)
	status.Encryption = &entity.ReplicationEncryption{
		Format:         entity.FormatChorusV1,
		KeyReference:   "unknown",
		ObfuscateNames: true,
	}
	status.Policy = new(true)
	r.ErrorIs(run(objectSync.Encode(ctx, put)), asynq.SkipRetry)
	status.Policy = new(false)
	r.ErrorIs(run(objectSync.Encode(ctx, put)), dom.ErrInvalidArg)
	status = entity.ReplicationStatus{}
	r.ErrorIs(run(objectSync.Encode(ctx, put)), dom.ErrPolicy)
	r.Nil(seen)
}
