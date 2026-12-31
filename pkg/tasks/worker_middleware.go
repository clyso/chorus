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

package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
)

// Replication is the policy snapshot for one running task. The payload
// carries the ID and generation. The Worker reads the settings at dispatch.
type Replication struct {
	Encryption *entity.ReplicationEncryption
	ID         entity.UniversalReplicationID
	Generation int64
	Mode       entity.ReplicationMode
}

type ReplicationHandler func(context.Context, *asynq.Task, Replication) error

// ReplicationMiddleware skips stale tasks and counts failed last attempts.
// Only replication queues carry policy generations.
// Events are dropped while the replication is in restore mode.
func ReplicationMiddleware(
	generationAndStatus func(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error),
	countDropped func(ctx context.Context, id entity.UniversalReplicationID, queue Queue) error,
	maxRetry *int,
) func(ReplicationHandler) asynq.HandlerFunc {
	return func(next ReplicationHandler) asynq.HandlerFunc {
		return func(ctx context.Context, t *asynq.Task) error {
			queueName, _ := asynq.GetQueueName(ctx)
			queue, ok := replicationQueuePrefix(queueName)
			if !ok {
				return next(ctx, t, Replication{})
			}
			var task replicationID
			if err := json.Unmarshal(t.Payload(), &task); err != nil {
				return fmt.Errorf("unable to unmarshal replication task payload: %w: %w", err, asynq.RevokeTask)
			}
			err := processReplicationTask(ctx, t, task, queue, generationAndStatus, next)
			if err == nil || !isLastAttempt(ctx, err, maxRetry) {
				return err
			}
			if ctx.Err() != nil {
				// asynq handles a cancelled or timed out task without its result: it retries or archives it
				return err
			}
			if countErr := countDropped(ctx, task.ID, queue); countErr != nil {
				zerolog.Ctx(ctx).Warn().Err(countErr).Msg("unable to count dropped task")
			}
			return fmt.Errorf("%w: %w", err, asynq.RevokeTask)
		}
	}
}

func processReplicationTask(ctx context.Context, t *asynq.Task, task replicationID, queue Queue,
	generationAndStatus func(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error),
	next ReplicationHandler,
) error {
	generation, status, err := generationAndStatus(ctx, task.ID)
	if err != nil {
		return fmt.Errorf("unable to get replication generation and status: %w", err)
	}
	if task.Generation != generation {
		zerolog.Ctx(ctx).Debug().
			Int64("task_generation", task.Generation).
			Int64("replication_generation", generation).
			Msg("drop task of deleted replication")
		return nil
	}
	if status.Mode == entity.ModeRestore && queue == QueueEventsPrefix {
		zerolog.Ctx(ctx).Debug().Msg("drop event: replication is in restore mode")
		return nil
	}
	if status.CreatedAt.IsZero() {
		return fmt.Errorf("missing replication status: %w", dom.ErrPolicy)
	}
	ctx = xctx.SetReplicationMode(withFeatures(ctx, status), status.Mode)
	if status.Encryption != nil {
		err := status.Encryption.ValidateOptions(status.Mode, features.Versioning(ctx), features.Lifecycle(ctx), features.Policy(ctx))
		if err != nil {
			return fmt.Errorf("%w: %w", err, asynq.SkipRetry)
		}
		if run, err := encryptedTaskInScope(ctx, t, status.Encryption.Decrypting(status.Mode)); err != nil || !run {
			return err
		}
	}
	return next(ctx, t, Replication{
		Mode:       status.Mode,
		ID:         task.ID,
		Generation: generation,
		Encryption: status.Encryption,
	})
}

// A transformed PUT creates a new destination version. A version ID from
// the source must never select a version for deletion, tagging or ACL changes.
func encryptedTaskInScope(ctx context.Context, t *asynq.Task, decrypt bool) (bool, error) {
	switch t.Type() {
	case TypeBucketDelete:
		return !decrypt, nil
	case TypeMigrateVersionedObject, TypeMigrateObjectListVersions:
		return false, fmt.Errorf("encrypted replication requires versioning=false: %w", asynq.SkipRetry)
	case TypeBucketSyncTags, TypeObjectSyncTags:
		if !features.Tagging(ctx) {
			return false, nil
		}
	case TypeBucketSyncACL, TypeObjectSyncACL:
		if !features.ACL(ctx) {
			return false, nil
		}
	}
	switch t.Type() {
	case TypeObjectSync, TypeObjectSyncTags, TypeObjectSyncACL:
		var event ObjectSyncPayload
		if err := json.Unmarshal(t.Payload(), &event); err != nil {
			return false, fmt.Errorf("unable to read object event: %w: %w", err, asynq.SkipRetry)
		}
		// Once the encrypted object is gone, its original name may be lost.
		// Decryption preserves the destination for both name modes.
		if decrypt && event.Deleted {
			return false, nil
		}
		if event.Object.Version != "" {
			return false, fmt.Errorf("encrypted replication cannot apply an event to a specific object version: %w", asynq.SkipRetry)
		}
	}
	return true, nil
}

// isLastAttempt tells whether asynq would archive the task after it returned err.
func isLastAttempt(ctx context.Context, err error, maxRetry *int) bool {
	if errors.Is(err, asynq.SkipRetry) {
		return true
	}
	retried, _ := asynq.GetRetryCount(ctx)
	limit, _ := asynq.GetMaxRetry(ctx)
	if maxRetry != nil {
		limit = min(limit, *maxRetry)
	}
	return retried >= limit
}

func withFeatures(ctx context.Context, status entity.ReplicationStatus) context.Context {
	if status.Versioning != nil {
		ctx = features.SetVersioning(ctx, *status.Versioning)
	}
	if status.Tagging != nil {
		ctx = features.SetTagging(ctx, *status.Tagging)
	}
	if status.ACL != nil {
		ctx = features.SetACL(ctx, *status.ACL)
	}
	if status.Lifecycle != nil {
		ctx = features.SetLifecycle(ctx, *status.Lifecycle)
	}
	if status.Policy != nil {
		ctx = features.SetPolicy(ctx, *status.Policy)
	}
	if status.PreserveACLGrants != nil {
		ctx = features.SetPreserveACLGrants(ctx, *status.PreserveACLGrants)
	}
	if status.SSE != nil {
		ctx = features.SetSSE(ctx, *status.SSE)
	}
	return ctx
}
