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
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
)

// ReplicationMiddleware drops tasks of deleted replications and puts the options and the mode of the task's replication into ctx.
// It also drops events of replications in restore mode.
// A task that fails its last attempt is dropped instead of archived and counted with countDropped.
// It recognizes replication tasks by queue, not by task type:
// diff fix reuses replication task types with IDs that are not replication policies.
func ReplicationMiddleware(
	generationAndStatus func(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error),
	countDropped func(ctx context.Context, id entity.UniversalReplicationID, queue Queue) error,
	maxRetry *int,
) asynq.MiddlewareFunc {
	return func(next asynq.Handler) asynq.Handler {
		return asynq.HandlerFunc(func(ctx context.Context, t *asynq.Task) error {
			queueName, _ := asynq.GetQueueName(ctx)
			queue, ok := replicationQueuePrefix(queueName)
			if !ok {
				return next.ProcessTask(ctx, t)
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
		})
	}
}

func processReplicationTask(ctx context.Context, t *asynq.Task, task replicationID, queue Queue,
	generationAndStatus func(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error),
	next asynq.Handler,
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
	ctx = xctx.SetReplicationMode(withFeatures(ctx, status), status.Mode)
	return next.ProcessTask(ctx, t)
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
	return ctx
}
