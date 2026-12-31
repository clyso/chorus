/*
 * Copyright © 2026 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package replication

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
)

type CheckEncryptedBackup func(context.Context, entity.UniversalReplicationID, *entity.ReplicationEncryption) error

func NewManager(
	credsSvc objstore.CredsService,
	clients objstore.Clients,
	queueSvc tasks.QueueService,
	policySvc policy.Service,
	objectListStateStore *store.MigrationObjectListStateStore,
	bucketListStateStore *store.MigrationBucketListStateStore,
	objectVersionInfoStore *store.ObjectVersionInfoStore,
	replicationStatusLocker *store.ReplicationStatusLocker,
	userLocker *store.UserLocker,
	initHistorySize int,
	backupPrefix string,
	checkEncryptedBackup CheckEncryptedBackup,
) *Manager {
	return &Manager{
		credsSvc:                credsSvc,
		clients:                 clients,
		queueSvc:                queueSvc,
		policySvc:               policySvc,
		objectListStateStore:    objectListStateStore,
		bucketListStateStore:    bucketListStateStore,
		objectVersionInfoStore:  objectVersionInfoStore,
		replicationStatusLocker: replicationStatusLocker,
		userLocker:              userLocker,
		initHistorySize:         initHistorySize,
		backupPrefix:            backupPrefix,
		checkEncryptedBackup:    checkEncryptedBackup,
	}
}

type Manager struct {
	checkEncryptedBackup    CheckEncryptedBackup
	credsSvc                objstore.CredsService
	clients                 objstore.Clients
	queueSvc                tasks.QueueService
	policySvc               policy.Service
	objectListStateStore    *store.MigrationObjectListStateStore
	bucketListStateStore    *store.MigrationBucketListStateStore
	objectVersionInfoStore  *store.ObjectVersionInfoStore
	replicationStatusLocker *store.ReplicationStatusLocker
	userLocker              *store.UserLocker
	backupPrefix            string
	initHistorySize         int
}

// InitTask returns the first task of the initial replication. The caller sets its replication ID.
func (m *Manager) InitTask(uid entity.UniversalReplicationID) (tasks.ReplicationTask, error) {
	storageType := m.credsSvc.Storages()[uid.FromStorage()]
	if _, ok := uid.AsUserID(); ok {
		switch storageType {
		case dom.S3:
			return &tasks.MigrateS3UserPayload{}, nil
		case dom.Swift:
			return &tasks.SwiftAccountMigrationPayload{}, nil
		default:
			return nil, fmt.Errorf("%w: unsupported storage type %s for user replication", dom.ErrInvalidArg, storageType)
		}
	}
	if bucketRepl, ok := uid.AsBucketID(); ok {
		switch storageType {
		case dom.S3:
			return &tasks.BucketCreatePayload{Bucket: bucketRepl.FromBucket}, nil
		case dom.Swift:
			return &tasks.SwiftContainerMigrationPayload{Bucket: bucketRepl.FromBucket}, nil
		default:
			return nil, fmt.Errorf("%w: unsupported storage type %s for bucket replication", dom.ErrInvalidArg, storageType)
		}
	}
	return nil, fmt.Errorf("%w: invalid replication ID", dom.ErrInvalidArg)
}

func (m *Manager) firstTask(uid entity.UniversalReplicationID, mode entity.ReplicationMode) (tasks.ReplicationTask, error) {
	if mode == entity.ModeRestore {
		return &tasks.RestoreBucketPayload{}, nil
	}
	return m.InitTask(uid)
}

// startRun removes all tasks of the replication before it starts a run in the given mode.
// Until the first task is enqueued, the status has a failed listing, so that a run without tasks does not look complete.
// It returns dom.ErrRunNotStarted if the mode is set, but the first task can be missing: the replication has to be restarted.
// After other errors the mode is usually the previous one, but can be the new one if the answer of Redis is lost.
func (m *Manager) startRun(ctx context.Context, uid entity.UniversalReplicationID, prev entity.ReplicationStatus, mode entity.ReplicationMode) error {
	ctx = context.WithoutCancel(ctx)
	task, err := m.firstTask(uid, mode)
	if err != nil {
		return err
	}
	// first, so that workers drop tasks created by tasks that are still running
	generation, err := m.policySvc.InterruptRun(ctx, uid)
	if err != nil {
		return err
	}
	if err := tasks.StopAndPurgeReplicationQueues(ctx, m.queueSvc, uid); err != nil {
		// a paused replication would reject the repeated operation
		return errors.Join(err, m.policySvc.ResumeReplication(ctx, uid))
	}
	if err := m.DeleteMigrationState(ctx, uid); err != nil {
		return err
	}
	if err := m.policySvc.StartRun(ctx, uid, prev, mode, m.initHistorySize); err != nil {
		return err
	}
	task.SetReplicationID(uid, generation)
	if err := m.queueSvc.EnqueueTask(ctx, task); err != nil {
		return fmt.Errorf("%w: unable to enqueue init replication task: %w", dom.ErrRunNotStarted, err)
	}
	if err := m.policySvc.ConfirmRun(ctx, uid); err != nil {
		return fmt.Errorf("%w: %w", dom.ErrRunNotStarted, err)
	}
	zerolog.Ctx(ctx).Info().Str("replication_id", uid.AsString()).Stringer("mode", mode).Msg("replication run started")
	return nil
}

// DeleteMigrationState removes listing cursors and pending version lists after all replication queues are purged.
// Restarting only the listing keeps copy tasks that still need their version lists.
func (m *Manager) DeleteMigrationState(ctx context.Context, uid entity.UniversalReplicationID) error {
	if err := m.deleteListState(ctx, uid); err != nil {
		return err
	}
	if _, err := m.objectVersionInfoStore.DropIDs(ctx, uid.AsString()); err != nil {
		return fmt.Errorf("unable to delete pending version lists: %w", err)
	}
	return nil
}

func (m *Manager) deleteListState(ctx context.Context, uid entity.UniversalReplicationID) error {
	if err := m.objectListStateStore.DeleteForReplication(ctx, uid); err != nil {
		return fmt.Errorf("unable to delete list obj metadata: %w", err)
	}
	if err := m.bucketListStateStore.DeleteForReplication(ctx, uid); err != nil {
		return fmt.Errorf("unable to delete list bucket metadata: %w", err)
	}
	return nil
}

// Restart lists the source of the replication again. The caller must hold the user and replication locks.
// Returns the same errors as policy.Service CheckRestart if the replication cannot be restarted.
func (m *Manager) Restart(ctx context.Context, uid entity.UniversalReplicationID) error {
	// a restart canceled halfway leaves the replication without listing tasks
	ctx = context.WithoutCancel(ctx)
	prev, err := m.policySvc.CheckRestart(ctx, uid)
	if err != nil {
		return err
	}
	if prev.Mode == entity.ModeRestore {
		return m.startRun(ctx, uid, prev, entity.ModeRestore)
	}
	task, err := m.InitTask(uid)
	if err != nil {
		return err
	}
	generation, err := m.policySvc.GetReplicationGeneration(ctx, uid)
	if err != nil {
		return err
	}
	logger := zerolog.Ctx(ctx).With().Str("replication_id", uid.AsString()).Logger()
	// the queue is not paused: a running list task may enqueue new tasks until it is canceled
	active, err := m.queueSvc.RemoveTasks(ctx, tasks.InitMigrationListQueue(uid))
	if err != nil {
		return fmt.Errorf("unable to remove init replication list tasks: %w", err)
	}
	if active != 0 {
		logger.Warn().Int("active_tasks", active).Msg("restart replication: list tasks are still active after cancel")
	}
	if err := m.deleteListState(ctx, uid); err != nil {
		return err
	}
	// a task with the same ID that is still active lists from the start when it is retried
	task.SetReplicationID(uid, generation)
	if err := m.queueSvc.EnqueueTask(ctx, task); err != nil {
		return fmt.Errorf("unable to enqueue init replication task: %w", err)
	}
	// mark after enqueue: if the restart fails before this, a scheduled restart stays due
	if err := m.policySvc.MarkRestarted(ctx, uid, prev, m.initHistorySize); err != nil {
		return err
	}
	logger.Info().Msg("replication restarted")
	return nil
}

// CheckSchedules sets init_done_at of replications whose initial replication is done and enqueues restarts that are due.
// It skips locked replications, and logs a failed one and goes on.
func (m *Manager) CheckSchedules(ctx context.Context) error {
	ids, err := m.policySvc.ListReplicationIDs(ctx, m.credsSvc.ListAllUsers())
	if err != nil {
		return err
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return nil
		}
		err := m.checkSchedule(ctx, id)
		if err == nil || dom.IsErrRateLimitExceeded(err) || errors.Is(err, dom.ErrNotFound) {
			// rate limit error: locked by another operation
			continue
		}
		zerolog.Ctx(ctx).Err(err).Str("replication_id", id.AsString()).Msg("unable to check replication schedule")
	}
	return nil
}

func (m *Manager) checkSchedule(ctx context.Context, id entity.UniversalReplicationID) error {
	lock, err := m.replicationStatusLocker.Lock(ctx, id)
	if err != nil {
		return err
	}
	return doInLock(ctx, lock, func() error {
		replStatus, err := m.policySvc.GetReplicationPolicyInfoExtended(ctx, id)
		if err != nil {
			return err
		}
		if replStatus.InitDoneAt == nil && replStatus.InitDone() {
			if err := m.policySvc.SetInitDone(ctx, id); err != nil {
				return err
			}
		}
		isTimeToRestart, err := replStatus.IsTimeToRestart()
		if err != nil {
			return fmt.Errorf("failed to check if it is time to restart replication: %w", err)
		}
		if !isTimeToRestart {
			return nil
		}
		return m.queueSvc.EnqueueTask(ctx, tasks.ReplicationRestartPayload{ID: id})
	})
}

// RestartIfDue returns dom.ErrRateLimitExceeded if the user or the replication is locked.
func (m *Manager) RestartIfDue(ctx context.Context, id entity.UniversalReplicationID) error {
	// lock order: user, then replication
	userLock, err := m.userLocker.Lock(ctx, id.User())
	if err != nil {
		return err
	}
	return doInLock(ctx, userLock, func() error {
		replicationLock, err := m.replicationStatusLocker.Lock(ctx, id)
		if err != nil {
			return err
		}
		return doInLock(ctx, replicationLock, func() error {
			replStatus, err := m.policySvc.GetReplicationPolicyInfoExtended(ctx, id)
			if err != nil {
				return err
			}
			// can change while the task is in the queue: restarted by a user, paused or schedule removed
			isTimeToRestart, err := replStatus.IsTimeToRestart()
			if err != nil || !isTimeToRestart {
				return err
			}
			return m.Restart(ctx, id)
		})
	})
}

// Lock.Do runs work in its own goroutine, where a panic would stop the worker.
func doInLock(ctx context.Context, lock *store.Lock, work func() error) error {
	defer lock.Release(ctx)
	return lock.Do(ctx, time.Second*2, func() (err error) {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("%w: panic: %v\n%s", dom.ErrInternal, p, debug.Stack())
			}
		}()
		return work()
	})
}
