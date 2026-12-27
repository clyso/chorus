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

package policy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
)

type ReplicationSvc interface {
	// common methods for user and bucket replication policies
	PauseReplication(ctx context.Context, id entity.UniversalReplicationID) error
	ResumeReplication(ctx context.Context, id entity.UniversalReplicationID) error
	GetReplicationPolicyInfoExtended(ctx context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error)
	GetReplicationGeneration(ctx context.Context, id entity.UniversalReplicationID) (int64, error)
	// Status is empty if it does not exist.
	GetReplicationGenerationAndStatus(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error)
	// IncrementReplicationFailed counts a task of the given replication queue that was dropped after its last failed attempt.
	// Returns dom.ErrNotFound if the replication status does not exist.
	IncrementReplicationFailed(ctx context.Context, id entity.UniversalReplicationID, queue tasks.Queue) error
	// CheckRestart returns the replication status to pass to MarkRestarted after the listing is restarted.
	// The caller must hold the user and replication locks until then.
	// Returns dom.ErrNotFound if the replication or its policy does not exist,
	// and dom.ErrInvalidArg if it is archived, paused or has a switch in progress.
	CheckRestart(ctx context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatus, error)
	// prev is the status returned by CheckRestart. The init history keeps the last historySize entries, all if it is 0.
	MarkRestarted(ctx context.Context, id entity.UniversalReplicationID, prev entity.ReplicationStatus, historySize int) error
	// GetInitHistory returns the oldest run first.
	GetInitHistory(ctx context.Context, ids ...entity.UniversalReplicationID) ([][]string, error)
	// CheckModeChange returns the replication status to pass to StartRun. The caller must hold the user and replication locks until then.
	// Returns dom.ErrInvalidArg if a backup cannot change to the given mode. Only force allows it with unfinished tasks
	// or, when ending a restore, failed ones.
	CheckModeChange(ctx context.Context, id entity.UniversalReplicationID, mode entity.ReplicationMode, force bool) (entity.ReplicationStatus, error)
	// InterruptRun makes workers drop all existing tasks of the replication and returns the generation for new ones.
	// It counts one failed listing: without its tasks, the interrupted run would look like a complete one.
	InterruptRun(ctx context.Context, id entity.UniversalReplicationID) (int64, error)
	// StartRun sets the mode and resets the failure counters, except for one failed listing until ConfirmRun is called.
	// Tasks of the previous run must be removed before.
	// prev is the status returned by CheckModeChange or CheckRestart. historySize is the same as in MarkRestarted.
	StartRun(ctx context.Context, id entity.UniversalReplicationID, prev entity.ReplicationStatus, mode entity.ReplicationMode, historySize int) error
	// ConfirmRun removes the failed listing counted by StartRun. The first task of the run must be enqueued before.
	ConfirmRun(ctx context.Context, id entity.UniversalReplicationID) error
	// SetInitDone sets init_done_at. The caller must hold the replication lock.
	// Returns dom.ErrNotFound if the replication status does not exist.
	SetInitDone(ctx context.Context, id entity.UniversalReplicationID) error
	// ListReplicationIDs returns all user replications and bucket replications of the given users, archived ones included.
	ListReplicationIDs(ctx context.Context, users []string) ([]entity.UniversalReplicationID, error)
	// UpdateReplicationOptions replaces the mutable options of an existing replication. AgentURL, EventSource and Mode of opts are ignored.
	// Encryption is fixed at creation and must be omitted.
	// The caller must hold the user and replication locks.
	// Returns dom.ErrInvalidArg for an archived replication, a schedule with a switch,
	// a change of key or direction, or versioning with encryption or decryption.
	UpdateReplicationOptions(ctx context.Context, id entity.UniversalReplicationID, opts entity.ReplicationOptions) error

	// user replication policies
	ValidateUserReplicationCreation(ctx context.Context, policy entity.UserReplicationPolicy) error
	AddUserReplicationPolicy(ctx context.Context, policy entity.UserReplicationPolicy, opts entity.ReplicationOptions) (int64, error)
	// DeleteUserReplication removes the policy and queues but keeps the status: call DeleteReplicationStatus after.
	DeleteUserReplication(ctx context.Context, policy entity.UserReplicationPolicy) error
	ListUserReplicationsInfo(ctx context.Context) (map[entity.UserReplicationPolicy]entity.ReplicationStatusExtended, error)
	IsUserReplicationExists(ctx context.Context, user string) (bool, error)

	// bucket replication policies
	ValidateBucketReplicationCreation(ctx context.Context, policy entity.BucketReplicationPolicy) error
	AddBucketReplicationPolicy(ctx context.Context, id entity.BucketReplicationPolicy, opts entity.ReplicationOptions) (int64, error)
	ListBucketReplicationsInfo(ctx context.Context, user string) (map[entity.BucketReplicationPolicy]entity.ReplicationStatusExtended, error)
	// DeleteBucketReplication removes the policy and queues but keeps the status: call DeleteReplicationStatus after.
	DeleteBucketReplication(ctx context.Context, id entity.BucketReplicationPolicy) error
	// DeleteReplicationStatus completes the delete; until then the status keeps the replication listed so delete can be retried.
	DeleteReplicationStatus(ctx context.Context, id entity.UniversalReplicationID) error
}

var _ ReplicationSvc = (*policySvc)(nil)

func (r *policySvc) PauseReplication(ctx context.Context, id entity.UniversalReplicationID) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("pause replication: unable to validate replication status id: %w", err)
	}
	if _, err := r.getReplicationStatus(ctx, id); err != nil {
		return err
	}
	for _, queue := range tasks.AllReplicationQueues(id) {
		err := r.queueSvc.Pause(ctx, queue)
		if err != nil {
			if errors.Is(err, dom.ErrNotFound) {
				// since queues created on demand, it is possible that some queues are not created yet
				// for example, event replication queue will be created on the first write request to chorus proxy
				continue
			}
			return fmt.Errorf("pause replication: unable to pause queue %s: %w", queue, err)
		}
	}
	return nil
}

func (r *policySvc) ResumeReplication(ctx context.Context, id entity.UniversalReplicationID) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("resume replication: unable to validate replication status id: %w", err)
	}
	if _, err := r.getReplicationStatus(ctx, id); err != nil {
		return err
	}
	for _, queue := range tasks.AllReplicationQueues(id) {
		err := r.queueSvc.Resume(ctx, queue)
		if err != nil {
			if errors.Is(err, dom.ErrNotFound) {
				// since queues created on demand, it is possible that some queues are not created yet
				// for example, event replication queue will be created on the first write request to chorus proxy
				continue
			}
			return fmt.Errorf("resume replication: unable to resume queue %s: %w", queue, err)
		}
	}
	return nil
}

func (r *policySvc) GetReplicationPolicyInfoExtended(ctx context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatusExtended, error) {
	if err := id.Validate(); err != nil {
		return entity.ReplicationStatusExtended{}, fmt.Errorf("get replication status: unable to validate replication status id: %w", err)
	}
	tx := r.bucketReplicationStatusStore.TxExecutor()
	statusRes := r.getReplicationStatusInTx(ctx, tx, id)
	switchRes := r.getSwitchInTx(ctx, tx, id)
	_ = tx.Exec(ctx)
	status, err := statusRes.Get()
	if errors.Is(err, dom.ErrNotFound) {
		return entity.ReplicationStatusExtended{}, errReplicationNotFound(id)
	}
	if err != nil {
		return entity.ReplicationStatusExtended{}, err
	}
	switchInfo, err := switchRes.Get()
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return entity.ReplicationStatusExtended{}, err
	}
	var switchInfoPtr *entity.ReplicationSwitchInfo
	if switchInfo.ReplicationIDStr != "" {
		switchInfoPtr = &switchInfo
	}

	return r.fillExtendedReplicationStatus(ctx, id, &status, switchInfoPtr)

}

func (r *policySvc) GetReplicationGeneration(ctx context.Context, id entity.UniversalReplicationID) (int64, error) {
	return r.replicationGenerationStore.Get(ctx, id)
}

func (r *policySvc) GetReplicationGenerationAndStatus(ctx context.Context, id entity.UniversalReplicationID) (int64, entity.ReplicationStatus, error) {
	if err := id.Validate(); err != nil {
		return 0, entity.ReplicationStatus{}, fmt.Errorf("unable to validate replication id: %w", err)
	}
	tx := r.replicationGenerationStore.TxExecutor()
	generationRes := r.replicationGenerationStore.WithExecutor(tx).GetOp(ctx, id)
	statusRes := r.getReplicationStatusInTx(ctx, tx, id)
	_ = tx.Exec(ctx) // ignore error - we will catch it on individual results
	generation, err := generationRes.Get()
	if err != nil {
		return 0, entity.ReplicationStatus{}, err
	}
	status, err := statusRes.Get()
	if errors.Is(err, dom.ErrNotFound) {
		return generation, entity.ReplicationStatus{}, nil
	}
	if err != nil {
		return 0, entity.ReplicationStatus{}, fmt.Errorf("unable to get replication status: %w", err)
	}
	return generation, status, nil
}

var failedCounterFields = map[tasks.Queue]string{
	tasks.QueueMigrateListObjectsPrefix: "init_list_failed",
	tasks.QueueMigrateCopyObjectPrefix:  "init_obj_failed",
	tasks.QueueEventsPrefix:             "events_failed",
}

func (r *policySvc) IncrementReplicationFailed(ctx context.Context, id entity.UniversalReplicationID, queue tasks.Queue) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("unable to validate replication id: %w", err)
	}
	field, ok := failedCounterFields[queue]
	if !ok {
		return fmt.Errorf("%w: %s is not a replication queue", dom.ErrInvalidArg, queue)
	}
	var err error
	if bucketPolicy, ok := id.AsBucketID(); ok {
		_, err = r.bucketReplicationStatusStore.IncrementFieldOp(ctx, bucketPolicy, field, 1).Get()
	} else if userPolicy, ok := id.AsUserID(); ok {
		_, err = r.userReplicationStatusStore.IncrementFieldOp(ctx, userPolicy, field, 1).Get()
	}
	if err != nil {
		return fmt.Errorf("unable to increment %s: %w", field, err)
	}
	return nil
}

func (r *policySvc) CheckRestart(ctx context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatus, error) {
	info, err := r.GetReplicationPolicyInfoExtended(ctx, id)
	if err != nil {
		return entity.ReplicationStatus{}, err
	}
	if info.IsArchived {
		return entity.ReplicationStatus{}, fmt.Errorf("%w: archived replication cannot be restarted", dom.ErrInvalidArg)
	}
	exists, err := r.replicationPolicyExists(ctx, id)
	if err != nil {
		return entity.ReplicationStatus{}, err
	}
	if !exists {
		return entity.ReplicationStatus{}, fmt.Errorf("%w: replication policy does not exist: delete of the replication is not complete", dom.ErrNotFound)
	}
	if info.Switch != nil && (info.Switch.LastStatus == entity.StatusInProgress || info.Switch.LastStatus == entity.StatusCheckInProgress) {
		return entity.ReplicationStatus{}, fmt.Errorf("%w: replication with a switch in progress cannot be restarted", dom.ErrInvalidArg)
	}
	if info.IsPaused {
		return entity.ReplicationStatus{}, fmt.Errorf("%w: paused replication cannot be restarted, resume it first", dom.ErrInvalidArg)
	}
	if err := validateRunEncryption(ctx, info.ReplicationStatus, info.Mode); err != nil {
		return entity.ReplicationStatus{}, err
	}
	return finishedRun(info), nil
}

func validateRunEncryption(ctx context.Context, status *entity.ReplicationStatus, mode entity.ReplicationMode) error {
	return ValidateReplicationEncryption(ctx, status.Encryption, entity.ReplicationOptions{
		Mode:       mode,
		Versioning: status.Versioning,
		Lifecycle:  status.Lifecycle,
		Policy:     status.Policy,
	})
}

func finishedRun(info entity.ReplicationStatusExtended) entity.ReplicationStatus {
	if info.InitDoneAt == nil && info.InitDone() {
		// done since the last pass of the replication schedule task
		info.InitDoneAt = new(entity.TimeNow())
	}
	return *info.ReplicationStatus
}

func (r *policySvc) CheckModeChange(ctx context.Context, id entity.UniversalReplicationID, mode entity.ReplicationMode, force bool) (entity.ReplicationStatus, error) {
	info, err := r.GetReplicationPolicyInfoExtended(ctx, id)
	if err != nil {
		return entity.ReplicationStatus{}, err
	}
	if err := r.checkModeChange(ctx, id, info, mode, force); err != nil {
		return entity.ReplicationStatus{}, err
	}
	return finishedRun(info), nil
}

func (r *policySvc) checkModeChange(ctx context.Context, id entity.UniversalReplicationID, info entity.ReplicationStatusExtended, mode entity.ReplicationMode, force bool) error {
	restore := mode == entity.ModeRestore
	action := "end restore"
	if restore {
		action = "restore"
	}
	reject := func(format string, args ...any) error {
		return fmt.Errorf("%w: cannot %s: %s", dom.ErrInvalidArg, action, fmt.Sprintf(format, args...))
	}
	if !info.IsBackup() {
		return reject("the replication is not a backup")
	}
	if info.IsArchived {
		return reject("the replication is archived")
	}
	if info.Switch != nil {
		return reject("the replication has a switch")
	}
	exists, err := r.replicationPolicyExists(ctx, id)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: replication policy does not exist: delete of the replication is not complete", dom.ErrNotFound)
	}
	if info.Mode == mode {
		if restore {
			return reject("the replication is already in restore mode, use restart to run the restore again")
		}
		return reject("the replication is not in restore mode")
	}
	if info.IsPaused {
		return reject("the replication is paused, resume it first")
	}
	if err := validateRunEncryption(ctx, info.ReplicationStatus, mode); err != nil {
		return err
	}
	if restore {
		other, err := r.otherRestore(ctx, id)
		if err != nil {
			return err
		}
		if other != nil {
			return reject("the source is being restored by replication %s", replicationName(*other))
		}
	}
	if force {
		return nil
	}
	if !info.InitDone() || info.EventMigration.Unprocessed != 0 {
		return reject("the replication has unfinished tasks (listing: %d, objects: %d, events: %d), wait for them or use force to delete them",
			info.InitMigrationListing.Unprocessed, info.InitMigration.Unprocessed, info.EventMigration.Unprocessed)
	}
	if !restore && info.InitObjFailed+info.InitListFailed != 0 {
		return reject("the restore has failures (objects: %d, buckets and listings: %d), use restart to run it again or force to accept them",
			info.InitObjFailed, info.InitListFailed)
	}
	return nil
}

func (r *policySvc) otherRestore(ctx context.Context, id entity.UniversalReplicationID) (*entity.UniversalReplicationID, error) {
	var ids []entity.UniversalReplicationID
	if bucketPolicy, ok := id.AsBucketID(); ok {
		policies, err := r.bucketReplicationPolicyStore.Get(ctx, bucketPolicy.LookupID())
		if err != nil {
			return nil, fmt.Errorf("unable to get replications of the source bucket: %w", err)
		}
		for _, policy := range policies {
			ids = append(ids, entity.UniversalFromBucketReplication(policy))
		}
	} else if userPolicy, ok := id.AsUserID(); ok {
		policies, err := r.userReplicationPolicyStore.Get(ctx, userPolicy.User)
		if err != nil {
			return nil, fmt.Errorf("unable to get replications of the user: %w", err)
		}
		for _, policy := range policies {
			ids = append(ids, entity.UniversalFromUserReplication(policy))
		}
	}
	for _, other := range ids {
		if other == id {
			continue
		}
		status, err := r.getReplicationStatus(ctx, other)
		if err != nil {
			return nil, err
		}
		if status.Mode == entity.ModeRestore {
			return &other, nil
		}
	}
	return nil, nil
}

func (r *policySvc) InterruptRun(ctx context.Context, id entity.UniversalReplicationID) (int64, error) {
	tx := r.replicationGenerationStore.TxExecutor()
	generationRes := r.replicationGenerationStore.WithExecutor(tx).IncrementOp(ctx, id)
	failedRes := r.addListFailedInTx(ctx, tx, id, 1)
	_ = tx.Exec(ctx) // errors are reported by the results
	generation, err := generationRes.Get()
	if _, failedErr := failedRes.Get(); err != nil || failedErr != nil {
		return 0, fmt.Errorf("unable to interrupt replication run: %w", errors.Join(err, failedErr))
	}
	return generation, nil
}

func (r *policySvc) ConfirmRun(ctx context.Context, id entity.UniversalReplicationID) error {
	tx := r.bucketReplicationStatusStore.TxExecutor()
	// not set to 0: the first task can already have failed
	res := r.addListFailedInTx(ctx, tx, id, -1)
	_ = tx.Exec(ctx) // errors are reported by res
	if _, err := res.Get(); err != nil {
		return fmt.Errorf("unable to confirm replication run: %w", err)
	}
	return nil
}

func (r *policySvc) addListFailedInTx(ctx context.Context, tx store.Executor[redis.Pipeliner], id entity.UniversalReplicationID, value int64) store.OperationResult[int64] {
	field := failedCounterFields[tasks.QueueMigrateListObjectsPrefix]
	if bucketPolicy, ok := id.AsBucketID(); ok {
		return r.bucketReplicationStatusStore.WithExecutor(tx).IncrementFieldOp(ctx, bucketPolicy, field, value)
	} else if userPolicy, ok := id.AsUserID(); ok {
		return r.userReplicationStatusStore.WithExecutor(tx).IncrementFieldOp(ctx, userPolicy, field, value)
	}
	return store.NewRedisFailedOperationResult[int64](fmt.Errorf("%w: invalid replication ID", dom.ErrInvalidArg))
}

func (r *policySvc) StartRun(ctx context.Context, id entity.UniversalReplicationID, prev entity.ReplicationStatus, mode entity.ReplicationMode, historySize int) error {
	tx := r.bucketReplicationStatusStore.TxExecutor()
	var startRes, modeRes store.OperationStatus
	if bucketPolicy, ok := id.AsBucketID(); ok {
		inTx := r.bucketReplicationStatusStore.WithExecutor(tx)
		startRes = inTx.StartRunOp(ctx, bucketPolicy, prev, historySize)
		modeRes = inTx.SetModeOp(ctx, bucketPolicy, mode)
	} else if userPolicy, ok := id.AsUserID(); ok {
		inTx := r.userReplicationStatusStore.WithExecutor(tx)
		startRes = inTx.StartRunOp(ctx, userPolicy, prev, historySize)
		modeRes = inTx.SetModeOp(ctx, userPolicy, mode)
	}
	_ = tx.Exec(ctx) // errors are reported by the results
	if err := errors.Join(startRes.Get(), modeRes.Get()); err != nil {
		return fmt.Errorf("unable to start replication run: %w", err)
	}
	return nil
}

func (r *policySvc) MarkRestarted(ctx context.Context, id entity.UniversalReplicationID, prev entity.ReplicationStatus, historySize int) error {
	tx := r.bucketReplicationStatusStore.TxExecutor()
	var res store.OperationStatus
	if bucketPolicy, ok := id.AsBucketID(); ok {
		res = r.bucketReplicationStatusStore.WithExecutor(tx).StartRunOp(ctx, bucketPolicy, prev, historySize)
	} else if userPolicy, ok := id.AsUserID(); ok {
		res = r.userReplicationStatusStore.WithExecutor(tx).StartRunOp(ctx, userPolicy, prev, historySize)
	}
	_ = tx.Exec(ctx) // errors are reported by res
	if err := res.Get(); err != nil {
		return fmt.Errorf("unable to mark replication restarted: %w", err)
	}
	return nil
}

func (r *policySvc) GetInitHistory(ctx context.Context, ids ...entity.UniversalReplicationID) ([][]string, error) {
	tx := r.bucketReplicationStatusStore.TxExecutor()
	inBucketTx := r.bucketReplicationStatusStore.WithExecutor(tx)
	inUserTx := r.userReplicationStatusStore.WithExecutor(tx)
	histories := make([]store.OperationResult[[]string], len(ids))
	for i, id := range ids {
		if bucketPolicy, ok := id.AsBucketID(); ok {
			histories[i] = inBucketTx.GetInitHistoryOp(ctx, bucketPolicy)
		} else if userPolicy, ok := id.AsUserID(); ok {
			histories[i] = inUserTx.GetInitHistoryOp(ctx, userPolicy)
		} else {
			return nil, fmt.Errorf("%w: invalid replication ID", dom.ErrInvalidArg)
		}
	}
	_ = tx.Exec(ctx) // errors are reported by histories
	result := make([][]string, len(ids))
	for i, history := range histories {
		var err error
		result[i], err = history.Get()
		if err != nil {
			return nil, fmt.Errorf("unable to get init history: %w", err)
		}
	}
	return result, nil
}

func (r *policySvc) SetInitDone(ctx context.Context, id entity.UniversalReplicationID) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("unable to validate replication id: %w", err)
	}
	var res store.OperationStatus
	if bucketPolicy, ok := id.AsBucketID(); ok {
		res = r.bucketReplicationStatusStore.SetInitDoneOp(ctx, bucketPolicy)
	} else if userPolicy, ok := id.AsUserID(); ok {
		res = r.userReplicationStatusStore.SetInitDoneOp(ctx, userPolicy)
	}
	if err := res.Get(); err != nil {
		return fmt.Errorf("unable to set init replication done: %w", err)
	}
	return nil
}

func (r *policySvc) ListReplicationIDs(ctx context.Context, users []string) ([]entity.UniversalReplicationID, error) {
	userPolicies, err := r.userReplicationStatusStore.ListIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to list user replications: %w", err)
	}
	var res []entity.UniversalReplicationID
	for _, policy := range userPolicies {
		res = append(res, entity.UniversalFromUserReplication(policy))
	}
	for _, user := range users {
		bucketPolicies, err := r.bucketReplicationStatusStore.ListIDs(ctx, user)
		if err != nil {
			return nil, fmt.Errorf("unable to list bucket replications of user %q: %w", user, err)
		}
		for _, policy := range bucketPolicies {
			res = append(res, entity.UniversalFromBucketReplication(policy))
		}
	}
	return res, nil
}

// ValidateReplicationEncryption applies the Worker defaults for options
// omitted on creation or update.
func ValidateReplicationEncryption(ctx context.Context, e *entity.ReplicationEncryption, opts entity.ReplicationOptions) error {
	if e == nil {
		return nil
	}
	return e.ValidateOptions(
		opts.Mode,
		*cmp.Or(opts.Versioning, new(features.Versioning(ctx))),
		*cmp.Or(opts.Lifecycle, new(features.Lifecycle(ctx))),
		*cmp.Or(opts.Policy, new(features.Policy(ctx))),
	)
}

func (r *policySvc) replicationPolicyExists(ctx context.Context, id entity.UniversalReplicationID) (bool, error) {
	var exists bool
	var err error
	if bucketPolicy, ok := id.AsBucketID(); ok {
		var policies []entity.BucketReplicationPolicy
		policies, err = r.bucketReplicationPolicyStore.Get(ctx, bucketPolicy.LookupID())
		exists = slices.Contains(policies, bucketPolicy)
	} else if userPolicy, ok := id.AsUserID(); ok {
		var policies []entity.UserReplicationPolicy
		policies, err = r.userReplicationPolicyStore.Get(ctx, userPolicy.User)
		exists = slices.Contains(policies, userPolicy)
	}
	if errors.Is(err, dom.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("unable to get replication policy: %w", err)
	}
	return exists, nil
}

func (r *policySvc) UpdateReplicationOptions(ctx context.Context, id entity.UniversalReplicationID, opts entity.ReplicationOptions) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("unable to validate replication id: %w", err)
	}
	info, err := r.GetReplicationPolicyInfoExtended(ctx, id)
	if err != nil {
		return err
	}
	if info.IsArchived {
		return fmt.Errorf("%w: archived replication cannot be updated", dom.ErrInvalidArg)
	}

	if opts.Encryption != nil {
		return fmt.Errorf("%w: encryption can only be set when adding a replication", dom.ErrInvalidArg)
	}
	opts.Mode = info.Mode
	if err := ValidateReplicationEncryption(ctx, info.Encryption, opts); err != nil {
		return err
	}
	if opts.Schedule != nil && info.Switch != nil {
		return fmt.Errorf("%w: cannot set schedule: replication has a switch, delete it first", dom.ErrInvalidArg)
	}

	tx := r.bucketReplicationStatusStore.TxExecutor()
	r.updateReplicationOptionsInTx(ctx, tx, id, entity.StatusFromOptions(opts))
	if err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("unable to update replication options: %w", err)
	}
	return nil
}

func (r *policySvc) getReplicationStatus(ctx context.Context, id entity.UniversalReplicationID) (entity.ReplicationStatus, error) {
	tx := r.bucketReplicationStatusStore.TxExecutor()
	res := r.getReplicationStatusInTx(ctx, tx, id)
	_ = tx.Exec(ctx)
	status, err := res.Get()
	if errors.Is(err, dom.ErrNotFound) {
		return entity.ReplicationStatus{}, errReplicationNotFound(id)
	}
	if err != nil {
		return entity.ReplicationStatus{}, fmt.Errorf("unable to get replication status: %w", err)
	}
	return status, nil
}

func errReplicationNotFound(id entity.UniversalReplicationID) error {
	return fmt.Errorf("%w: replication %s not found", dom.ErrNotFound, replicationName(id))
}

// replicationName formats as chorctl does: user:from[:bucket]->to[:bucket].
func replicationName(id entity.UniversalReplicationID) string {
	if p, ok := id.AsBucketID(); ok {
		return fmt.Sprintf("%s:%s:%s->%s:%s", p.User, p.FromStorage, p.FromBucket, p.ToStorage, p.ToBucket)
	}
	return fmt.Sprintf("%s:%s->%s", id.User(), id.FromStorage(), id.ToStorage())
}

func (r *policySvc) getReplicationStatusInTx(ctx context.Context, tx store.Executor[redis.Pipeliner], policy entity.UniversalReplicationID) store.OperationResult[entity.ReplicationStatus] {
	if bucketPolicy, ok := policy.AsBucketID(); ok {
		return r.bucketReplicationStatusStore.WithExecutor(tx).GetOp(ctx, bucketPolicy)
	} else if userPolicy, ok := policy.AsUserID(); ok {
		return r.userReplicationStatusStore.WithExecutor(tx).GetOp(ctx, userPolicy)
	} else {
		// should never happen
		panic(fmt.Sprintf("unknown policy type %s", policy.AsString()))
	}
}

func (r *policySvc) fillExtendedReplicationStatus(ctx context.Context, id entity.UniversalReplicationID, status *entity.ReplicationStatus, switchInfo *entity.ReplicationSwitchInfo) (entity.ReplicationStatusExtended, error) {
	result := entity.ReplicationStatusExtended{
		ReplicationStatus:    status,
		IsPaused:             false,
		Switch:               switchInfo,
		InitMigration:        entity.QueueStats{},
		EventMigration:       entity.QueueStats{},
		InitMigrationListing: entity.QueueStats{},
	}
	// replication is paused if at least one of the queues is paused
	paused := false
	// get initial migration listing queues stats
	var err error
	paused, result.InitMigrationListing, err = r.buildQueueStats(ctx, tasks.InitMigrationListQueue(id))
	if err != nil {
		return entity.ReplicationStatusExtended{}, fmt.Errorf("unable to get init migration queue stats: %w", err)
	}
	result.IsPaused = result.IsPaused || paused

	// get initial migration queues stats
	paused, result.InitMigration, err = r.buildQueueStats(ctx, tasks.InitMigrationCopyQueue(id))
	if err != nil {
		return entity.ReplicationStatusExtended{}, fmt.Errorf("unable to get init migration queue stats: %w", err)
	}
	result.IsPaused = result.IsPaused || paused

	// get event migration queues stats
	paused, result.EventMigration, err = r.buildQueueStats(ctx, tasks.EventMigrationQueue(id))
	if err != nil {
		return entity.ReplicationStatusExtended{}, fmt.Errorf("unable to get event migration queue stats: %w", err)
	}
	result.IsPaused = result.IsPaused || paused

	return result, nil
}

func (r *policySvc) buildQueueStats(ctx context.Context, queue string) (bool, entity.QueueStats, error) {
	stats, err := r.queueSvc.Stats(ctx, queue)
	if errors.Is(err, dom.ErrNotFound) {
		// queue does not exist, so no stats available
		return false, entity.QueueStats{}, nil
	}
	if err != nil {
		return false, entity.QueueStats{}, fmt.Errorf("unable to get queue stats for %s: %w", queue, err)
	}
	return stats.Paused, entity.QueueStats{
		// asynq archives a task cancelled, timed out or losing its lease on its last attempt:
		// archived tasks count as finished, like dropped ones
		Unprocessed: stats.Unprocessed - stats.Archived,
		// ProcessedTotal - FailedTotal: succeeded or dropped after the last failed attempt
		Done:        stats.ProcessedTotal - stats.FailedTotal + stats.Archived,
		Latency:     stats.Latency,
		MemoryUsage: stats.MemoryUsage,
	}, nil
}

func (r *policySvc) ValidateUserReplicationCreation(ctx context.Context, policy entity.UserReplicationPolicy) error {
	if err := policy.Validate(); err != nil {
		return fmt.Errorf("unable to validate user replication policy: %w", err)
	}
	// check if already exists
	_, err := r.userReplicationStatusStore.GetOp(ctx, policy).Get()
	switch {
	case err == nil:
		return fmt.Errorf("%w: replication already exists, delete it first", dom.ErrAlreadyExists)
	case errors.Is(err, dom.ErrNotFound):
		// not found, good
		break
	default:
		return fmt.Errorf("unable to check existing replication status: %w", err)
	}
	if !r.disableProxy {
		// check if routing match
		uid := entity.UniversalFromUserReplication(policy)
		routeTo, err := r.getRoutingForReplication(ctx, uid)
		if err != nil {
			return fmt.Errorf("unable to get routing for user replication: %w", err)
		}
		if routeTo != policy.FromStorage {
			return fmt.Errorf("%w: unable to create user %s replication from %s because it is different from routing %s", dom.ErrInvalidArg, policy.User, policy.FromStorage, routeTo)
		}
	}
	source, err := r.userReplicationPolicyStore.GetSourceStorage(ctx, policy.User)
	switch {
	case errors.Is(err, dom.ErrNotFound):
	case err != nil:
		return fmt.Errorf("unable to get existing user replication source: %w", err)
	case source != policy.FromStorage:
		return fmt.Errorf("%w: unable to create user %s replication from %s because it already has replication from %s", dom.ErrInvalidArg, policy.User, policy.FromStorage, source)
	}
	// check if there are existing bucket replications for this user
	bucketPolicyExists, err := r.hasBucketReplicationForUser(ctx, policy.User)
	if err != nil {
		return fmt.Errorf("unable to check existing bucket replications: %w", err)
	}
	if bucketPolicyExists {
		return fmt.Errorf("%w: unable to create user replication when there are existing bucket replications", dom.ErrInvalidArg)
	}
	// status outlives the policy until delete completes; a retried delete would wipe the new replication's metadata
	bucketStatuses, err := r.bucketReplicationStatusStore.List(ctx, policy.User)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to list bucket replications: %w", err)
	}
	for id, status := range bucketStatuses {
		if !status.IsArchived {
			return fmt.Errorf("%w: unable to create user replication: delete of bucket %s replication is not complete, retry it", dom.ErrInvalidArg, id.FromBucket)
		}
	}
	if !r.disableProxy {
		// bucket routing overrides user routing: writes to bucket routed elsewhere would bypass replication
		bucketRoutings, err := r.bucketRoutingStore.ListRoutesOp(ctx, policy.User).Get()
		if err != nil {
			return fmt.Errorf("unable to get bucket routings for user replication: %w", err)
		}
		for bucket, routeTo := range bucketRoutings {
			if routeTo != policy.FromStorage {
				return fmt.Errorf("%w: unable to create user %s replication from %s because bucket %s is routed to %s", dom.ErrInvalidArg, policy.User, policy.FromStorage, bucket, routeTo)
			}
		}
	}

	// check if replication switch already exists for this user
	userSwitch, err := r.userReplicationSwitchStore.Get(ctx, policy.User)
	switch {
	case err == nil:
		return fmt.Errorf("%w: cannot have multiple user replications when user replication switch exists: %s", dom.ErrInvalidArg, userSwitch.ReplicationIDStr)
	case errors.Is(err, dom.ErrNotFound):
		// not found, good
		break
	default:
		return fmt.Errorf("unable to check existing user replication switch: %w", err)
	}
	return nil
}

func (r *policySvc) AddUserReplicationPolicy(ctx context.Context, policy entity.UserReplicationPolicy, opts entity.ReplicationOptions) (int64, error) {
	if err := r.ValidateUserReplicationCreation(ctx, policy); err != nil {
		return 0, err
	}
	uid := entity.UniversalFromUserReplication(policy)
	tx := r.userReplicationPolicyStore.TxExecutor()
	// 1. set explicit user-level routing
	if !r.disableProxy {
		_ = r.userRoutingStore.WithExecutor(tx).SetOp(ctx, policy.User, policy.FromStorage)
	}
	// 2. add replication policy
	_ = r.userReplicationPolicyStore.WithExecutor(tx).AddOp(ctx, policy)
	// 3. add replication status
	status := entity.StatusFromOptions(opts)
	status.DisableProxy = r.disableProxy
	_ = r.userReplicationStatusStore.WithExecutor(tx).AddOp(ctx, policy, status)
	// 4. start new replication generation
	generation := r.replicationGenerationStore.WithExecutor(tx).IncrementOp(ctx, uid)

	if err := tx.Exec(ctx); err != nil {
		return 0, fmt.Errorf("unable to execute transaction: %w", err)
	}
	return generation.Get()
}

func (r *policySvc) DeleteUserReplication(ctx context.Context, policy entity.UserReplicationPolicy) error {
	if err := policy.Validate(); err != nil {
		return fmt.Errorf("unable to validate user replication policy: %w", err)
	}
	// cannot delete if switch exists
	_, err := r.userReplicationSwitchStore.Get(ctx, policy.User)
	switch {
	case err == nil:
		return fmt.Errorf("%w: cannot delete user replication with replication switch. Delete the switch first", dom.ErrInvalidArg)
	case errors.Is(err, dom.ErrNotFound):
		// not found, good
		break
	default:
		return fmt.Errorf("unable to check existing user replication switch: %w", err)
	}
	// check if policy exists
	uid := entity.UniversalFromUserReplication(policy)
	_, err = r.userReplicationStatusStore.GetOp(ctx, policy).Get()
	if errors.Is(err, dom.ErrNotFound) {
		if err := tasks.StopAndPurgeReplicationQueues(ctx, r.queueSvc, uid); err != nil {
			return fmt.Errorf("unable to remove queues of deleted replication: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("unable to get existing replication status: %w", err)
	}

	// delete
	tx := r.userReplicationPolicyStore.TxExecutor()
	// 1. delete replication policy
	_ = r.userReplicationPolicyStore.WithExecutor(tx).RemoveOp(ctx, policy)
	// we do NOT delete user-level routing.
	// user may be deleting replication after successful switch.
	// or in case if routing was set manually.
	// 2. start new replication generation to drop already created tasks
	_ = r.replicationGenerationStore.WithExecutor(tx).IncrementOp(ctx, uid)

	if err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("unable to execute transaction: %w", err)
	}
	if err := tasks.StopAndPurgeReplicationQueues(ctx, r.queueSvc, uid); err != nil {
		return fmt.Errorf("unable to delete replication queues, retry delete: %w", err)
	}
	return nil
}

func (r *policySvc) DeleteReplicationStatus(ctx context.Context, id entity.UniversalReplicationID) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("delete replication status: unable to validate replication id: %w", err)
	}
	tx := r.bucketReplicationStatusStore.TxExecutor()
	if bucketPolicy, ok := id.AsBucketID(); ok {
		_ = r.bucketReplicationStatusStore.WithExecutor(tx).DeleteOp(ctx, bucketPolicy)
	} else if userPolicy, ok := id.AsUserID(); ok {
		_ = r.userReplicationStatusStore.WithExecutor(tx).DeleteOp(ctx, userPolicy)
	}
	if err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("unable to delete replication status: %w", err)
	}
	return nil
}

func (r *policySvc) ValidateBucketReplicationCreation(ctx context.Context, policy entity.BucketReplicationPolicy) error {
	if err := policy.Validate(); err != nil {
		return fmt.Errorf("unable to validate bucket replication policy: %w", err)
	}
	// check if already exists
	_, err := r.bucketReplicationStatusStore.GetOp(ctx, policy).Get()
	switch {
	case err == nil:
		return fmt.Errorf("%w: replication already exists, delete it first", dom.ErrAlreadyExists)
	case errors.Is(err, dom.ErrNotFound):
		// not found, good
		break
	default:
		return fmt.Errorf("unable to check existing replication status: %w", err)
	}
	if !r.disableProxy {
		// check if routing match
		uid := entity.UniversalFromBucketReplication(policy)
		routeTo, err := r.getRoutingForReplication(ctx, uid)
		if err != nil {
			return fmt.Errorf("unable to get routing for bucket replication: %w", err)
		}
		if routeTo != policy.FromStorage {
			return fmt.Errorf("%w: unable to create bucket %s replication from %s because it is different from routing %s", dom.ErrInvalidArg, policy.User, policy.FromStorage, routeTo)
		}
	}
	source, err := r.bucketReplicationPolicyStore.GetSourceStorage(ctx, policy.LookupID())
	switch {
	case errors.Is(err, dom.ErrNotFound):
	case err != nil:
		return fmt.Errorf("unable to get existing bucket replication source: %w", err)
	case source != policy.FromStorage:
		return fmt.Errorf("%w: unable to create bucket %s replication from %s because it already has replication from %s", dom.ErrInvalidArg, policy.FromBucket, policy.FromStorage, source)
	}
	// check if there are existing user replications for this user
	userReplicationExists, err := r.hasUserReplication(ctx, policy.User)
	if err != nil {
		return fmt.Errorf("unable to check existing user replications: %w", err)
	}
	if userReplicationExists {
		return fmt.Errorf("%w: unable to create bucket replication when there are existing user replications", dom.ErrInvalidArg)
	}
	// status outlives the policy until delete completes; a retried delete would wipe the new replication's metadata
	userStatuses, err := r.userReplicationStatusStore.List(ctx)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to list user replications: %w", err)
	}
	for id, status := range userStatuses {
		if id.User == policy.User && !status.IsArchived {
			return fmt.Errorf("%w: unable to create bucket replication: delete of user replication to %s is not complete, retry it", dom.ErrInvalidArg, id.ToStorage)
		}
	}

	// check if replication switch already exists
	userSwitch, err := r.bucketReplicationSwitchStore.Get(ctx, policy.LookupID())
	switch {
	case err == nil:
		return fmt.Errorf("%w: cannot have multiple bucket replications when bucket replication switch exists: %s", dom.ErrInvalidArg, userSwitch.ReplicationIDStr)
	case errors.Is(err, dom.ErrNotFound):
		// not found, good
		break
	default:
		return fmt.Errorf("unable to check existing bucket replication switch: %w", err)
	}
	// check if bucket already used as destination to avoid many-to-one writes from other replications
	// we check it only for bucket-level replications because because of custom destination bucket name
	inUse, err := r.bucketReplicationPolicyStore.IsDestinationInUse(ctx, policy)
	if err != nil {
		return fmt.Errorf("unable to check existing replications for destination bucket: %w", err)
	}
	if inUse {
		return fmt.Errorf("%w: cannot use bucket %s as destination because it is already used in another replication", dom.ErrInvalidArg, policy.ToBucket)
	}
	// status outlives the policy until delete completes; a retried delete would unblock this destination
	bucketStatuses, err := r.bucketReplicationStatusStore.List(ctx, policy.User)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to list bucket replications: %w", err)
	}
	for id, status := range bucketStatuses {
		if !status.IsArchived && id.Destination() == policy.Destination() {
			return fmt.Errorf("%w: cannot use bucket %s as destination: delete of bucket %s replication is not complete, retry it", dom.ErrInvalidArg, policy.ToBucket, id.FromBucket)
		}
	}
	reverse := entity.NewBucketReplicationPolicy(policy.User, policy.ToStorage, policy.ToBucket, policy.FromStorage, policy.FromBucket)
	sourceIsDestination, err := r.bucketReplicationPolicyStore.IsDestinationInUse(ctx, reverse)
	if err != nil {
		return fmt.Errorf("unable to check existing replications for source bucket: %w", err)
	}
	if sourceIsDestination {
		return fmt.Errorf("%w: cannot use bucket %s as source because it is a destination of another replication", dom.ErrInvalidArg, policy.FromBucket)
	}
	return nil
}

func (r *policySvc) AddBucketReplicationPolicy(ctx context.Context, policy entity.BucketReplicationPolicy, opts entity.ReplicationOptions) (int64, error) {
	if err := r.ValidateBucketReplicationCreation(ctx, policy); err != nil {
		return 0, err
	}
	uid := entity.UniversalFromBucketReplication(policy)
	tx := r.bucketReplicationPolicyStore.TxExecutor()
	// 1. set explicit bucket-level routing
	if !r.disableProxy {
		_ = r.bucketRoutingStore.WithExecutor(tx).SetOp(ctx, policy.RoutingID(), policy.FromStorage)
	}
	// 2. add replication policy
	_ = r.bucketReplicationPolicyStore.WithExecutor(tx).AddOp(ctx, policy)
	// 3. add replication status
	status := entity.StatusFromOptions(opts)
	status.DisableProxy = r.disableProxy
	_ = r.bucketReplicationStatusStore.WithExecutor(tx).AddOp(ctx, policy, status)
	// 4. block routing for custom destination bucket to avoid many-to-one writes from proxy
	if !r.disableProxy && policy.ToBucket != policy.FromBucket {
		_ = r.bucketRoutingStore.WithExecutor(tx).BlockOp(ctx, entity.NewBucketRoutingPolicyID(policy.User, policy.ToBucket))
	}
	// 5. start new replication generation
	generation := r.replicationGenerationStore.WithExecutor(tx).IncrementOp(ctx, uid)

	if err := tx.Exec(ctx); err != nil {
		return 0, fmt.Errorf("unable to execute transaction: %w", err)
	}
	return generation.Get()
}

func (r *policySvc) DeleteBucketReplication(ctx context.Context, policy entity.BucketReplicationPolicy) error {
	if err := policy.Validate(); err != nil {
		return fmt.Errorf("unable to validate bucket replication policy: %w", err)
	}
	// cannot delete if switch exists
	_, err := r.bucketReplicationSwitchStore.Get(ctx, policy.LookupID())
	switch {
	case err == nil:
		return fmt.Errorf("%w: cannot delete bucket replication with replication switch. Delete the switch first", dom.ErrInvalidArg)
	case errors.Is(err, dom.ErrNotFound):
		// not found, good
		break
	default:
		return fmt.Errorf("unable to check existing bucket replication switch: %w", err)
	}
	// check if policy exists
	uid := entity.UniversalFromBucketReplication(policy)
	_, err = r.bucketReplicationStatusStore.GetOp(ctx, policy).Get()
	if errors.Is(err, dom.ErrNotFound) {
		if err := tasks.StopAndPurgeReplicationQueues(ctx, r.queueSvc, uid); err != nil {
			return fmt.Errorf("unable to remove queues of deleted replication: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("unable to get existing replication status: %w", err)
	}

	// delete
	tx := r.bucketReplicationPolicyStore.TxExecutor()
	// 1. delete replication policy
	_ = r.bucketReplicationPolicyStore.WithExecutor(tx).RemoveOp(ctx, policy)
	// 2. unblock routing for custom destination bucket
	// also without proxy: replication may have been created with proxy, no-op otherwise
	if policy.ToBucket != policy.FromBucket {
		_ = r.bucketRoutingStore.WithExecutor(tx).UnblockOp(ctx, entity.NewBucketRoutingPolicyID(policy.User, policy.ToBucket))
	}
	// 3. start new replication generation to drop already created tasks
	_ = r.replicationGenerationStore.WithExecutor(tx).IncrementOp(ctx, uid)

	if err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("unable to execute transaction: %w", err)
	}
	if err := tasks.StopAndPurgeReplicationQueues(ctx, r.queueSvc, uid); err != nil {
		return fmt.Errorf("unable to delete replication queues, retry delete: %w", err)
	}
	return nil
}

func (r *policySvc) ListBucketReplicationsInfo(ctx context.Context, user string) (map[entity.BucketReplicationPolicy]entity.ReplicationStatusExtended, error) {
	// get all statuses
	statuses, err := r.bucketReplicationStatusStore.List(ctx, user)
	if err != nil {
		return nil, err
	}
	// fetch switches in batch
	batch := r.bucketReplicationSwitchStore.TxExecutor()
	inBatch := r.bucketReplicationSwitchStore.WithExecutor(batch)
	switches := make(map[entity.BucketReplicationPolicy]store.OperationResult[entity.ReplicationSwitchInfo], len(statuses))
	for policy := range statuses {
		switches[policy] = inBatch.GetOp(ctx, policy.LookupID())
	}
	_ = batch.Exec(ctx)

	// fill results
	result := make(map[entity.BucketReplicationPolicy]entity.ReplicationStatusExtended, len(statuses))
	for policy, status := range statuses {
		switchInfo, err := switches[policy].Get()
		if err != nil && !errors.Is(err, dom.ErrNotFound) {
			return nil, fmt.Errorf("unable to get existing bucket replication switch: %w", err)
		}
		var switchInfoPtr *entity.ReplicationSwitchInfo
		if err == nil {
			switchInfoPtr = &switchInfo
		}
		extendedStatus, err := r.fillExtendedReplicationStatus(ctx, entity.UniversalFromBucketReplication(policy), &status, switchInfoPtr)
		if err != nil {
			return nil, fmt.Errorf("unable to fill extended status for policy %#v: %w", policy, err)
		}
		result[policy] = extendedStatus
	}
	return result, nil
}

func (r *policySvc) ListUserReplicationsInfo(ctx context.Context) (map[entity.UserReplicationPolicy]entity.ReplicationStatusExtended, error) {
	// get all statuses
	statuses, err := r.userReplicationStatusStore.List(ctx)
	if err != nil {
		return nil, err
	}
	// fetch switches in batch
	batch := r.userReplicationSwitchStore.TxExecutor()
	inBatch := r.userReplicationSwitchStore.WithExecutor(batch)
	switches := make(map[entity.UserReplicationPolicy]store.OperationResult[entity.ReplicationSwitchInfo], len(statuses))
	for policy := range statuses {
		switches[policy] = inBatch.GetOp(ctx, policy.User)
	}
	_ = batch.Exec(ctx)

	// fill results
	result := make(map[entity.UserReplicationPolicy]entity.ReplicationStatusExtended, len(statuses))
	for policy, status := range statuses {
		switchInfo, err := switches[policy].Get()
		if err != nil && !errors.Is(err, dom.ErrNotFound) {
			return nil, fmt.Errorf("unable to get existing user replication switch: %w", err)
		}
		var switchInfoPtr *entity.ReplicationSwitchInfo
		if err == nil {
			switchInfoPtr = &switchInfo
		}
		extendedStatus, err := r.fillExtendedReplicationStatus(ctx, entity.UniversalFromUserReplication(policy), &status, switchInfoPtr)
		if err != nil {
			return nil, fmt.Errorf("unable to fill extended status for policy %#v: %w", policy, err)
		}
		result[policy] = extendedStatus
	}
	return result, nil
}

func (r *policySvc) IsUserReplicationExists(ctx context.Context, user string) (bool, error) {
	return r.userReplicationStatusStore.Exists(ctx, user)
}

// Zero-downtime switch removes replication policy when it starts,
// but the replication is active until the switch is done.
func (r *policySvc) hasUserReplication(ctx context.Context, user string) (bool, error) {
	policies, err := r.userReplicationPolicyStore.Get(ctx, user)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return false, err
	}
	if len(policies) != 0 {
		return true, nil
	}
	return r.userReplicationSwitchStore.IsZeroDowntimeActiveOp(ctx, user).Get()
}

func (r *policySvc) hasBucketReplication(ctx context.Context, id entity.BucketReplicationPolicyID) (bool, error) {
	policies, err := r.bucketReplicationPolicyStore.Get(ctx, id)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return false, err
	}
	if len(policies) != 0 {
		return true, nil
	}
	return r.bucketReplicationSwitchStore.IsZeroDowntimeActiveOp(ctx, id).Get()
}

func (r *policySvc) hasBucketReplicationForUser(ctx context.Context, user string) (bool, error) {
	exists, err := r.bucketReplicationPolicyStore.ExistsForUser(ctx, user)
	if err != nil || exists {
		return exists, err
	}
	return r.bucketReplicationSwitchStore.IsZeroDowntimeActiveForUserOp(ctx, user).Get()
}

func (r *policySvc) archieveReplicationStatusInTx(ctx context.Context, tx store.Executor[redis.Pipeliner], policy entity.UniversalReplicationID) {
	if bucketPolicy, ok := policy.AsBucketID(); ok {
		_ = r.bucketReplicationStatusStore.WithExecutor(tx).ArchieveOp(ctx, bucketPolicy)
	} else if userPolicy, ok := policy.AsUserID(); ok {
		_ = r.userReplicationStatusStore.WithExecutor(tx).ArchieveOp(ctx, userPolicy)
	} else {
		// should never happen
		panic(fmt.Sprintf("unknown policy type %s", policy.AsString()))
	}
}

func (r *policySvc) removeReplicationPolicyInTx(ctx context.Context, tx store.Executor[redis.Pipeliner], policy entity.UniversalReplicationID) {
	if bucketPolicy, ok := policy.AsBucketID(); ok {
		_ = r.bucketReplicationPolicyStore.WithExecutor(tx).RemoveOp(ctx, bucketPolicy)
	} else if userPolicy, ok := policy.AsUserID(); ok {
		_ = r.userReplicationPolicyStore.WithExecutor(tx).RemoveOp(ctx, userPolicy)
	} else {
		// should never happen
		panic(fmt.Sprintf("unknown policy type %s", policy.AsString()))
	}
}

func (r *policySvc) createReplicationPolicyInTx(ctx context.Context, tx store.Executor[redis.Pipeliner], policy entity.UniversalReplicationID, status entity.ReplicationStatus) {
	if bucketPolicy, ok := policy.AsBucketID(); ok {
		_ = r.bucketReplicationPolicyStore.WithExecutor(tx).AddOp(ctx, bucketPolicy)
		_ = r.bucketReplicationStatusStore.WithExecutor(tx).AddOp(ctx, bucketPolicy, status)
	} else if userPolicy, ok := policy.AsUserID(); ok {
		_ = r.userReplicationPolicyStore.WithExecutor(tx).AddOp(ctx, userPolicy)
		_ = r.userReplicationStatusStore.WithExecutor(tx).AddOp(ctx, userPolicy, status)
	} else {
		// should never happen
		panic(fmt.Sprintf("unknown policy type %s", policy.AsString()))
	}
}

func (r *policySvc) updateReplicationOptionsInTx(ctx context.Context, tx store.Executor[redis.Pipeliner], policy entity.UniversalReplicationID, status entity.ReplicationStatus) {
	if bucketPolicy, ok := policy.AsBucketID(); ok {
		_ = r.bucketReplicationStatusStore.WithExecutor(tx).UpdateOptionsOp(ctx, bucketPolicy, status)
	} else if userPolicy, ok := policy.AsUserID(); ok {
		_ = r.userReplicationStatusStore.WithExecutor(tx).UpdateOptionsOp(ctx, userPolicy, status)
	} else {
		// should never happen
		panic(fmt.Sprintf("unknown policy type %s", policy.AsString()))
	}
}
