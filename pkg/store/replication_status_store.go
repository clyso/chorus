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

package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
)

/*
Replication status stores historical information about replication jobs.
- Status is NOT USED by chorus business logic, it is only used for monitoring and reporting purposes.
- Status cannot be changed directly - it is updated by replication workers during replication process.
- Replication options stored in the status are the exception: workers apply them to replication tasks,
  and the API can change them. The schedule option is applied by the replication schedule task,
  which compares it with created_at and init_started_at.
- Status is deleted together with its replication policy. A switch archives the status of the replication it replaces
  instead of deleting it.

The index is used to list all statuses, archived ones included.

Following Redis structures are used to store replication status:

1. User replication status index stored in a global Redis Set.
Key: p:repl_user_status_index
Value: { "<user>:<from_storage>:<to_storage>", ... }

2. User replication status stored in a Redis Hash.
Key: p:repl_status_user:<user>:<from_storage>:<to_storage>
Value: { key: value, ... }

3. Bucket replication status index stored in a per-user Redis Set.
Key: p:repl_bucket_status_index:<user>
Value: { "<user>:<from_storage>:<to_storage>:<from_bucket>:<to_bucket>", ... }

4. Bucket replication status stored in a Redis Hash.
Key: p:repl_status_bucket:<user>:<from_storage>:<to_storage>:<from_bucket>:<to_bucket>
Value: { key: value, ... }

Fields used by restart and restore. A run is one pass of the initial replication:
- mode: 0 - migration, also if not set; 1 - backup; 2 - restore: runs of a backup copy from destination to source.
  Only a backup can change its mode, between 1 and 2.
- schedule: cron expression of scheduled restarts. Not set if there is no schedule.
- init_started_at: start time of the current run. Not set or before created_at if it is the first one, which starts at created_at.
- init_done_at: time when the init list and copy queues were found drained. Set by the replication schedule task,
  removed when a new run starts. Set it only under the replication lock: during a restart the queues look drained
  before the first task is enqueued.

5. Past runs stored in Redis Lists, the oldest first. The list is bounded by worker config, deleted together with
the status and kept on archive.
a) User replication init history:
Key: p:repl_init_user_history:<user>:<from_storage>:<to_storage>
Value: [ "mode: <migration, backup or restore>, started_at: <time>, init_done_at: <time or empty>, init_obj_failed: <n>, init_list_failed: <n>", ... ]

b) Bucket replication init history:
Key: p:repl_init_bucket_history:<user>:<from_storage>:<to_storage>:<from_bucket>:<to_bucket>
Value: same as for user replication

*/

type BucketReplicationStatusStore struct {
	// Per-user bucket replication status index
	// Key: p:repl_bucket_status_index:<user>
	// Value: set of entity.BucketReplicationPolicy
	index *RedisIDKeySet[string, entity.BucketReplicationPolicy]
	// Hash with bucket replications status info
	// Key: p:repl_status_bucket:<user>:<from_storage>:<to_storage>:<from_bucket>:<to_bucket>
	// Value: hash of entity.ReplicationStatus fields
	status *RedisIDKeyHash[entity.BucketReplicationPolicy, entity.ReplicationStatus]
	// List with bucket replication init runs
	// Key: p:repl_init_bucket_history:<user>:<from_storage>:<to_storage>:<from_bucket>:<to_bucket>
	// Value: [ "mode: ..., started_at: ..., init_done_at: ...", ... ]
	initHistory *RedisIDKeyList[entity.BucketReplicationPolicy, string]
}

func NewBucketReplicationStatusStore(client redis.Cmdable) *BucketReplicationStatusStore {
	return &BucketReplicationStatusStore{
		index: NewRedisIDKeySet[string, entity.BucketReplicationPolicy](
			client, "p:repl_bucket_status_index",
			StringToSingleTokenConverter, SingleTokenToStringConverter,
			BucketReplicationPolicyToStringConverter, StringToBucketReplicationPolicyConverter),
		status: NewRedisIDKeyHash[entity.BucketReplicationPolicy, entity.ReplicationStatus](
			client, "p:repl_status_bucket",
			BucketReplicationPolicyToTokensConverter, TokensToBucketReplicationPolicyConverter),
		initHistory: NewRedisIDKeyList[entity.BucketReplicationPolicy, string](
			client, "p:repl_init_bucket_history",
			BucketReplicationPolicyToTokensConverter, TokensToBucketReplicationPolicyConverter,
			StringValueConverter, StringValueConverter),
	}
}

func (r *BucketReplicationStatusStore) WithExecutor(exec Executor[redis.Pipeliner]) *BucketReplicationStatusStore {
	return NewBucketReplicationStatusStore(exec.Get())
}

func (r *BucketReplicationStatusStore) TxExecutor() Executor[redis.Pipeliner] {
	return r.index.TxExecutor()
}

func (r *BucketReplicationStatusStore) GetOp(ctx context.Context, id entity.BucketReplicationPolicy) OperationResult[entity.ReplicationStatus] {
	return r.status.GetOp(ctx, id)
}

// ListIDs returns IDs of all bucket replications of the user, archived ones included.
func (r *BucketReplicationStatusStore) ListIDs(ctx context.Context, user string) ([]entity.BucketReplicationPolicy, error) {
	return r.index.Get(ctx, user)
}

func (r *BucketReplicationStatusStore) List(ctx context.Context, user string) (map[entity.BucketReplicationPolicy]entity.ReplicationStatus, error) {
	policies, err := r.index.Get(ctx, user)
	if err != nil {
		return nil, fmt.Errorf("unable to list bucket replication policies from index: %w", err)
	}
	if len(policies) == 0 {
		return nil, dom.ErrNotFound
	}
	// fetch all statuses in a batch
	statuses := make(map[entity.BucketReplicationPolicy]OperationResult[entity.ReplicationStatus], len(policies))
	batch := r.status.GroupExecutor()
	inBatch := r.WithExecutor(batch)
	for _, p := range policies {
		statuses[p] = inBatch.status.GetOp(ctx, p)
	}
	_ = batch.Exec(ctx)
	// collect results
	result := make(map[entity.BucketReplicationPolicy]entity.ReplicationStatus, len(policies))
	for id, statusRes := range statuses {
		status, err := statusRes.Get()
		if err != nil {
			return nil, fmt.Errorf("unable to get bucket replication status for policy %+v: %w", id, err)
		}
		result[id] = status
	}
	return result, nil
}

// AddOp removes init_done_at and the init history of an archived replication with the same ID.
func (r *BucketReplicationStatusStore) AddOp(ctx context.Context, id entity.BucketReplicationPolicy, status entity.ReplicationStatus) OperationStatus {
	status.CreatedAt = entity.TimeNow()
	res := map[string]OperationStatus{}
	res["remove archived init_done_at"] = r.status.DelFieldOp(ctx, id, "init_done_at").Status()
	res["remove archived init history"] = r.initHistory.DropOp(ctx, id).Status()
	res["add index"] = r.index.AddOp(ctx, id.User, id).Status()
	res["add info"] = r.status.SetOp(ctx, id, status)
	return JoinRedisOperationStatusWithMessages("add bucket replication status", res)
}

// UpdateOptionsOp writes the replication options of status and removes the ones that are nil. Other status fields are not changed.
func (r *BucketReplicationStatusStore) UpdateOptionsOp(ctx context.Context, id entity.BucketReplicationPolicy, status entity.ReplicationStatus) OperationStatus {
	return updateOptionsOp(ctx, r.status, id, status)
}

// IncrementFieldOp returns dom.ErrNotFound if the status does not exist.
func (r *BucketReplicationStatusStore) IncrementFieldOp(ctx context.Context, id entity.BucketReplicationPolicy, field string, value int64) OperationResult[int64] {
	return r.status.IncrementFieldByNIfExistsOp(ctx, id, field, value)
}

// StartRunOp subtracts only the failures in prev: ones counted after prev was read are kept.
// History keeps the last historySize entries, all if it is 0.
func (r *BucketReplicationStatusStore) StartRunOp(ctx context.Context, id entity.BucketReplicationPolicy, prev entity.ReplicationStatus, historySize int) OperationStatus {
	return startRunOp(ctx, r.status, r.initHistory, id, prev, historySize)
}

// SetInitDoneOp returns dom.ErrNotFound if the status does not exist.
func (r *BucketReplicationStatusStore) SetInitDoneOp(ctx context.Context, id entity.BucketReplicationPolicy) OperationStatus {
	return r.status.SetFieldIfExistsOp(ctx, id, "init_done_at", entity.TimeNow())
}

// SetModeOp also resets the failure counters, with one failed listing left until the first task exists. Returns dom.ErrNotFound if the status does not exist.
func (r *BucketReplicationStatusStore) SetModeOp(ctx context.Context, id entity.BucketReplicationPolicy, mode entity.ReplicationMode) OperationStatus {
	return setModeOp(ctx, r.status, id, mode)
}

func (r *BucketReplicationStatusStore) GetInitHistoryOp(ctx context.Context, id entity.BucketReplicationPolicy) OperationResult[[]string] {
	return r.initHistory.GetAllOp(ctx, id)
}

func (r *BucketReplicationStatusStore) ArchieveOp(ctx context.Context, id entity.BucketReplicationPolicy) OperationStatus {
	res := map[string]OperationStatus{}
	res["set archived"] = r.status.SetFieldOp(ctx, id, "archived", true).Status()
	res["set archivedAt"] = r.status.SetFieldOp(ctx, id, "archived_at", entity.TimeNow()).Status()
	return JoinRedisOperationStatusWithMessages("archive bucket replication status", res)
}
func (r *BucketReplicationStatusStore) DeleteOp(ctx context.Context, id entity.BucketReplicationPolicy) OperationStatus {
	res := map[string]OperationStatus{}
	res["remove index"] = r.index.RemoveOp(ctx, id.User, id).Status()
	res["remove info"] = r.status.DropOp(ctx, id).Status()
	res["remove init history"] = r.initHistory.DropOp(ctx, id).Status()
	return JoinRedisOperationStatusWithMessages("delete bucket replication status", res)
}

type UserReplicationStatusStore struct {
	// Global user replication status index
	// Key: p:repl_user_status_index
	// Value: set of entity.UserReplicationPolicy
	index *RedisIDKeySet[string, entity.UserReplicationPolicy]
	// Hash with user replications status info
	// Key: p:repl_status_user:<user>:<from_storage>:<to_storage>
	// Value: hash of entity.ReplicationStatus fields
	status *RedisIDKeyHash[entity.UserReplicationPolicy, entity.ReplicationStatus]
	// List with user replication init runs
	// Key: p:repl_init_user_history:<user>:<from_storage>:<to_storage>
	// Value: [ "mode: ..., started_at: ..., init_done_at: ...", ... ]
	initHistory *RedisIDKeyList[entity.UserReplicationPolicy, string]
}

func NewUserReplicationStatusStore(client redis.Cmdable) *UserReplicationStatusStore {
	return &UserReplicationStatusStore{
		index: NewRedisIDKeySet[string, entity.UserReplicationPolicy](
			client, "p:repl_user_status_index",
			StringToSingleTokenConverter, SingleTokenToStringConverter,
			UserReplicationPolicyToStringConverter, StringToUserReplicationPolicyConverter),
		status: NewRedisIDKeyHash[entity.UserReplicationPolicy, entity.ReplicationStatus](
			client, "p:repl_status_user",
			UserReplicationPolicyToTokensConverter, TokensToUserReplicationPolicy),
		initHistory: NewRedisIDKeyList[entity.UserReplicationPolicy, string](
			client, "p:repl_init_user_history",
			UserReplicationPolicyToTokensConverter, TokensToUserReplicationPolicy,
			StringValueConverter, StringValueConverter),
	}
}

func (r *UserReplicationStatusStore) WithExecutor(exec Executor[redis.Pipeliner]) *UserReplicationStatusStore {
	return NewUserReplicationStatusStore(exec.Get())
}

func (r *UserReplicationStatusStore) TxExecutor() Executor[redis.Pipeliner] {
	return r.index.TxExecutor()
}

// -------------------------------- Methods --------------------------------

func (r *UserReplicationStatusStore) GetOp(ctx context.Context, id entity.UserReplicationPolicy) OperationResult[entity.ReplicationStatus] {
	return r.status.GetOp(ctx, id)
}

// ListIDs returns IDs of all user replications, archived ones included.
func (r *UserReplicationStatusStore) ListIDs(ctx context.Context) ([]entity.UserReplicationPolicy, error) {
	return r.index.Get(ctx, "")
}

func (r *UserReplicationStatusStore) List(ctx context.Context) (map[entity.UserReplicationPolicy]entity.ReplicationStatus, error) {
	policies, err := r.index.Get(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("unable to list user replication policies from index: %w", err)
	}
	if len(policies) == 0 {
		return nil, dom.ErrNotFound
	}
	// fetch all statuses in a batch
	statuses := make(map[entity.UserReplicationPolicy]OperationResult[entity.ReplicationStatus], len(policies))
	batch := r.status.GroupExecutor()
	inBatch := r.WithExecutor(batch)
	for _, p := range policies {
		statuses[p] = inBatch.status.GetOp(ctx, p)
	}
	_ = batch.Exec(ctx)
	// collect results
	result := make(map[entity.UserReplicationPolicy]entity.ReplicationStatus, len(policies))
	for id, statusRes := range statuses {
		status, err := statusRes.Get()
		if err != nil {
			return nil, fmt.Errorf("unable to get user replication status for policy %+v: %w", id, err)
		}
		result[id] = status
	}
	return result, nil
}

// returns true if there is at least one user-replication for given user
func (r *UserReplicationStatusStore) Exists(ctx context.Context, user string) (bool, error) {
	policies, err := r.index.Get(ctx, "")
	if err != nil {
		return false, fmt.Errorf("unable to list user replication policies from index: %w", err)
	}
	for _, v := range policies {
		if v.User == user {
			return true, nil
		}
	}
	return false, nil
}

// AddOp removes init_done_at and the init history of an archived replication with the same ID.
func (r *UserReplicationStatusStore) AddOp(ctx context.Context, id entity.UserReplicationPolicy, status entity.ReplicationStatus) OperationStatus {
	status.CreatedAt = entity.TimeNow()
	res := map[string]OperationStatus{}
	res["remove archived init_done_at"] = r.status.DelFieldOp(ctx, id, "init_done_at").Status()
	res["remove archived init history"] = r.initHistory.DropOp(ctx, id).Status()
	res["add index"] = r.index.AddOp(ctx, "", id).Status()
	res["add info"] = r.status.SetOp(ctx, id, status)
	return JoinRedisOperationStatusWithMessages("add user replication status", res)
}

// UpdateOptionsOp writes the replication options of status and removes the ones that are nil. Other status fields are not changed.
func (r *UserReplicationStatusStore) UpdateOptionsOp(ctx context.Context, id entity.UserReplicationPolicy, status entity.ReplicationStatus) OperationStatus {
	return updateOptionsOp(ctx, r.status, id, status)
}

// IncrementFieldOp returns dom.ErrNotFound if the status does not exist.
func (r *UserReplicationStatusStore) IncrementFieldOp(ctx context.Context, id entity.UserReplicationPolicy, field string, value int64) OperationResult[int64] {
	return r.status.IncrementFieldByNIfExistsOp(ctx, id, field, value)
}

// StartRunOp subtracts only the failures in prev: ones counted after prev was read are kept.
// History keeps the last historySize entries, all if it is 0.
func (r *UserReplicationStatusStore) StartRunOp(ctx context.Context, id entity.UserReplicationPolicy, prev entity.ReplicationStatus, historySize int) OperationStatus {
	return startRunOp(ctx, r.status, r.initHistory, id, prev, historySize)
}

// SetInitDoneOp returns dom.ErrNotFound if the status does not exist.
func (r *UserReplicationStatusStore) SetInitDoneOp(ctx context.Context, id entity.UserReplicationPolicy) OperationStatus {
	return r.status.SetFieldIfExistsOp(ctx, id, "init_done_at", entity.TimeNow())
}

// SetModeOp also resets the failure counters, with one failed listing left until the first task exists. Returns dom.ErrNotFound if the status does not exist.
func (r *UserReplicationStatusStore) SetModeOp(ctx context.Context, id entity.UserReplicationPolicy, mode entity.ReplicationMode) OperationStatus {
	return setModeOp(ctx, r.status, id, mode)
}

func (r *UserReplicationStatusStore) GetInitHistoryOp(ctx context.Context, id entity.UserReplicationPolicy) OperationResult[[]string] {
	return r.initHistory.GetAllOp(ctx, id)
}

func (r *UserReplicationStatusStore) ArchieveOp(ctx context.Context, id entity.UserReplicationPolicy) OperationStatus {
	res := map[string]OperationStatus{}
	res["set archived"] = r.status.SetFieldOp(ctx, id, "archived", true).Status()
	res["set archivedAt"] = r.status.SetFieldOp(ctx, id, "archived_at", entity.TimeNow()).Status()
	return JoinRedisOperationStatusWithMessages("archive user replication status", res)
}

func (r *UserReplicationStatusStore) DeleteOp(ctx context.Context, id entity.UserReplicationPolicy) OperationStatus {
	res := map[string]OperationStatus{}
	res["remove index"] = r.index.RemoveOp(ctx, "", id).Status()
	res["remove info"] = r.status.DropOp(ctx, id).Status()
	res["remove init history"] = r.initHistory.DropOp(ctx, id).Status()
	return JoinRedisOperationStatusWithMessages("delete user replication status", res)
}

func startRunOp[ID any](ctx context.Context, hash *RedisIDKeyHash[ID, entity.ReplicationStatus], history *RedisIDKeyList[ID, string],
	id ID, prev entity.ReplicationStatus, historySize int) OperationStatus {
	res := map[string]OperationStatus{}
	res["set init_started_at"] = hash.SetFieldIfExistsOp(ctx, id, "init_started_at", entity.TimeNow())
	res["reset init_obj_failed"] = hash.IncrementFieldByNIfExistsOp(ctx, id, "init_obj_failed", -prev.InitObjFailed).Status()
	res["reset init_list_failed"] = hash.IncrementFieldByNIfExistsOp(ctx, id, "init_list_failed", -prev.InitListFailed).Status()
	res["remove init_done_at"] = hash.DelFieldOp(ctx, id, "init_done_at").Status()

	initDoneAt := ""
	if prev.InitDoneAt != nil {
		initDoneAt = prev.InitDoneAt.Format(time.RFC3339)
	}
	entry := fmt.Sprintf("mode: %s, started_at: %s, init_done_at: %s, init_obj_failed: %d, init_list_failed: %d",
		prev.Mode, prev.RunStartedAt().Format(time.RFC3339), initDoneAt, prev.InitObjFailed, prev.InitListFailed)
	res["add init history"] = history.AddRightOp(ctx, id, entry)
	res["trim init history"] = history.TrimLeftOp(ctx, id, historySize)
	return JoinRedisOperationStatusWithMessages("start replication run", res)
}

func setModeOp[ID any](ctx context.Context, hash *RedisIDKeyHash[ID, entity.ReplicationStatus], id ID, mode entity.ReplicationMode) OperationStatus {
	res := map[string]OperationStatus{}
	res["set mode"] = hash.SetFieldIfExistsOp(ctx, id, "mode", mode)
	res["reset init_obj_failed"] = hash.SetFieldIfExistsOp(ctx, id, "init_obj_failed", 0)
	res["reset events_failed"] = hash.SetFieldIfExistsOp(ctx, id, "events_failed", 0)
	res["set init_list_failed"] = hash.SetFieldIfExistsOp(ctx, id, "init_list_failed", 1)
	return JoinRedisOperationStatusWithMessages("set replication mode", res)
}

func updateOptionsOp[ID any](ctx context.Context, hash *RedisIDKeyHash[ID, entity.ReplicationStatus], id ID, status entity.ReplicationStatus) OperationStatus {
	options := map[string]*bool{
		"versioning":          status.Versioning,
		"tagging":             status.Tagging,
		"acl":                 status.ACL,
		"lifecycle":           status.Lifecycle,
		"policy":              status.Policy,
		"preserve_acl_grants": status.PreserveACLGrants,
	}
	res := map[string]OperationStatus{}
	for field, value := range options {
		if value == nil {
			res[field] = hash.DelFieldOp(ctx, id, field).Status()
		} else {
			res[field] = hash.SetFieldOp(ctx, id, field, *value).Status()
		}
	}
	if status.Schedule == nil {
		res["schedule"] = hash.DelFieldOp(ctx, id, "schedule").Status()
	} else {
		res["schedule"] = hash.SetFieldOp(ctx, id, "schedule", *status.Schedule).Status()
	}
	if status.SSE == nil {
		res["sse"] = hash.DelFieldOp(ctx, id, "sse").Status()
	} else {
		res["sse"] = hash.SetFieldOp(ctx, id, "sse", *status.SSE).Status()
	}
	return JoinRedisOperationStatusWithMessages("update replication options", res)
}

// -------------------------------- ID converters --------------------------------
func UniversalReplicationIDToTokensConverter(value entity.UniversalReplicationID) ([]string, error) {
	if err := value.Validate(); err != nil {
		return nil, err
	}
	return value.AsTokens(), nil
}

func TokensToUniversalReplicationID(values []string) (entity.UniversalReplicationID, error) {
	switch len(values) {
	case 3:
		policy := entity.NewUserReplicationPolicy(values[0], values[1], values[2])
		return entity.UniversalFromUserReplication(policy), nil
	case 5:
		policy := entity.BucketReplicationPolicy{
			User:        values[0],
			FromStorage: values[1],
			ToStorage:   values[2],
			FromBucket:  values[3],
			ToBucket:    values[4],
		}
		return entity.UniversalFromBucketReplication(policy), nil
	default:
		return entity.UniversalReplicationID{}, fmt.Errorf("%w: invalid replication ID %q", dom.ErrInternal, strings.Join(values, CKeyPartsDelimiter))
	}
}

func BucketReplicationPolicyToTokensConverter(value entity.BucketReplicationPolicy) ([]string, error) {
	return UniversalReplicationIDToTokensConverter(entity.UniversalFromBucketReplication(value))
}

func TokensToBucketReplicationPolicyConverter(values []string) (entity.BucketReplicationPolicy, error) {
	uid, err := TokensToUniversalReplicationID(values)
	if err != nil {
		return entity.BucketReplicationPolicy{}, err
	}
	bucketID, ok := uid.AsBucketID()
	if !ok {
		return entity.BucketReplicationPolicy{}, fmt.Errorf("unable to convert tokens to BucketReplicationPolicy: %w", dom.ErrInternal)
	}
	return bucketID, nil
}

func UserReplicationPolicyToTokensConverter(value entity.UserReplicationPolicy) ([]string, error) {
	return UniversalReplicationIDToTokensConverter(entity.UniversalFromUserReplication(value))
}

func TokensToUserReplicationPolicy(values []string) (entity.UserReplicationPolicy, error) {
	uid, err := TokensToUniversalReplicationID(values)
	if err != nil {
		return entity.UserReplicationPolicy{}, err
	}
	userID, ok := uid.AsUserID()
	if !ok {
		return entity.UserReplicationPolicy{}, fmt.Errorf("unable to convert tokens to UserReplicationPolicy: %w", dom.ErrInternal)
	}
	return userID, nil
}

func UniversalReplicationIDToStringConverter(value entity.UniversalReplicationID) (string, error) {
	if error := value.Validate(); error != nil {
		return "", error
	}
	return value.AsString(), nil
}

func BucketReplicationPolicyToStringConverter(value entity.BucketReplicationPolicy) (string, error) {
	if error := value.Validate(); error != nil {
		return "", error
	}
	uid := entity.UniversalFromBucketReplication(value)
	return uid.AsString(), nil
}

func StringToBucketReplicationPolicyConverter(value string) (entity.BucketReplicationPolicy, error) {
	uid, err := entity.UniversalIDFromString(value)
	if err != nil {
		return entity.BucketReplicationPolicy{}, err
	}
	bucketID, ok := uid.AsBucketID()
	if !ok {
		return entity.BucketReplicationPolicy{}, fmt.Errorf("unable to convert string to BucketReplicationPolicy: %w", dom.ErrInternal)
	}
	return bucketID, nil
}
