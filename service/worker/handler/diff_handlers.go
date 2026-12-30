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

package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

const diffAlreadyExistsFormat = "%w: diff for this set of storage locations already exists"

type ObjectCopyFunc func(ctx context.Context, id entity.UniversalReplicationID, obj dom.Object) error

type DiffCtrl struct {
	queueSvc  tasks.QueueService
	diffSvc   *DiffSvc
	copyS3    ObjectCopyFunc
	copySwift ObjectCopyFunc
}

func NewDiffCtrl(svc *DiffSvc, copyS3, copySwift ObjectCopyFunc) *DiffCtrl {
	return &DiffCtrl{
		diffSvc:   svc,
		queueSvc:  svc.queueSvc,
		copyS3:    copyS3,
		copySwift: copySwift,
	}
}

func (r *DiffCtrl) HandleDiff(ctx context.Context, t *asynq.Task) error {
	var payload tasks.DiffPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	for idx := range payload.Locations {
		if err := r.queueSvc.EnqueueTask(ctx, tasks.DiffListObjectsPayload{
			DiffID:      payload.DiffID,
			User:        payload.User,
			Index:       idx,
			Versioned:   payload.Versioned,
			IgnoreEtags: payload.IgnoreEtags,
			IgnoreSizes: payload.IgnoreSizes,
		}); err != nil {
			return fmt.Errorf("unable to enqueue diff list task: %w", err)
		}
	}

	return nil
}

func (r *DiffCtrl) HandleDiffList(ctx context.Context, t *asynq.Task) error {
	var payload tasks.DiffListObjectsPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	settings := entity.NewDiffSettings(payload.User, payload.Versioned, payload.IgnoreSizes, payload.IgnoreEtags)
	location := payload.Locations[payload.Index]

	ctx = log.WithStorage(ctx, location.Storage)
	ctx = log.WithBucket(ctx, location.Bucket)

	payloadMaker := func(prefix string) tasks.DiffListVersionsPayload {
		return tasks.DiffListVersionsPayload{
			DiffID:      payload.DiffID,
			User:        payload.User,
			Index:       payload.Index,
			Prefix:      prefix,
			IgnoreEtags: payload.IgnoreEtags,
			IgnoreSizes: payload.IgnoreSizes,
		}
	}

	if err := r.diffSvc.ProduceObjectTasks(ctx, payload.DiffID, settings, location, payload.Prefix, payloadMaker); err != nil {
		return fmt.Errorf("unable to produce object tasks: %w", err)
	}

	return nil
}

func (r *DiffCtrl) HandleDiffListVersions(ctx context.Context, t *asynq.Task) error {
	var payload tasks.DiffListVersionsPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	if err := r.diffSvc.AccountObjectVersions(ctx, payload.DiffID, payload.User,
		payload.Locations[payload.Index], payload.Prefix, payload.IgnoreEtags, payload.IgnoreSizes); err != nil {
		return fmt.Errorf("unable to account object versions: %w", err)
	}

	return nil
}

func (r *DiffCtrl) HandleDiffCollectObjects(ctx context.Context, t *asynq.Task) error {
	var payload tasks.DiffFixCollectObjectsPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	source := payload.Locations[payload.SourceIndex]
	for idx, destination := range payload.Locations {
		if idx == payload.SourceIndex {
			continue
		}

		diffFixID := entity.NewDiffFixID(payload.DiffID, destination)
		if err := r.diffSvc.CollectObjectsToFix(ctx, diffFixID, source, payload.Versioned); err != nil {
			return fmt.Errorf("unable to collect objects to fix: %w", err)
		}

		if err := r.queueSvc.EnqueueTask(ctx, tasks.DiffFixRemoveObjectsPayload{
			DiffID:      payload.DiffID,
			SourceIndex: payload.SourceIndex,
			RemoveIndex: idx,
			StorageType: payload.StorageType,
			Versioned:   payload.Versioned,
			User:        payload.User,
		}); err != nil {
			return fmt.Errorf("unable to enqueue remove diff objects task: %w", err)
		}
	}

	return nil
}

func (r *DiffCtrl) HandleDiffRemoveObjects(ctx context.Context, t *asynq.Task) error {
	var payload tasks.DiffFixRemoveObjectsPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	diffFixID := entity.NewDiffFixID(payload.DiffID, payload.Locations[payload.RemoveIndex])
	if err := r.diffSvc.RemoveDiffObjects(ctx, diffFixID, payload.User, payload.Versioned); err != nil {
		return fmt.Errorf("unable to remove diff objects: %w", err)
	}

	if err := r.queueSvc.EnqueueTask(ctx, tasks.DiffFixEnsureObjectsRemovedPayload(payload)); err != nil {
		return fmt.Errorf("unable to enqueue remove diff objects task: %w", err)
	}

	return nil
}

func (r *DiffCtrl) HandleDiffEnsureObjectsRemoved(ctx context.Context, t *asynq.Task) error {
	var payload tasks.DiffFixEnsureObjectsRemovedPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unable to unmarshal payload: %w: %w", err, asynq.SkipRetry)
	}

	diffFixID := entity.NewDiffFixID(payload.DiffID, payload.Locations[payload.RemoveIndex])
	payloadMaker := func(object string, isDir bool) (any, error) {
		task := tasks.DiffFixCopyPayload{
			DiffID:           payload.DiffID,
			User:             payload.User,
			SourceIndex:      payload.SourceIndex,
			DestinationIndex: payload.RemoveIndex,
			Object:           object,
		}
		switch payload.StorageType {
		case dom.Swift:
			if payload.Versioned {
				return nil, fmt.Errorf("swift versioned objects are not supported: %w", asynq.SkipRetry)
			}
			return tasks.DiffFixSwiftCopyPayload(task), nil
		case dom.S3:
			if payload.Versioned && !isDir {
				return tasks.DiffFixS3ListVersionsPayload(task), nil
			}
			return tasks.DiffFixS3CopyPayload(task), nil
		default:
			return nil, fmt.Errorf("unknown storage type %s: %w", payload.StorageType, asynq.SkipRetry)
		}
	}

	if err := r.diffSvc.EnsureObjectsDeleted(ctx, diffFixID, payload.User, payload.Versioned, payloadMaker); err != nil {
		return fmt.Errorf("unable to ensure that objects are deleted: %w", err)
	}

	return nil
}

type diffFixCopy struct {
	policy entity.BucketReplicationPolicy
	tasks.DiffFixCopyPayload
}

func decodeDiffFixCopy(data []byte) (diffFixCopy, error) {
	var p diffFixCopy
	// Zero selects the first location, so an omitted index must start out of range.
	p.SourceIndex = -1
	p.DestinationIndex = -1
	if err := json.Unmarshal(data, &p.DiffFixCopyPayload); err != nil {
		return diffFixCopy{}, err
	}

	if p.SourceIndex < 0 || p.SourceIndex >= len(p.Locations) ||
		p.DestinationIndex < 0 || p.DestinationIndex >= len(p.Locations) {
		return diffFixCopy{}, fmt.Errorf("%w: invalid diff copy location index", dom.ErrInvalidArg)
	}
	if p.Object == "" {
		return diffFixCopy{}, fmt.Errorf("%w: missing diff copy object", dom.ErrInvalidArg)
	}

	from := p.Locations[p.SourceIndex]
	to := p.Locations[p.DestinationIndex]
	p.policy = entity.NewBucketReplicationPolicy(p.User, from.Storage, from.Bucket, to.Storage, to.Bucket)
	if err := p.policy.Validate(); err != nil {
		return diffFixCopy{}, err
	}
	return p, nil
}

func (p diffFixCopy) versionID() entity.DiffFixVersionID {
	id := entity.UniversalFromBucketReplication(p.policy)
	object := entity.NewVersionedObjectID(id, p.policy.FromBucket, p.Object)
	return entity.NewDiffFixVersionID(p.DiffID, object)
}

func (r *DiffCtrl) HandleDiffFixS3Copy(ctx context.Context, t *asynq.Task) error {
	return copyDiffObject(ctx, t, r.copyS3)
}

func (r *DiffCtrl) HandleDiffFixSwiftCopy(ctx context.Context, t *asynq.Task) error {
	return copyDiffObject(ctx, t, r.copySwift)
}

func copyDiffObject(ctx context.Context, t *asynq.Task, copyObject ObjectCopyFunc) error {
	p, err := decodeDiffFixCopy(t.Payload())
	if err != nil {
		return fmt.Errorf("unable to decode diff object copy: %w: %w", err, asynq.SkipRetry)
	}

	obj := dom.Object{
		Bucket: p.policy.FromBucket,
		Name:   p.Object,
	}
	return copyObject(ctx, entity.UniversalFromBucketReplication(p.policy), obj)
}

func (r *DiffCtrl) HandleDiffFixS3ListVersions(ctx context.Context, t *asynq.Task) error {
	p, err := decodeDiffFixCopy(t.Payload())
	if err != nil {
		return fmt.Errorf("unable to decode diff version listing: %w: %w", err, asynq.SkipRetry)
	}

	if err := r.diffSvc.listFixVersions(ctx, p.versionID(), p.policy); err != nil {
		return fmt.Errorf("unable to list diff object versions: %w", err)
	}

	task := tasks.DiffFixS3CopyVersionsPayload(p.DiffFixCopyPayload)
	if err := r.queueSvc.EnqueueTask(ctx, task); err != nil {
		return fmt.Errorf("unable to enqueue diff version copy: %w", err)
	}
	return nil
}

func (r *DiffCtrl) HandleDiffFixS3CopyVersions(ctx context.Context, t *asynq.Task) error {
	p, err := decodeDiffFixCopy(t.Payload())
	if err != nil {
		return fmt.Errorf("unable to decode diff version copy: %w: %w", err, asynq.SkipRetry)
	}

	ctx = log.WithBucket(ctx, p.policy.FromBucket)
	ctx = log.WithUser(ctx, p.User)
	if err := r.diffSvc.copyFixVersions(ctx, p.versionID(), p.policy); err != nil {
		if copy.IsNonRetryableErr(err) {
			return fmt.Errorf("unable to copy diff object versions: %w: %w", err, asynq.SkipRetry)
		}
		return fmt.Errorf("unable to copy diff object versions: %w", err)
	}
	return nil
}

type DiffSvc struct {
	copySvc           copy.CopySvc
	limit             ratelimit.RPM
	objectLocker      *store.ObjectLocker
	diffLocker        *store.DiffLocker
	idStore           *store.DiffIDStore
	settingsStore     *store.DiffSettingsStore
	listStateStore    *store.DiffListStateStore
	setStore          *store.DiffSetStore
	matchSetStore     *store.DiffMatchSetStore
	fixCopySetStore   *store.DiffFixCopySetStore
	fixRemoveSetStore *store.DiffFixRemoveSetStore
	fixVersionsStore  *store.DiffFixVersionInfoStore
	clients           objstore.Clients
	queueSvc          tasks.QueueService
}

func NewDiffSvc(redisClient redis.Cmdable, clients objstore.Clients, queueSvc tasks.QueueService,
	copySvc copy.CopySvc, objectLocker *store.ObjectLocker, diffLocker *store.DiffLocker, limit ratelimit.RPM) *DiffSvc {
	return &DiffSvc{
		copySvc:           copySvc,
		objectLocker:      objectLocker,
		diffLocker:        diffLocker,
		limit:             limit,
		idStore:           store.NewDiffIDStore(redisClient),
		settingsStore:     store.NewDiffSettingsStore(redisClient),
		listStateStore:    store.NewDiffListStateStore(redisClient),
		setStore:          store.NewDiffSetStore(redisClient),
		matchSetStore:     store.NewDiffMatchSetStore(redisClient),
		fixCopySetStore:   store.NewDiffFixCopySetStore(redisClient),
		fixRemoveSetStore: store.NewDiffFixRemoveSetStore(redisClient),
		fixVersionsStore:  store.NewDiffFixVersionInfoStore(redisClient),
		clients:           clients,
		queueSvc:          queueSvc,
	}
}

func (r *DiffSvc) listFixVersions(ctx context.Context, id entity.DiffFixVersionID, policy entity.BucketReplicationPolicy) error {
	tx := r.fixVersionsStore.TxExecutor()
	inTx := r.fixVersionsStore.WithExecutor(tx)
	return listVersions(ctx, r.copySvc, policy, id.ObjectID, tx, &inTx.RedisIDKeyList, id)
}

func (r *DiffSvc) copyFixVersions(ctx context.Context, id entity.DiffFixVersionID, policy entity.BucketReplicationPolicy) error {
	// A completed copy may be redelivered after its list has been removed.
	_, err := r.fixVersionsStore.GetLeft(ctx, id)
	if errors.Is(err, dom.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("unable to check pending diff versions: %w", err)
	}

	if err := checkVersionCopyLimits(ctx, r.limit, policy); err != nil {
		return err
	}
	return copyVersions(ctx, r.copySvc, r.objectLocker, policy, id.ObjectID, &r.fixVersionsStore.RedisIDKeyList, id)
}

func (r *DiffSvc) ShouldCheckVersions(ctx context.Context, user string, locations []entity.DiffLocation) (bool, error) {
	versionedLocations := 0

	for _, location := range locations {
		client, err := r.clients.AsCommon(ctx, location.Storage, user)
		if err != nil {
			return false, fmt.Errorf("unable to obtain client: %w", err)
		}
		versioned, err := client.IsBucketVersioned(ctx, location.Bucket)
		if err != nil {
			return false, fmt.Errorf("unable to check if bucket is versioned: %w", err)
		}
		if versioned {
			versionedLocations++
		}
	}

	return versionedLocations == len(locations), nil
}

func (r *DiffSvc) ProduceObjectTasks(ctx context.Context, diffID entity.DiffID, settings entity.DiffSettings, location entity.DiffLocation, prefix string, makePayload func(prefix string) tasks.DiffListVersionsPayload) error {
	locationCount := len(diffID.Locations)
	objectID := entity.NewDiffObjectID(diffID, location.Storage, location.Bucket, prefix)

	lastObject, err := r.listStateStore.Get(ctx, objectID)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to get last listed object: %w", err)
	}

	client, err := r.clients.AsCommon(ctx, location.Storage, settings.User)
	if err != nil {
		return fmt.Errorf("unable to obtain client: %w", err)
	}

	withPrefix := objstore.WithPrefix(prefix)
	after := objstore.WithAfter(lastObject)
	var objects iter.Seq2[objstore.CommonObjectInfo, error]
	if settings.Versioned {
		objects = client.ListObjects(ctx, location.Bucket, withPrefix, after, objstore.WithVersions())
	} else {
		objects = client.ListObjects(ctx, location.Bucket, withPrefix, after)
	}

	for object, err := range objects {
		if err != nil {
			if errors.Is(err, objstore.ErrBucketDoesntExist) {
				return nil
			}

			return fmt.Errorf("unable to list objects: %w", err)
		}

		isDir := object.Size == 0 && object.VersionID == "" && strings.HasSuffix(object.Key, "/")

		if settings.Versioned && !isDir {
			// Version listings group rows by key, including keys without a current version.
			if object.Key == lastObject {
				continue
			}
			listVersionsTask := makePayload(object.Key)
			if err := r.queueSvc.EnqueueTask(ctx, listVersionsTask); err != nil {
				return fmt.Errorf("unable to enqueue diff list task: %w", err)
			}
			lastObject = object.Key
			continue
		}

		var id entity.DiffSetID
		switch {
		case settings.IgnoreSizes:
			id = entity.NewNameDiffSetID(diffID, object.Key)
		case settings.IgnoreEtags:
			id = entity.NewSizeDiffSetID(diffID, object.Key, object.Size)
		default:
			id = entity.NewEtagDiffSetID(diffID, object.Key, object.Size, object.Etag)
		}

		entry := entity.NewDiffSetEntry(location, isDir)
		if err := r.setStore.Add(ctx, id, entry, uint8(locationCount)); err != nil {
			return fmt.Errorf("unable to add storage to diff set: %w", err)
		}

		if err := r.listStateStore.Set(ctx, objectID, object.Key); err != nil {
			return fmt.Errorf("unable to set last listed object: %w", err)
		}
	}

	if _, err := r.listStateStore.Drop(ctx, objectID); err != nil {
		return fmt.Errorf("unable to delete last listed object: %w", err)
	}

	return nil
}

func (r *DiffSvc) AccountObjectVersions(ctx context.Context, diffID entity.DiffID,
	user string, location entity.DiffLocation, object string, ignoreEtags bool, ignoreSizes bool) error {
	locationCount := len(diffID.Locations)

	client, err := r.clients.AsCommon(ctx, location.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to obtain client: %w", err)
	}

	var olderVersions uint64
	objects := client.ObjectVersions(ctx, location.Bucket, object)
	for object, err := range objects {
		if err != nil {
			return fmt.Errorf("unable to list object versions: %w", err)
		}

		// Reserve index zero for the current version. Swift can retain history without one.
		var versionIdx uint64
		if !object.IsLatest {
			olderVersions++
			versionIdx = olderVersions
		}

		var id entity.DiffSetID
		switch {
		case ignoreSizes:
			id = entity.NewVersionedNameDiffSetID(diffID, object.Key, versionIdx)
		case ignoreEtags || object.IsDeleteMarker:
			// Swift gives delete markers the same ETag as empty objects.
			id = entity.NewVersionedSizeDiffSetID(diffID, object.Key, versionIdx, object.Size)
		default:
			id = entity.NewVersionedEtagDiffSetID(diffID, object.Key, versionIdx, object.Size, object.Etag)
		}

		entry := entity.NewVersionedDiffSetEntry(location, object.VersionID)
		if err := r.setStore.Add(ctx, id, entry, uint8(locationCount)); err != nil {
			return fmt.Errorf("unable to add to check set: %w", err)
		}
	}

	return nil
}

func (r *DiffSvc) withDiffLock(ctx context.Context, id entity.DiffID, work func() error) error {
	lock, err := r.diffLocker.Lock(ctx, id)
	if err != nil {
		return fmt.Errorf("unable to acquire diff lock: %w", err)
	}
	defer lock.Release(ctx)

	return lock.Do(ctx, time.Second, func() (err error) {
		// Lock.Do runs the callback in a separate goroutine, outside gRPC's panic recovery.
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("%w: panic: %v\n%s", dom.ErrInternal, p, debug.Stack())
			}
		}()
		return work()
	})
}

func (r *DiffSvc) DeleteDiff(ctx context.Context, id entity.DiffID) error {
	return r.withDiffLock(ctx, id, func() error {
		return r.deleteDiff(ctx, id)
	})
}

func (r *DiffSvc) deleteDiff(ctx context.Context, id entity.DiffID) error {
	tokens, err := store.DiffIDToTokensConverter(id)
	if err != nil {
		return fmt.Errorf("unable to make tokens out of diff id: %w", err)
	}

	queues := []string{tasks.DiffQueue(id), tasks.DiffFixQueue(id)}
	if err := r.queueSvc.Stop(ctx, queues...); err != nil {
		return fmt.Errorf("unable to stop diff queues: %w", err)
	}
	if err := r.queueSvc.Purge(ctx, queues...); err != nil {
		return fmt.Errorf("unable to purge diff queues: %w", err)
	}

	exec := r.idStore.GroupExecutor()
	_ = r.matchSetStore.WithExecutor(exec).DropOp(ctx, id)
	_ = r.idStore.WithExecutor(exec).RemoveOp(ctx, struct{}{}, id)
	_ = r.settingsStore.WithExecutor(exec).DropOp(ctx, id)
	_ = r.setStore.WithExecutor(exec).DropIDsOp(ctx, tokens...)
	_ = r.listStateStore.WithExecutor(exec).DropIDsOp(ctx, tokens...)
	_ = r.fixCopySetStore.WithExecutor(exec).DropIDsOp(ctx, tokens...)
	_ = r.fixRemoveSetStore.WithExecutor(exec).DropIDsOp(ctx, tokens...)
	_ = r.fixVersionsStore.WithExecutor(exec).DropIDsOp(ctx, tokens...)

	if err := exec.Exec(ctx); err != nil {
		return fmt.Errorf("unable to clean up diff data: %w", err)
	}

	return nil
}

func (r *DiffSvc) registerDiff(ctx context.Context, id entity.DiffID, settings entity.DiffSettings) error {
	_, settingsErr := r.settingsStore.Get(ctx, id)
	if settingsErr != nil && !errors.Is(settingsErr, dom.ErrNotFound) {
		return fmt.Errorf("unable to get diff settings: %w", settingsErr)
	}
	registered, err := r.idStore.IsMember(ctx, struct{}{}, id)
	if err != nil {
		return fmt.Errorf("unable to check diff registration: %w", err)
	}
	if registered {
		return fmt.Errorf(diffAlreadyExistsFormat, dom.ErrAlreadyExists)
	}
	if settingsErr == nil {
		return fmt.Errorf("%w: diff settings exist without a registered id", dom.ErrInternal)
	}

	// A queue can outlive its registration and the root task.
	_, err = r.queueSvc.Stats(ctx, tasks.DiffQueue(id))
	if err == nil {
		// Another Start may have registered and enqueued after the first read.
		registered, err := r.idStore.IsMember(ctx, struct{}{}, id)
		if err != nil {
			return fmt.Errorf("unable to check diff registration: %w", err)
		}
		if registered {
			return fmt.Errorf(diffAlreadyExistsFormat, dom.ErrAlreadyExists)
		}
		return fmt.Errorf("%w: a diff queue already exists for these buckets", dom.ErrInternal)
	}
	if !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to get diff queue stats: %w", err)
	}

	exec := r.idStore.TxExecutor()
	add := r.idStore.WithExecutor(exec).AddOp(ctx, struct{}{}, id)
	save := r.settingsStore.WithExecutor(exec).SetIfNotExistsOp(ctx, id, settings)
	if err := exec.Exec(ctx); err != nil {
		return fmt.Errorf("unable to save diff registration: %w", err)
	}
	affected, err := add.Get()
	if err != nil {
		return fmt.Errorf("unable to add diff id: %w", err)
	}
	if affected != 1 {
		return fmt.Errorf(diffAlreadyExistsFormat, dom.ErrAlreadyExists)
	}
	return save.Get()
}

func (r *DiffSvc) GetDiffList(ctx context.Context) ([]entity.DiffStatus, error) {
	ids, err := r.idStore.Get(ctx, struct{}{})
	if errors.Is(err, dom.ErrNotFound) {
		return []entity.DiffStatus{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("unable to get diff ids: %w", err)
	}

	statuses := make([]entity.DiffStatus, 0, len(ids))
	for _, id := range ids {
		status, err := r.GetDiffStatus(ctx, id)
		if errors.Is(err, dom.ErrNotFound) {
			// A purge may have removed the registration since the ID was listed.
			registered, err := r.idStore.IsMember(ctx, struct{}{}, id)
			if err != nil {
				return nil, fmt.Errorf("unable to check diff registration: %w", err)
			}
			if registered {
				statuses = append(statuses, entity.DiffStatus{Locations: id.Locations})
			}
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("unable to get diff status: %w", err)
		}
		statuses = append(statuses, status)
	}

	return statuses, nil
}

func diffQueueStatus(stats *tasks.QueueStats) entity.DiffQueueStatus {
	completed := stats.ProcessedTotal - stats.FailedTotal
	return entity.DiffQueueStatus{
		Queued:    uint64(completed + stats.Unprocessed),
		Completed: uint64(completed),
		Failed:    uint64(stats.Archived),
		Attempted: uint64(stats.FailedTotal),
		Ready:     stats.Unprocessed == 0,
	}
}

func (r *DiffSvc) GetDiffStatus(ctx context.Context, id entity.DiffID) (entity.DiffStatus, error) {
	diffQueue := tasks.DiffQueue(id)

	settings, err := r.settingsStore.Get(ctx, id)
	if errors.Is(err, dom.ErrNotFound) {
		return entity.DiffStatus{}, fmt.Errorf("no saved diff report: diff settings are missing: %w", dom.ErrNotFound)
	}
	if err != nil {
		return entity.DiffStatus{}, fmt.Errorf("unable to get diff settings: %w", err)
	}

	diffQueueStats, err := r.queueSvc.Stats(ctx, diffQueue)
	if errors.Is(err, dom.ErrNotFound) {
		return entity.DiffStatus{}, fmt.Errorf("no saved diff report: diff check queue is missing: %w", dom.ErrNotFound)
	}
	if err != nil {
		return entity.DiffStatus{}, fmt.Errorf("unable to get diff queue stats: %w", err)
	}

	status := entity.DiffStatus{
		Locations: id.Locations,
		Check: entity.DiffCheckStatus{
			Queue:    diffQueueStatus(diffQueueStats),
			Settings: settings,
		},
	}

	if !status.Check.Queue.Ready {
		return status, nil
	}

	tokens, err := store.DiffIDToTokensConverter(id)
	if err != nil {
		return entity.DiffStatus{}, fmt.Errorf("unable to make tokens out of diff id: %w", err)
	}

	notConsistent, err := r.setStore.HasIDs(ctx, tokens...)
	if err != nil {
		return entity.DiffStatus{}, fmt.Errorf("unable to check if there are inconsistencies: %w", err)
	}

	status.Check.Consistent = !notConsistent

	fixQueue := tasks.DiffFixQueue(id)
	fixQueueStats, err := r.queueSvc.Stats(ctx, fixQueue)
	if errors.Is(err, dom.ErrNotFound) {
		// if fix queue is not found, then returning collected diff stats
		return status, nil
	}
	if err != nil {
		return entity.DiffStatus{}, fmt.Errorf("unable to get diff fix queue stats: %w", err)
	}

	status.FixQueue = new(diffQueueStatus(fixQueueStats))

	return status, nil
}

func (r *DiffSvc) GetDiffReportEntries(ctx context.Context, id entity.DiffID, cursor uint64, pageSize uint64) (entity.DiffReportEntryPage, error) {
	tokens, err := store.DiffIDToTokensConverter(id)
	if err != nil {
		return entity.DiffReportEntryPage{}, fmt.Errorf("unable to make tokens out of diff id: %w", err)
	}

	pager := store.NewPager(cursor, pageSize)
	idPage, err := r.setStore.GetIDs(ctx, pager, tokens...)
	if err != nil {
		return entity.DiffReportEntryPage{}, fmt.Errorf("unable to get id page: %w", err)
	}

	exec := r.setStore.GroupExecutor()
	execSetStore := r.setStore.WithExecutor(exec)

	ops := make([]store.OperationResult[[]entity.DiffSetEntry], 0, len(idPage.Entries))
	for _, id := range idPage.Entries {
		op := execSetStore.GetOp(ctx, id)
		ops = append(ops, op)
	}

	if err := exec.Exec(ctx); err != nil {
		return entity.DiffReportEntryPage{}, fmt.Errorf("unable to get diff sets: %w", err)
	}

	entries := make([]entity.DiffReportEntry, 0, len(idPage.Entries))
	for idx, op := range ops {
		storageEntries, err := op.Get()
		if err != nil {
			return entity.DiffReportEntryPage{}, fmt.Errorf("unable to get diff set: %w", err)
		}

		id := idPage.Entries[idx]
		entry := entity.NewDiffReportEntry(id.Object, id.VersionIndex, id.Size, id.Etag, storageEntries)
		entries = append(entries, entry)
	}

	return entity.NewDiffReportEntryPage(entries, idPage.Next), nil
}

func (r *DiffSvc) StartDiff(ctx context.Context, id entity.DiffID, settings entity.DiffSettings) error {
	// Purge must not remove the registration while the first task is being submitted.
	return r.withDiffLock(ctx, id, func() error {
		return r.startDiff(ctx, id, settings)
	})
}

func (r *DiffSvc) startDiff(ctx context.Context, id entity.DiffID, settings entity.DiffSettings) error {
	if err := r.registerDiff(ctx, id, settings); err != nil {
		return fmt.Errorf("unable to register diff: %w", err)
	}

	diffTask := tasks.DiffPayload{
		DiffID:      id,
		User:        settings.User,
		Versioned:   settings.Versioned,
		IgnoreEtags: settings.IgnoreEtags,
		IgnoreSizes: settings.IgnoreSizes,
	}
	if err := r.queueSvc.EnqueueTask(ctx, diffTask); err != nil {
		return fmt.Errorf("unable to enqueue diff check task: %w", err)
	}

	return nil
}

func (r *DiffSvc) RestartDiff(ctx context.Context, id entity.DiffID) error {
	return r.withDiffLock(ctx, id, func() error {
		status, err := r.GetDiffStatus(ctx, id)
		if err != nil {
			return fmt.Errorf("unable to get diff status: %w", err)
		}

		if err := r.deleteDiff(ctx, id); err != nil {
			return fmt.Errorf("unable to delete diff: %w", err)
		}

		if err := r.startDiff(ctx, id, status.Check.Settings); err != nil {
			return fmt.Errorf("unable to start diff: %w", err)
		}

		return nil
	})
}

func (r *DiffSvc) FixDiff(ctx context.Context, id entity.DiffID, source entity.DiffLocation, storageType dom.StorageType) error {
	status, err := r.GetDiffStatus(ctx, id)
	if err != nil {
		return fmt.Errorf("unable to get diff status: %w", err)
	}
	if !status.Check.Queue.Ready {
		return fmt.Errorf("%w: diff is not ready", dom.ErrInvalidArg)
	}
	if status.Check.Consistent {
		return fmt.Errorf("%w: storages are consistent, nothing to do", dom.ErrInvalidArg)
	}
	if status.FixQueue != nil {
		return fmt.Errorf("%w: diff fix already running", dom.ErrAlreadyExists)
	}

	if storageType == dom.Swift && status.Check.Settings.Versioned {
		return fmt.Errorf("%w: versioned Swift diff repair", dom.ErrNotImplemented)
	}

	sourceIdx := slices.Index(id.Locations, source)
	if sourceIdx < 0 {
		return errors.New("unable to determine source index")
	}

	task := tasks.DiffFixCollectObjectsPayload{
		DiffID:      id,
		SourceIndex: sourceIdx,
		StorageType: storageType,
		Versioned:   status.Check.Settings.Versioned,
		User:        status.Check.Settings.User,
	}

	if err := r.queueSvc.EnqueueTask(ctx, task); err != nil {
		return fmt.Errorf("unable to enqueue diff fix purge task: %w", err)
	}

	return nil
}

type diffObjectPresence struct {
	inSource        bool
	inDest          bool
	isDir           bool
	currentReported bool
	differs         bool
}

func (r *DiffSvc) CollectObjectsToFix(ctx context.Context, diffFixID entity.DiffFixID, source entity.DiffLocation, versioned bool) error {
	tokens, err := store.DiffIDToTokensConverter(diffFixID.DiffID)
	if err != nil {
		return fmt.Errorf("unable to make tokens out of diff id: %w", err)
	}

	destination := diffFixID.Destination
	// TODO use redis map to persist presence?
	objectPresence := map[string]diffObjectPresence{}
	pager := store.NewPager(0, 1000)
	for {
		idPage, err := r.setStore.GetIDs(ctx, pager, tokens...)
		if err != nil {
			return fmt.Errorf("unable to get id page: %w", err)
		}

		exec := r.setStore.GroupExecutor()
		execSetStore := r.setStore.WithExecutor(exec)

		opResults := make([]store.OperationResult[[]entity.DiffSetEntry], 0, len(idPage.Entries))
		for _, id := range idPage.Entries {
			opResults = append(opResults, execSetStore.GetOp(ctx, id))
		}

		if err := exec.Exec(ctx); err != nil {
			return fmt.Errorf("unable to get diff sets: %w", err)
		}

		for idx, id := range idPage.Entries {
			entrySet, err := opResults[idx].Get()
			if err != nil {
				return fmt.Errorf("unable to get diff set: %w", err)
			}

			present := objectPresence[id.Object]
			sourceInRow := false
			destInRow := false
			for _, entry := range entrySet {
				switch entry.Location {
				case source:
					sourceInRow = true
					present.inSource = true
					present.isDir = entry.IsDir
				case destination:
					destInRow = true
					present.inDest = true
				}
			}

			if !sourceInRow && !destInRow {
				continue
			}

			// A row shared by this pair stays in the report when another location differs.
			if sourceInRow != destInRow {
				present.differs = true
			}
			if id.VersionIndex == 0 {
				present.currentReported = true
			}
			objectPresence[id.Object] = present
		}

		if idPage.Next == 0 {
			break
		}

		pager.From = idPage.Next
	}

	if len(objectPresence) == 0 {
		return nil
	}

	copyObjectSet := []entity.DiffFixCopyObject{}
	removeObjectSet := []string{}
	for object, present := range objectPresence {
		if !present.differs {
			continue
		}

		// Matching versions are omitted from the report. If only older versions
		// differ, the current version must be copied back after removal.
		if versioned && present.inDest && !present.currentReported {
			present.inSource = true
		}

		switch {
		case present.inSource && !present.inDest:
			// Only in source - copy
			copyObjectSet = append(copyObjectSet, entity.NewDiffFixCopyObject(object, present.isDir))
		case !present.inSource && present.inDest:
			// Only in destination - remove
			removeObjectSet = append(removeObjectSet, object)
		case present.inSource && present.inDest:
			if !versioned {
				// In both, not versioned - copy
				copyObjectSet = append(copyObjectSet, entity.NewDiffFixCopyObject(object, present.isDir))
			} else {
				// In both, versioned - delete and copy
				copyObjectSet = append(copyObjectSet, entity.NewDiffFixCopyObject(object, present.isDir))
				removeObjectSet = append(removeObjectSet, object)
			}
		}
	}

	exec := r.fixCopySetStore.GroupExecutor()
	if len(copyObjectSet) > 0 {
		r.fixCopySetStore.WithExecutor(exec).AddOp(ctx, diffFixID, copyObjectSet...)
	}
	if len(removeObjectSet) > 0 {
		r.fixRemoveSetStore.WithExecutor(exec).AddOp(ctx, diffFixID, removeObjectSet...)
	}

	if err := exec.Exec(ctx); err != nil {
		return fmt.Errorf("unable to add objects to fix sets: %w", err)
	}

	return nil
}

// TODO add option to move conflicting objects rather than removing them?
func (r *DiffSvc) RemoveDiffObjects(ctx context.Context, id entity.DiffFixID, user string, versioned bool) error {
	objectNames, err := r.fixRemoveSetStore.Get(ctx, id)
	if err != nil {
		return fmt.Errorf("unable to get objects to remove: %w", err)
	}

	if len(objectNames) == 0 {
		return nil
	}

	location := id.Destination
	client, err := r.clients.AsCommon(ctx, location.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to obtain client: %w", err)
	}

	if !versioned {
		removeErrs := client.RemoveObjects(ctx, location.Bucket, objectNames)
		for _, err := range removeErrs {
			if !errors.Is(err, dom.ErrNotFound) {
				return fmt.Errorf("unable to remove diff objects: %w", err)
			}
		}
		return nil
	}

	listErrs := []error{}
	namesAndVersions := []objstore.NameAndVersion{}
	for _, objectName := range objectNames {
		versionIter := client.ObjectVersions(ctx, location.Bucket, objectName)

		for versionInfo, err := range versionIter {
			if err != nil {
				listErrs = append(listErrs, fmt.Errorf("unable to list version: %w", err))
				continue
			}
			namesAndVersions = append(namesAndVersions, objstore.NameAndVersion{
				Name:    objectName,
				Version: versionInfo.VersionID,
			})
		}
	}

	removeErrs := client.RemoveVersionedObjects(ctx, location.Bucket, namesAndVersions)

	if len(listErrs) > 0 || len(removeErrs) > 0 {
		joinErr := errors.Join(errors.Join(listErrs...), errors.Join(removeErrs...))
		return fmt.Errorf("unable to delete object versions: %w", joinErr)
	}

	return nil
}

func (r *DiffSvc) EnsureObjectsDeleted(ctx context.Context, id entity.DiffFixID, user string, versioned bool, makePayload func(object string, isDir bool) (any, error)) error {
	objectsToRemove, err := r.fixRemoveSetStore.Get(ctx, id)
	if err != nil {
		return fmt.Errorf("unable to get objects to remove: %w", err)
	}

	zerolog.Ctx(ctx).Info().Int("count", len(objectsToRemove)).Msg("EnsureObjectsDeleted: checking objects to remove")

	location := id.Destination
	client, err := r.clients.AsCommon(ctx, location.Storage, user)
	if err != nil {
		return fmt.Errorf("unable to obtain client: %w", err)
	}

	for _, object := range objectsToRemove {
		exists, err := client.ObjectExists(ctx, location.Bucket, object)
		if err != nil {
			return fmt.Errorf("unable to check if object exists: %w", err)
		}
		if exists {
			return fmt.Errorf("object %s is still present", object)
		}

		// TODO 1. add info about delete marker to stat
		// 2. use stat instead of exist check
		// No point to check here until fix is applied to Ceph
		// if !exists && versioned {
		// }

		if _, err := r.fixRemoveSetStore.Remove(ctx, id, object); err != nil {
			return fmt.Errorf("unable to remove object from fix set: %w", err)
		}
	}

	objectsToCopy, err := r.fixCopySetStore.Get(ctx, id)
	if err != nil {
		return fmt.Errorf("unable to get objects to copy: %w", err)
	}

	for _, object := range objectsToCopy {
		payload, err := makePayload(object.Name, object.IsDir)
		if err != nil {
			return fmt.Errorf("unable to make payload: %w", err)
		}
		if err := r.queueSvc.EnqueueTask(ctx, payload); err != nil {
			return fmt.Errorf("unable to enqueue diff copy task: %w", err)
		}
	}

	if _, err := r.fixRemoveSetStore.Drop(ctx, id); err != nil {
		return fmt.Errorf("unable to clean fix set store: %w", err)
	}

	return nil
}
