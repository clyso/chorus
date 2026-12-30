/*
 * Copyright © 2024 Clyso GmbH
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

package api

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/aws/smithy-go"
	"github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/notifications"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/replication"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	// TODO: move to config
	defaultZeroDowntimeMultipartTTL = time.Hour
)

type prepareEncryptionFunc func(ctx context.Context, id entity.UniversalReplicationID,
	mode entity.ReplicationMode, settings *entity.ReplicationEncryption, key string) error

func PolicyHandlers(
	credsSvc objstore.CredsService,
	clients objstore.Clients,
	queueSvc tasks.QueueService,
	policySvc policy.Service,
	versionSvc meta.VersionService,
	objectListStateStore *store.MigrationObjectListStateStore,
	bucketListStateStore *store.MigrationBucketListStateStore,
	notificationSvc *notifications.Service,
	replicationStatusLocker *store.ReplicationStatusLocker,
	userLocker *store.UserLocker,
	replicationManager *replication.Manager,
	webhookConf *WebhookConfig,
	prepareEncryption prepareEncryptionFunc,
) pb.PolicyServer {
	return &policyHandlers{
		credsSvc:                credsSvc,
		clients:                 clients,
		queueSvc:                queueSvc,
		policySvc:               policySvc,
		versionSvc:              versionSvc,
		objectListStateStore:    objectListStateStore,
		bucketListStateStore:    bucketListStateStore,
		notificationSvc:         notificationSvc,
		replicationStatusLocker: replicationStatusLocker,
		userLocker:              userLocker,
		replicationManager:      replicationManager,
		webhookConf:             webhookConf,
		prepareEncryption:       prepareEncryption,
	}
}

var _ pb.PolicyServer = &policyHandlers{}

type policyHandlers struct {
	credsSvc                objstore.CredsService
	clients                 objstore.Clients
	queueSvc                tasks.QueueService
	policySvc               policy.Service
	versionSvc              meta.VersionService
	objectListStateStore    *store.MigrationObjectListStateStore
	bucketListStateStore    *store.MigrationBucketListStateStore
	notificationSvc         *notifications.Service
	replicationStatusLocker *store.ReplicationStatusLocker
	userLocker              *store.UserLocker
	replicationManager      *replication.Manager
	webhookConf             *WebhookConfig
	prepareEncryption       prepareEncryptionFunc
}

func (h *policyHandlers) AddReplication(ctx context.Context, req *pb.AddReplicationRequest) (*emptypb.Empty, error) {
	// validate request:
	uid, err := pbToReplicationID(req.Id)
	if err != nil {
		return nil, err
	}
	if err := h.credsSvc.ValidateReplicationID(uid); err != nil {
		return nil, err
	}
	mode, err := pbToCreateMode(req.Mode)
	if err != nil {
		return nil, err
	}
	// a replication from S3 to Swift is already refused, this refuses Swift to Swift
	if mode == entity.ModeBackup && h.credsSvc.Storages()[uid.FromStorage()] != dom.S3 {
		return nil, fmt.Errorf("%w: backup is only supported for S3 storages", dom.ErrInvalidArg)
	}

	opts, err := h.prepareReplicationOptions(ctx, uid, mode, req.Opts)
	if err != nil {
		return nil, err
	}
	if opts.Mode == entity.ModeBackup && opts.Encryption == nil {
		if err := h.replicationManager.CheckPlainBackup(ctx, uid, opts.Mode); err != nil {
			return nil, err
		}
	}

	// lock order: user, then replication
	err = h.inUserLock(ctx, req.Id.User, func() error {
		// until the first task is enqueued, the initial replication looks done
		return h.inReplicationLock(ctx, uid, func() error {
			if userRepl, ok := uid.AsUserID(); ok {
				// create user replication
				return h.addUserReplication(ctx, userRepl, req.EventSource, opts)
			} else if bucketRepl, ok := uid.AsBucketID(); ok {
				// create bucket replication
				return h.addBucketReplication(ctx, bucketRepl, req.EventSource, opts)
			} else {
				return fmt.Errorf("%w: invalid replication ID", dom.ErrInvalidArg)
			}
		})
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) prepareReplicationOptions(ctx context.Context, id entity.UniversalReplicationID,
	mode entity.ReplicationMode, req *pb.ReplicationOpts) (entity.ReplicationOptions, error) {
	if err := validateReplicationOpts(req); err != nil {
		return entity.ReplicationOptions{}, err
	}

	opts := pbToReplicationOpts(req)
	opts.Mode = mode

	settings, err := pbToReplicationEncryption(req)
	if err != nil || settings == nil {
		return opts, err
	}

	if err := policy.ValidateReplicationEncryption(ctx, settings, opts); err != nil {
		return opts, err
	}
	if h.prepareEncryption == nil {
		return opts, fmt.Errorf("%w: replication key preparation unavailable", dom.ErrInternal)
	}
	if err := h.prepareEncryption(ctx, id, mode, settings, req.GetKeyMaterial()); err != nil {
		return opts, err
	}
	opts.Encryption = settings
	return opts, nil
}

func (h *policyHandlers) addUserReplication(ctx context.Context, replicationID entity.UserReplicationPolicy,
	eventSource pb.EventSource, opts entity.ReplicationOptions) (err error) {
	if eventSource == pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION {
		return fmt.Errorf("%w: s3_notification event source is not supported for user-level replication", dom.ErrInvalidArg)
	}
	if err := h.validateWebhookEventSource(eventSource); err != nil {
		return err
	}
	opts.EventSource = pbToEventSource(eventSource)
	if err := h.policySvc.ValidateUserReplicationCreation(ctx, replicationID); err != nil {
		return err
	}
	if err := h.removeLeftoversOfDeletedReplication(ctx, entity.UniversalFromUserReplication(replicationID)); err != nil {
		return err
	}
	generation, err := h.policySvc.AddUserReplicationPolicy(ctx, replicationID, opts)
	if err != nil {
		return err
	}
	defer func() {
		// rollback policy on error
		if err == nil {
			return
		}
		_, cleanupErr := h.deleteReplication(ctx, entity.UniversalFromUserReplication(replicationID))
		if cleanupErr != nil {
			zerolog.Ctx(ctx).Err(cleanupErr).Msgf("unable to cleanup user replication policy for user %s", replicationID.User)
		}
	}()

	uid := entity.UniversalFromUserReplication(replicationID)
	task, err := h.replicationManager.InitTask(uid)
	if err != nil {
		return err
	}
	task.SetReplicationID(uid, generation)
	return h.queueSvc.EnqueueTask(ctx, task)
}

func (h *policyHandlers) addBucketReplication(ctx context.Context, replicationID entity.BucketReplicationPolicy,
	eventSource pb.EventSource, opts entity.ReplicationOptions) error {
	storageType := h.credsSvc.Storages()[replicationID.FromStorage]
	opts.EventSource = pbToEventSource(eventSource)

	switch eventSource {
	case pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION:
		if storageType != dom.S3 {
			return fmt.Errorf("%w: s3_notification event source is only supported for S3 storage", dom.ErrInvalidArg)
		}
		if h.webhookConf == nil {
			return fmt.Errorf("%w: webhook must be enabled for s3_notification event source", dom.ErrInvalidArg)
		}
		agentURL, err := h.webhookConf.S3NotificationURL(replicationID.FromStorage)
		if err != nil {
			return err
		}
		opts.AgentURL = agentURL
	case pb.EventSource_EVENT_SOURCE_WEBHOOK:
		if err := h.validateWebhookEventSource(eventSource); err != nil {
			return err
		}
		webhookURL, err := h.webhookURLForStorage(replicationID.FromStorage, storageType)
		if err != nil {
			return err
		}
		opts.AgentURL = webhookURL
	}

	fromClient, err := h.clients.AsCommon(ctx, replicationID.FromStorage, replicationID.User)
	if err != nil {
		return err
	}
	if storageType == dom.S3 {
		if err := s3.ValidateBucketName(replicationID.FromBucket); err != nil {
			return err
		}
	}
	// check if bucket exists in source
	sourceExists, err := fromClient.BucketExists(ctx, replicationID.FromBucket)
	if err != nil {
		return fmt.Errorf("%w: unable to validate source bucket", err)
	}
	restoreOnly := false
	if !sourceExists && opts.Mode == entity.ModeBackup {
		restoreOnly, err = h.bucketExists(ctx, replicationID.ToStorage, replicationID.User, replicationID.ToBucket)
		if err != nil {
			return fmt.Errorf("%w: unable to validate backup bucket", err)
		}
	}
	if !sourceExists && !restoreOnly {
		return fmt.Errorf("%w: bucket %s not exists in source storage %s", dom.ErrInvalidArg, replicationID.FromBucket, replicationID.FromStorage)
	}

	if err := h.policySvc.ValidateBucketReplicationCreation(ctx, replicationID); err != nil {
		return err
	}
	if err := h.removeLeftoversOfDeletedReplication(ctx, entity.UniversalFromBucketReplication(replicationID)); err != nil {
		return err
	}
	// create policy:
	generation, err := h.policySvc.AddBucketReplicationPolicy(ctx, replicationID, opts)
	if err != nil {
		return fmt.Errorf("%w: unable to add bucket replication policy", err)
	}
	if eventSource == pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION {
		if restoreOnly {
			zerolog.Ctx(ctx).Warn().Msg("bucket notifications are not set up: the source bucket does not exist")
		} else if err := h.createAgentBucketNotification(ctx, replicationID, opts.AgentURL); err != nil {
			return fmt.Errorf("%w: unable to create agent bucket notification", err)
		}
	}
	uid := entity.UniversalFromBucketReplication(replicationID)
	task, err := h.replicationManager.InitTask(uid)
	if err != nil {
		return err
	}
	task.SetReplicationID(uid, generation)
	return h.queueSvc.EnqueueTask(ctx, task)
}

func (h *policyHandlers) bucketExists(ctx context.Context, storage, user, bucket string) (bool, error) {
	client, err := h.clients.AsCommon(ctx, storage, user)
	if err != nil {
		return false, err
	}
	return client.BucketExists(ctx, bucket)
}

func (h *policyHandlers) AvailableBuckets(ctx context.Context, req *pb.AvailableBucketsRequest) (*pb.AvailableBucketsResponse, error) {
	// validate request:
	if err := h.credsSvc.HasUser(req.FromStorage, req.User); err != nil {
		return nil, err
	}
	if err := h.credsSvc.HasUser(req.ToStorage, req.User); err != nil {
		return nil, err
	}

	userReplExists, err := h.policySvc.IsUserReplicationExists(ctx, req.User)
	if err != nil {
		return nil, err
	}
	if userReplExists {
		// user replication exists - no need to create bucket replications
		return &pb.AvailableBucketsResponse{}, nil
	}

	bucketRepl, err := h.policySvc.ListBucketReplicationsInfo(ctx, req.User)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return nil, err
	}

	usedBuckets := make(map[string]struct{})
	for k := range bucketRepl {
		// create set of buckets already used either as source or destination
		if k.FromStorage == req.FromStorage && k.ToStorage == req.ToStorage && k.User == req.User {
			usedBuckets[k.FromBucket] = struct{}{}
			usedBuckets[k.ToBucket] = struct{}{}
		}
	}

	client, err := h.clients.AsCommon(ctx, req.FromStorage, req.User)
	if err != nil {
		return nil, err
	}
	buckets, err := client.ListBuckets(ctx)
	if err != nil {
		return nil, err
	}
	res := &pb.AvailableBucketsResponse{}
	for _, bucket := range buckets {
		_, used := usedBuckets[bucket]
		if !used {
			res.Buckets = append(res.Buckets, bucket)
			continue
		}
		// already used
		if req.ShowReplicated {
			res.ReplicatedBuckets = append(res.ReplicatedBuckets, bucket)
		}
	}
	return res, nil
}

func (h *policyHandlers) DeleteReplication(ctx context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	var cleanup *uploadCleanup
	// lock order: user, then replication
	err = h.inUserLock(ctx, req.User, func() error {
		return h.inReplicationLock(ctx, uid, func() error {
			cleanup, err = h.deleteReplication(ctx, uid)
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	if cleanup != nil {
		h.abortUploads(ctx, cleanup)
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) UpdateReplicationOptions(ctx context.Context, req *pb.UpdateReplicationOptionsRequest) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req.Id)
	if err != nil {
		return nil, err
	}
	if hasEncryptionOptions(req.Opts) {
		return nil, fmt.Errorf("%w: encryption options can only be set when adding a replication", dom.ErrInvalidArg)
	}
	if err := validateReplicationOpts(req.Opts); err != nil {
		return nil, err
	}
	opts := pbToReplicationOpts(req.Opts)
	// lock order: user, then replication
	err = h.inUserLock(ctx, req.Id.User, func() error {
		return h.inReplicationLock(ctx, uid, func() error {
			return h.policySvc.UpdateReplicationOptions(ctx, uid, opts)
		})
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) deleteReplication(ctx context.Context, uid entity.UniversalReplicationID) (*uploadCleanup, error) {
	existing, err := h.policySvc.GetReplicationPolicyInfoExtended(ctx, uid)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return nil, err
	}
	// missing replication may have leftover queues, so policy delete still runs; metadata is kept because user replication cleanup also matches bucket replications
	exists := err == nil
	var cleanup *uploadCleanup
	if exists {
		cleanup = prepareUploadCleanup(uid, existing)
	}
	if userRepl, ok := uid.AsUserID(); ok {
		if err := h.policySvc.DeleteUserReplication(ctx, userRepl); err != nil {
			return nil, err
		}
	} else if bucketRepl, ok := uid.AsBucketID(); ok {
		if err := h.policySvc.DeleteBucketReplication(ctx, bucketRepl); err != nil {
			return nil, err
		}
		if exists && usesBucketNotification(existing.ReplicationStatus) {
			if err := h.deleteUnusedBucketNotification(ctx, bucketRepl); err != nil {
				zerolog.Ctx(ctx).Err(err).Msg("unable to delete agent bucket notification")
			}
		}
	} else {
		return nil, fmt.Errorf("%w: invalid replication ID", dom.ErrInvalidArg)
	}
	if !exists {
		return nil, nil
	}
	// queues are stopped, so canceled tasks cannot write metadata after it is deleted
	if err := h.deleteReplicationMetadata(ctx, uid); err != nil {
		return nil, err
	}
	if err := h.policySvc.DeleteReplicationStatus(ctx, uid); err != nil {
		return nil, err
	}
	return cleanup, nil
}

func usesBucketNotification(status *entity.ReplicationStatus) bool {
	return eventSourceFromStatus(status) == pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION
}

// deleteUnusedBucketNotification must be called after the replication is deleted:
// replications of the same user and source bucket share one notification.
func (h *policyHandlers) deleteUnusedBucketNotification(ctx context.Context, deleted entity.BucketReplicationPolicy) error {
	ids, err := h.policySvc.ListReplicationIDs(ctx, []string{deleted.User})
	if err != nil {
		return err
	}
	for _, id := range ids {
		other, ok := id.AsBucketID()
		if !ok || other == deleted || other.FromStorage != deleted.FromStorage || other.FromBucket != deleted.FromBucket {
			continue
		}
		info, err := h.policySvc.GetReplicationPolicyInfoExtended(ctx, id)
		if errors.Is(err, dom.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if usesBucketNotification(info.ReplicationStatus) {
			return nil
		}
	}
	return h.notificationSvc.DeleteBucketNotification(ctx, deleted.FromStorage, deleted.User, deleted.FromBucket)
}

// removeLeftoversOfDeletedReplication must be called only after creation is validated:
// metadata cleanup of a user replication also matches its bucket replications.
// Queues are stopped first so canceled tasks cannot start new metadata writes (go-redis rejects commands on canceled ctx).
// A write already sent can still land.
func (h *policyHandlers) removeLeftoversOfDeletedReplication(ctx context.Context, uid entity.UniversalReplicationID) error {
	if err := tasks.StopAndPurgeReplicationQueues(ctx, h.queueSvc, uid); err != nil {
		return fmt.Errorf("unable to remove queues of deleted replication: %w", err)
	}
	if err := h.deleteReplicationMetadata(ctx, uid); err != nil {
		return fmt.Errorf("unable to clean up leftovers of deleted replication: %w", err)
	}
	return nil
}

func (h *policyHandlers) deleteReplicationMetadata(ctx context.Context, uid entity.UniversalReplicationID) error {
	if err := h.versionSvc.Cleanup(ctx, uid); err != nil {
		return fmt.Errorf("%w: unable to delete version metadata", err)
	}
	if err := h.objectListStateStore.DeleteForReplication(ctx, uid); err != nil {
		return fmt.Errorf("%w: unable to delete list obj metadata", err)
	}
	if err := h.bucketListStateStore.DeleteForReplication(ctx, uid); err != nil {
		return fmt.Errorf("%w: unable to delete list bucket metadata", err)
	}
	return nil
}

func (h *policyHandlers) DeleteSwitch(ctx context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	err = h.inReplicationLock(ctx, uid, func() error {
		return h.policySvc.DeleteReplicationSwitch(ctx, uid)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) GetReplication(ctx context.Context, req *pb.ReplicationID) (*pb.Replication, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	status, err := h.policySvc.GetReplicationPolicyInfoExtended(ctx, uid)
	if err != nil {
		return nil, err
	}
	res := h.replicationToPb(uid, status)
	if err := h.fillInitHistory(ctx, res); err != nil {
		return nil, err
	}
	return res, nil
}

func (h *policyHandlers) replicationToPb(id entity.UniversalReplicationID, value entity.ReplicationStatusExtended) *pb.Replication {
	res := replicationToPb(id, value)
	if res.WebhookUrl != "" || res.EventSource != pb.EventSource_EVENT_SOURCE_WEBHOOK || h.webhookConf == nil {
		return res
	}
	// user replications do not store the URL
	storage := id.FromStorage()
	if webhookURL, err := h.webhookURLForStorage(storage, h.credsSvc.Storages()[storage]); err == nil {
		res.WebhookUrl = webhookURL
	}
	return res
}

func (h *policyHandlers) fillInitHistory(ctx context.Context, replications ...*pb.Replication) error {
	ids := make([]entity.UniversalReplicationID, len(replications))
	for i, r := range replications {
		var err error
		ids[i], err = pbToReplicationID(r.Id)
		if err != nil {
			return err
		}
	}
	histories, err := h.policySvc.GetInitHistory(ctx, ids...)
	if err != nil {
		return err
	}
	for i, r := range replications {
		r.InitHistory = histories[i]
	}
	return nil
}

func (h *policyHandlers) GetSwitchStatus(ctx context.Context, req *pb.ReplicationID) (*pb.ReplicationSwitch, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	res, err := h.policySvc.GetReplicationSwitchInfo(ctx, uid)
	if err != nil {
		return nil, err
	}
	return toPbSwitchStatus(&res), nil
}

func (h *policyHandlers) ListReplications(ctx context.Context, req *pb.ListReplicationsRequest) (*pb.ListReplicationsResponse, error) {
	var res []*pb.Replication
	if !req.HideBucketReplications {
		bucketRepls, err := h.listBucketReplications(ctx, req.Filter)
		if err != nil {
			return nil, err
		}
		res = bucketRepls
	}
	if !req.HideUserReplications {
		userRepls, err := h.listUserReplications(ctx, req.Filter)
		if err != nil {
			return nil, err
		}
		res = append(res, userRepls...)
	}
	sort.Slice(res, func(i, j int) bool {
		return res[i].CreatedAt.AsTime().After(res[j].CreatedAt.AsTime())
	})
	if req.HideSwitchInfo {
		for _, r := range res {
			r.SwitchInfo = nil
		}
	}
	if !req.HideInitHistory {
		if err := h.fillInitHistory(ctx, res...); err != nil {
			return nil, err
		}
	}
	return &pb.ListReplicationsResponse{Replications: res}, nil
}

func (h *policyHandlers) listBucketReplications(ctx context.Context, filter *pb.ListReplicationsRequest_Filter) ([]*pb.Replication, error) {
	users := h.credsSvc.ListAllUsers()
	if filter != nil && filter.User != nil && *filter.User != "" {
		// filter by user if set
		users = []string{*filter.User}
	}
	usersRes := make([]map[entity.BucketReplicationPolicy]entity.ReplicationStatusExtended, len(users))
	// list bucket replications per user in parallel
	g, gCtx := errgroup.WithContext(ctx)
	for i, user := range users {
		g.Go(func() error {
			replications, err := h.policySvc.ListBucketReplicationsInfo(gCtx, user)
			if err != nil && !errors.Is(err, dom.ErrNotFound) {
				return fmt.Errorf("unable to list replications for user %s: %w", user, err)
			}
			usersRes[i] = replications
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	totalNum := 0
	for _, userReplications := range usersRes {
		for k, v := range userReplications {
			if h.skipBucketReplication(k, v, filter) {
				delete(userReplications, k)
			}
		}
		totalNum += len(userReplications)
	}
	res := make([]*pb.Replication, 0, totalNum)
	for _, replications := range usersRes {
		if replications == nil {
			continue
		}
		for k, v := range replications {
			res = append(res, h.replicationToPb(entity.UniversalFromBucketReplication(k), v))
		}
	}
	return res, nil
}

func (h *policyHandlers) listUserReplications(ctx context.Context, filter *pb.ListReplicationsRequest_Filter) ([]*pb.Replication, error) {
	replications, err := h.policySvc.ListUserReplicationsInfo(ctx)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return nil, err
	}
	for k, v := range replications {
		if h.skipUserReplication(k, v, filter) {
			delete(replications, k)
		}
	}
	res := make([]*pb.Replication, 0, len(replications))
	for k, v := range replications {
		res = append(res, h.replicationToPb(entity.UniversalFromUserReplication(k), v))
	}
	return res, nil
}

func (h *policyHandlers) skipBucketReplication(k entity.BucketReplicationPolicy, v entity.ReplicationStatusExtended, filter *pb.ListReplicationsRequest_Filter) bool {
	if filter == nil {
		return false
	}
	if filter.User != nil && *filter.User != "" && k.User != *filter.User {
		return true
	}
	if filter.FromStorage != nil && *filter.FromStorage != "" && k.FromStorage != *filter.FromStorage {
		return true
	}
	if filter.ToStorage != nil && *filter.ToStorage != "" && k.ToStorage != *filter.ToStorage {
		return true
	}
	if filter.FromBucket != nil && *filter.FromBucket != "" && k.FromBucket != *filter.FromBucket {
		return true
	}
	if filter.ToBucket != nil && *filter.ToBucket != "" && k.ToBucket != *filter.ToBucket {
		return true
	}
	if filter.IsPaused != nil && v.IsPaused != *filter.IsPaused {
		return true
	}
	if filter.EventSource != nil && eventSourceFromStatus(v.ReplicationStatus) != *filter.EventSource {
		return true
	}
	if filter.IsArchived != nil && v.IsArchived != *filter.IsArchived {
		return true
	}
	if filter.HasSwitch != nil && v.Switch != nil != *filter.HasSwitch {
		return true
	}
	return false
}

func (h *policyHandlers) skipUserReplication(k entity.UserReplicationPolicy, v entity.ReplicationStatusExtended, filter *pb.ListReplicationsRequest_Filter) bool {
	if filter == nil {
		return false
	}
	if filter.User != nil && *filter.User != "" && k.User != *filter.User {
		return true
	}
	if filter.FromStorage != nil && *filter.FromStorage != "" && k.FromStorage != *filter.FromStorage {
		return true
	}
	if filter.ToStorage != nil && *filter.ToStorage != "" && k.ToStorage != *filter.ToStorage {
		return true
	}
	if filter.IsPaused != nil && v.IsPaused != *filter.IsPaused {
		return true
	}
	if filter.EventSource != nil && eventSourceFromStatus(v.ReplicationStatus) != *filter.EventSource {
		return true
	}
	if filter.IsArchived != nil && v.IsArchived != *filter.IsArchived {
		return true
	}
	if filter.HasSwitch != nil && v.Switch != nil != *filter.HasSwitch {
		return true
	}
	return false
}

func (h *policyHandlers) PauseReplication(ctx context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	err = h.inUserLock(ctx, req.User, func() error {
		return h.policySvc.PauseReplication(ctx, uid)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) ResumeReplication(ctx context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	err = h.inUserLock(ctx, req.User, func() error {
		return h.policySvc.ResumeReplication(ctx, uid)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) RestoreReplication(ctx context.Context, req *pb.RestoreReplicationRequest) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req.Id)
	if err != nil {
		return nil, err
	}
	if err := h.credsSvc.ValidateReplicationID(uid); err != nil {
		return nil, err
	}
	// lock order: user, then replication
	err = h.inUserLock(ctx, req.Id.User, func() error {
		return h.inReplicationLock(ctx, uid, func() error {
			return h.replicationManager.Restore(ctx, uid, req.Force)
		})
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) EndRestore(ctx context.Context, req *pb.EndRestoreRequest) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req.Id)
	if err != nil {
		return nil, err
	}
	// lock order: user, then replication
	err = h.inUserLock(ctx, req.Id.User, func() error {
		return h.inReplicationLock(ctx, uid, func() error {
			return h.replicationManager.EndRestore(ctx, uid, req.Force)
		})
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) RestartReplication(ctx context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return nil, err
	}
	// lock order: user, then replication
	err = h.inUserLock(ctx, req.User, func() error {
		return h.inReplicationLock(ctx, uid, func() error {
			return h.replicationManager.Restart(ctx, uid)
		})
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) StreamReplication(req *pb.ReplicationID, server grpc.ServerStreamingServer[pb.Replication]) error {
	uid, err := pbToReplicationID(req)
	if err != nil {
		return err
	}
	const pollInterval = time.Millisecond * 500
	timer := time.NewTimer(pollInterval)
	defer timer.Stop()

	ctx := server.Context()
	var prev *pb.Replication
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			res, err := h.policySvc.GetReplicationPolicyInfoExtended(ctx, uid)
			if err != nil {
				return err
			}
			curr := h.replicationToPb(uid, res)
			if err := h.fillInitHistory(ctx, curr); err != nil {
				return err
			}
			if prev == nil || !proto.Equal(prev, curr) {
				prev = curr
				err = server.Send(curr)
				if err != nil {
					return err
				}
			}
			timer.Reset(pollInterval)
		}
	}
}

func (h *policyHandlers) SwitchWithDowntime(ctx context.Context, req *pb.SwitchDowntimeRequest) (*emptypb.Empty, error) {
	if req.DowntimeOpts != nil {
		if err := validateSwitchDonwtimeOpts(req.DowntimeOpts); err != nil {
			return nil, err
		}
	}
	uid, err := pbToReplicationID(req.ReplicationId)
	if err != nil {
		return nil, err
	}
	err = h.inReplicationLock(ctx, uid, func() error {
		// persist switch metadata
		err = h.policySvc.SetDowntimeReplicationSwitch(ctx, uid, pbToDowntimeOpts(req.DowntimeOpts))
		if err != nil {
			return err
		}
		// create switch task
		err = h.queueSvc.EnqueueTask(ctx, tasks.SwitchWithDowntimePayload{
			ID: uid,
		})
		if err != nil {
			return fmt.Errorf("unable to enqueue switch task: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) SwitchWithZeroDowntime(ctx context.Context, req *pb.SwitchZeroDowntimeRequest) (*emptypb.Empty, error) {
	uid, err := pbToReplicationID(req.ReplicationId)
	if err != nil {
		return nil, err
	}
	storageType := h.credsSvc.Storages()[uid.FromStorage()]
	if storageType != dom.S3 {
		return nil, fmt.Errorf("%w: zero-downtime switch is only supported for S3 storage type", dom.ErrInvalidArg)
	}
	err = h.inReplicationLock(ctx, uid, func() error {
		// persist switch metadata
		opts := &entity.ReplicationSwitchZeroDowntimeOpts{
			MultipartTTL: defaultZeroDowntimeMultipartTTL,
		}
		if req.MultipartTtl != nil && req.MultipartTtl.AsDuration() > 0 {
			opts.MultipartTTL = req.MultipartTtl.AsDuration()
		}

		err = h.policySvc.AddZeroDowntimeReplicationSwitch(ctx, uid, opts)
		if err != nil {
			return err
		}
		// create switch task
		err = h.queueSvc.EnqueueTask(ctx, tasks.ZeroDowntimeReplicationSwitchPayload{
			ID: uid,
		})
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func pbToEventSource(es pb.EventSource) dom.EventSource {
	switch es {
	case pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION:
		return dom.EventSourceS3Notification
	case pb.EventSource_EVENT_SOURCE_WEBHOOK:
		return dom.EventSourceWebhook
	default:
		return dom.EventSourceProxy
	}
}

func (h *policyHandlers) webhookURLForStorage(storage string, storageType dom.StorageType) (string, error) {
	switch storageType {
	case dom.S3:
		return h.webhookConf.S3NotificationURL(storage)
	case dom.Swift:
		return h.webhookConf.SwiftWebhookURL(storage)
	default:
		return "", fmt.Errorf("%w: unsupported storage type %s for webhook", dom.ErrInvalidArg, storageType)
	}
}

func (h *policyHandlers) validateWebhookEventSource(eventSource pb.EventSource) error {
	if eventSource == pb.EventSource_EVENT_SOURCE_WEBHOOK && (h.webhookConf == nil || !h.webhookConf.Enabled) {
		return fmt.Errorf("%w: webhook must be enabled for webhook event source", dom.ErrInvalidArg)
	}
	return nil
}

func (h *policyHandlers) createAgentBucketNotification(ctx context.Context, replicationID entity.BucketReplicationPolicy, agentURL string) error {
	err := h.notificationSvc.SubscribeToBucketNotifications(ctx, replicationID.FromStorage, replicationID.User, replicationID.FromBucket, agentURL)
	if err != nil {
		_, cleanupErr := h.deleteReplication(context.Background(), entity.UniversalFromBucketReplication(replicationID))
		if cleanupErr != nil {
			zerolog.Ctx(ctx).Err(cleanupErr).Msgf("unable to cleanup replication policy for bucket %s", replicationID.FromBucket)
		}
		code := storageErrorCode(err)
		if code == "" {
			return err
		}
		zerolog.Ctx(ctx).Err(err).Msg("storage rejected bucket notification setup")
		return fmt.Errorf("%w: unable to set up bucket notifications for bucket %q on storage %q: the storage returned error code %s: check that it supports SNS topics and bucket notifications and that the user may use them",
			dom.ErrInvalidArg, replicationID.FromBucket, replicationID.FromStorage, code)
	}
	return nil
}

// storageErrorCode returns the code of a 4xx storage error response, "" for any other error.
func storageErrorCode(err error) string {
	// aws-sdk-go-v2 wraps *smithyhttp.ResponseError in its own type that also has HTTPStatusCode
	var respErr interface{ HTTPStatusCode() int }
	var apiErr smithy.APIError
	if errors.As(err, &respErr) && errors.As(err, &apiErr) && isClientErrorStatus(respErr.HTTPStatusCode()) {
		return apiErr.ErrorCode()
	}
	var minioErr minio.ErrorResponse
	if errors.As(err, &minioErr) && isClientErrorStatus(minioErr.StatusCode) {
		return minioErr.Code
	}
	return ""
}

func isClientErrorStatus(status int) bool {
	return status >= 400 && status < 500
}

func (h *policyHandlers) inUserLock(ctx context.Context, user string, fn func() error) error {
	lock, err := h.userLocker.Lock(ctx, user, store.WithDuration(time.Second), store.WithRetry(true))
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return lock.Do(ctx, time.Second, fn)
}

func (h *policyHandlers) inReplicationLock(ctx context.Context, id entity.UniversalReplicationID, fn func() error) error {
	lock, err := h.replicationStatusLocker.Lock(ctx, id, store.WithDuration(time.Second), store.WithRetry(true))
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return lock.Do(ctx, time.Second, fn)
}

func (h *policyHandlers) AddRouting(ctx context.Context, req *pb.AddRoutingRequest) (*emptypb.Empty, error) {
	if err := h.credsSvc.HasUser(req.ToStorage, req.User); err != nil {
		return nil, err
	}
	err := h.inUserLock(ctx, req.User, func() error {
		if req.Bucket != nil && *req.Bucket != "" {
			return h.policySvc.SetBucketRouting(ctx, entity.BucketRoutingPolicyID{
				User:   req.User,
				Bucket: *req.Bucket,
			}, req.ToStorage)
		}
		return h.policySvc.SetUserRouting(ctx, req.User, req.ToStorage)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) DeleteRouting(ctx context.Context, req *pb.RoutingID) (*emptypb.Empty, error) {
	if req.User == "" {
		return nil, fmt.Errorf("%w: user is required", dom.ErrInvalidArg)
	}
	err := h.inUserLock(ctx, req.User, func() error {
		if req.Bucket != nil && *req.Bucket != "" {
			return h.policySvc.DeleteBucketRouting(ctx, entity.BucketRoutingPolicyID{
				User:   req.User,
				Bucket: *req.Bucket,
			})
		}
		return h.policySvc.DeleteUserRouting(ctx, req.User)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) BlockRouting(ctx context.Context, req *pb.RoutingID) (*emptypb.Empty, error) {
	if req.User == "" {
		return nil, fmt.Errorf("%w: user is required", dom.ErrInvalidArg)
	}
	err := h.inUserLock(ctx, req.User, func() error {
		if req.Bucket != nil && *req.Bucket != "" {
			return h.policySvc.BlockBucketRouting(ctx, entity.BucketRoutingPolicyID{
				User:   req.User,
				Bucket: *req.Bucket,
			})
		}
		return h.policySvc.BlockUserRouting(ctx, req.User)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) UnblockRouting(ctx context.Context, req *pb.RoutingID) (*emptypb.Empty, error) {
	if req.User == "" {
		return nil, fmt.Errorf("%w: user is required", dom.ErrInvalidArg)
	}
	err := h.inUserLock(ctx, req.User, func() error {
		if req.Bucket != nil && *req.Bucket != "" {
			return h.policySvc.UnblockBucketRouting(ctx, entity.BucketRoutingPolicyID{
				User:   req.User,
				Bucket: *req.Bucket,
			})
		}
		return h.policySvc.UnblockUserRouting(ctx, req.User)
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (h *policyHandlers) ListRoutings(ctx context.Context, req *pb.RoutingsRequest) (*pb.RoutingsResponse, error) {
	res := &pb.RoutingsResponse{
		Main: h.credsSvc.MainStorage(),
	}

	users := h.credsSvc.ListAllUsers()
	if req.Filter != nil && req.Filter.User != nil && *req.Filter.User != "" {
		// filter by user if set
		users = []string{*req.Filter.User}
	}
	if !req.HideBucketRoutings {
		for _, user := range users {
			br, err := h.policySvc.GetBucketRoutings(ctx, user)
			if err != nil {
				return nil, err
			}
			bb, err := h.policySvc.GetBucketRoutingBlocks(ctx, user)
			if err != nil {
				return nil, err
			}
			res.BucketRoutings = append(res.BucketRoutings, toBucketRoutingsPb(req.Filter, user, br, bb)...)
		}
	}
	if !req.HideUserRoutings {
		ur, err := h.policySvc.GetUserRoutings(ctx)
		if err != nil {
			return nil, err
		}
		ub, err := h.policySvc.GetUserRoutingBlocks(ctx)
		if err != nil {
			return nil, err
		}
		res.UserRoutings = toUserRoutingsPb(req.Filter, ur, ub)
	}
	return res, nil
}

func (h *policyHandlers) TestProxy(ctx context.Context, req *pb.TestProxyRequest) (*pb.TestProxyResponse, error) {
	var err error
	ctx, err = h.policySvc.BuildProxyContext(ctx, req.User, req.Bucket)
	if err != nil {
		if errors.Is(err, dom.ErrRoutingBlock) {
			return &pb.TestProxyResponse{
				IsBlocked: true,
			}, nil
		}
		return nil, err
	}
	result := &pb.TestProxyResponse{
		RouteToStorage: xctx.GetRoutingPolicy(ctx),
	}
	replications := xctx.GetReplications(ctx)
	for _, repl := range replications {
		result.Replications = append(result.Replications, replicationIDToPb(repl))
	}
	return result, nil
}
