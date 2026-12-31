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
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func tsToPb(ts *time.Time) *timestamppb.Timestamp {
	if ts == nil {
		return nil
	}
	return timestamppb.New(*ts)
}

func replicationToPb(id entity.UniversalReplicationID, value entity.ReplicationStatusExtended) *pb.Replication {
	res := &pb.Replication{
		CreatedAt:      timestamppb.New(value.CreatedAt),
		IsPaused:       value.IsPaused,
		IsInitDone:     value.InitDone(),
		InitObjListed:  toListed(value.InitMigration),
		InitObjDone:    int64(value.InitMigration.Done),
		Events:         toListed(value.EventMigration),
		EventsDone:     int64(value.EventMigration.Done),
		HasSwitch:      value.Switch != nil,
		IsArchived:     value.IsArchived,
		ArchivedAt:     tsToPb(value.ArchivedAt),
		Id:             replicationIDToPb(id),
		EventLag:       durationToPb(value.Latency()),
		SwitchInfo:     toPbSwitchStatus(value.Switch),
		EventSource:    eventSourceFromStatus(value.ReplicationStatus),
		Opts:           replicationOptsToPb(value.ReplicationStatus),
		WebhookUrl:     webhookURLFromStatus(value.ReplicationStatus),
		DisableProxy:   value.DisableProxy,
		InitObjFailed:  value.InitObjFailed,
		InitListFailed: value.InitListFailed,
		EventsFailed:   value.EventsFailed,
		InitStartedAt:  timestamppb.New(value.RunStartedAt()),
		InitDoneAt:     tsToPb(value.InitDoneAt),
		Mode:           modeToPb(value.Mode),
	}
	e := value.Encryption
	if e == nil {
		return res
	}

	switch {
	case e.Transit:
		res.KeyKind = pb.KeyKind_KEY_KIND_TRANSIT.Enum()
	case e.DeriveKey:
		res.KeyKind = pb.KeyKind_KEY_KIND_SEED.Enum()
	default:
		res.KeyKind = pb.KeyKind_KEY_KIND_RAW.Enum()
	}
	if e.Decrypting(value.Mode) {
		res.EncryptionMode = pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT.Enum()
		res.Names = new("auto")
		return res
	}

	res.EncryptionMode = pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum()
	res.Cipher = new(string(e.Cipher))
	res.Names = new("visible")
	if e.ObfuscateNames {
		res.Names = new("obfuscated")
	}
	return res
}

func modeToPb(mode entity.ReplicationMode) pb.ReplicationMode {
	switch mode {
	case entity.ModeRestore:
		return pb.ReplicationMode_MODE_RESTORE
	case entity.ModeBackup:
		return pb.ReplicationMode_MODE_BACKUP
	default:
		return pb.ReplicationMode_MODE_MIGRATION
	}
}

func pbToCreateMode(mode pb.ReplicationMode) (entity.ReplicationMode, error) {
	switch mode {
	case pb.ReplicationMode_MODE_MIGRATION:
		return entity.ModeMigration, nil
	case pb.ReplicationMode_MODE_BACKUP:
		return entity.ModeBackup, nil
	default:
		return 0, fmt.Errorf("%w: replication cannot be created in mode %s", dom.ErrInvalidArg, mode)
	}
}

func webhookURLFromStatus(s *entity.ReplicationStatus) string {
	if s == nil {
		return ""
	}
	return s.AgentURL
}

func eventSourceFromStatus(s *entity.ReplicationStatus) pb.EventSource {
	if s == nil {
		return pb.EventSource_EVENT_SOURCE_PROXY
	}
	switch dom.EventSource(s.EventSource) {
	case dom.EventSourceS3Notification:
		return pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION
	case dom.EventSourceWebhook:
		return pb.EventSource_EVENT_SOURCE_WEBHOOK
	case dom.EventSourceProxy:
		return pb.EventSource_EVENT_SOURCE_PROXY
	default:
		// backward compat: legacy replications without event_source
		if s.AgentURL != "" {
			return pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION
		}
		return pb.EventSource_EVENT_SOURCE_PROXY
	}
}

func replicationOptsToPb(s *entity.ReplicationStatus) *pb.ReplicationOpts {
	if s == nil {
		return nil
	}
	return &pb.ReplicationOpts{
		Versioning:        s.Versioning,
		Tagging:           s.Tagging,
		Acl:               s.ACL,
		Lifecycle:         s.Lifecycle,
		Policy:            s.Policy,
		PreserveAclGrants: s.PreserveACLGrants,
		Schedule:          s.Schedule,
		Sse:               sseModeToPb(s.SSE),
	}
}

func sseModeToPb(mode *dom.SSEMode) *pb.SSEMode {
	if mode == nil {
		return nil
	}
	switch *mode {
	case dom.SSEModeCopy:
		return pb.SSEMode_SSE_MODE_COPY.Enum()
	case dom.SSEModeAlways:
		return pb.SSEMode_SSE_MODE_ALWAYS.Enum()
	default:
		return pb.SSEMode_SSE_MODE_NONE.Enum()
	}
}

func pbToSSEMode(mode *pb.SSEMode) *dom.SSEMode {
	if mode == nil {
		return nil
	}
	switch *mode {
	case pb.SSEMode_SSE_MODE_COPY:
		return new(dom.SSEModeCopy)
	case pb.SSEMode_SSE_MODE_ALWAYS:
		return new(dom.SSEModeAlways)
	default:
		return new(dom.SSEModeNone)
	}
}

func pbToReplicationOpts(in *pb.ReplicationOpts) entity.ReplicationOptions {
	if in == nil {
		return entity.ReplicationOptions{}
	}
	return entity.ReplicationOptions{
		Versioning:        in.Versioning,
		Tagging:           in.Tagging,
		ACL:               in.Acl,
		Lifecycle:         in.Lifecycle,
		Policy:            in.Policy,
		PreserveACLGrants: in.PreserveAclGrants,
		Schedule:          in.Schedule,
		SSE:               pbToSSEMode(in.Sse),
	}
}

func pbToReplicationEncryption(req *pb.ReplicationOpts) (*entity.ReplicationEncryption, error) {
	if !hasEncryptionOptions(req) {
		return nil, nil
	}

	settings := &entity.ReplicationEncryption{}
	switch req.GetEncryptionMode() {
	case pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT:
		settings.Format = entity.FormatChorusV1
		settings.Cipher = entity.DefaultCipher
		if req.Cipher != nil {
			if *req.Cipher == "" {
				return nil, fmt.Errorf("%w: cipher cannot be empty", dom.ErrInvalidArg)
			}
			settings.Cipher = entity.Cipher(*req.Cipher)
		}
		settings.ObfuscateNames = req.GetObfuscateNames()
	case pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT:
		if req.Cipher != nil || req.ObfuscateNames != nil {
			return nil, fmt.Errorf("%w: decryption detects the cipher and object names automatically", dom.ErrInvalidArg)
		}
		settings.Decrypt = true
		settings.Format = entity.FormatAuto
	default:
		return nil, fmt.Errorf("%w: encryption_mode must select encryption or decryption", dom.ErrInvalidArg)
	}

	if req.GetKeyMaterial() == "" {
		return nil, fmt.Errorf("%w: key_material requires a key, passphrase or credential reference", dom.ErrInvalidArg)
	}

	switch req.GetKeyKind() {
	case pb.KeyKind_KEY_KIND_RAW:
	case pb.KeyKind_KEY_KIND_SEED:
		settings.DeriveKey = true
	case pb.KeyKind_KEY_KIND_TRANSIT:
		settings.Transit = true
	default:
		return nil, fmt.Errorf("%w: unknown key_kind", dom.ErrInvalidArg)
	}

	return settings, nil
}

func toListed(in entity.QueueStats) int64 {
	return int64(in.Unprocessed + in.Done)
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func pbToDowntimeOpts(in *pb.SwitchDowntimeOpts) *entity.ReplicationSwitchDowntimeOpts {
	if in == nil {
		return nil
	}
	return &entity.ReplicationSwitchDowntimeOpts{
		StartOnInitDone:     in.StartOnInitDone,
		Cron:                in.Cron,
		StartAt:             pbToTs(in.StartAt),
		MaxDuration:         pbToDuration(in.MaxDuration),
		MaxEventLag:         in.MaxEventLag,
		SkipBucketCheck:     in.SkipBucketCheck,
		ContinueReplication: in.ContinueReplication,
	}
}

func pbToTs(in *timestamppb.Timestamp) *time.Time {
	if in == nil {
		return nil
	}
	ts := in.AsTime()
	return &ts
}

func pbToDuration(in *durationpb.Duration) time.Duration {
	if in == nil {
		return 0
	}
	return in.AsDuration()
}

func toPbSwitchStatus(in *entity.ReplicationSwitchInfo) *pb.ReplicationSwitch {
	if in == nil {
		return nil
	}

	id := in.ReplicationID()
	fromBucket, toBucket := "", ""
	if bucketID, ok := id.AsBucketID(); ok {
		fromBucket = bucketID.FromBucket
		toBucket = bucketID.ToBucket
	}
	res := &pb.ReplicationSwitch{
		LastStatus:    toPbSwitchWithDowntimeStatus(in.LastStatus),
		ZeroDowntime:  in.IsZeroDowntime(),
		LastStartedAt: tsToPb(in.LastStartedAt),
		DoneAt:        tsToPb(in.DoneAt),
		History:       in.History,
		ReplicationId: &pb.ReplicationID{
			User:        id.User(),
			ToBucket:    strPtr(toBucket),
			FromStorage: id.FromStorage(),
			ToStorage:   id.ToStorage(),
			FromBucket:  strPtr(fromBucket),
		},
	}
	if in.IsZeroDowntime() {
		res.MultipartTtl = durationToPb(in.MultipartTTL)
	} else {
		res.DowntimeOpts = toPbDowntimeOpts(in.ReplicationSwitchDowntimeOpts)
	}
	return res
}

func toPbSwitchWithDowntimeStatus(in entity.ReplicationSwitchStatus) pb.ReplicationSwitch_Status {
	switch in {
	case entity.StatusInProgress:
		return pb.ReplicationSwitch_IN_PROGRESS
	case entity.StatusCheckInProgress:
		return pb.ReplicationSwitch_CHECK_IN_PROGRESS
	case entity.StatusSkipped:
		return pb.ReplicationSwitch_SKIPPED
	case entity.StatusError:
		return pb.ReplicationSwitch_ERROR
	case entity.StatusDone:
		return pb.ReplicationSwitch_DONE
	default:
		return pb.ReplicationSwitch_NOT_STARTED
	}
}

func durationToPb(in time.Duration) *durationpb.Duration {
	if in == 0 {
		return nil
	}
	return durationpb.New(in)
}

func toPbDowntimeOpts(in entity.ReplicationSwitchDowntimeOpts) *pb.SwitchDowntimeOpts {
	return &pb.SwitchDowntimeOpts{
		StartOnInitDone:     in.StartOnInitDone,
		Cron:                in.Cron,
		StartAt:             tsToPb(in.StartAt),
		MaxDuration:         durationToPb(in.MaxDuration),
		MaxEventLag:         in.MaxEventLag,
		SkipBucketCheck:     in.SkipBucketCheck,
		ContinueReplication: in.ContinueReplication,
	}
}

func toPbStorages(credsSvc objstore.CredsService) []*pb.Storage {
	storages := credsSvc.Storages()
	snapshot := credsSvc.Snapshot()
	res := make([]*pb.Storage, 0, len(storages))
	for name, storType := range storages {
		storage := &pb.Storage{
			Name:     name,
			IsMain:   name == credsSvc.MainStorage(),
			Provider: pb.Storage_Type(pb.Storage_Type_value[string(storType)]),
		}
		for _, info := range snapshot.ListCredentials(name) {
			storage.Credentials = append(storage.Credentials, &pb.Credential{
				Alias:     info.Alias,
				AccessKey: info.AccessKey,
			})
		}

		switch storType {
		case dom.S3:
			addr, err := credsSvc.GetS3Address(name)
			if err != nil {
				continue
			}
			storage.Address = addr.Address
		case dom.Swift:
			storConf, err := credsSvc.GetSwiftAddress(name)
			if err != nil {
				continue
			}
			storage.Address = fmt.Sprintf("[%s, Endpoint: %s]", storConf.AuthURL, storConf.StorageEndpointName)
		}
		slices.SortFunc(storage.Credentials, func(a, b *pb.Credential) int {
			if n := strings.Compare(a.Alias, b.Alias); n != 0 {
				return n
			}
			return strings.Compare(a.AccessKey, b.AccessKey)
		})
		res = append(res, storage)
	}
	return res
}

func pbToReplicationID(in *pb.ReplicationID) (entity.UniversalReplicationID, error) {
	if in == nil {
		return entity.UniversalReplicationID{}, fmt.Errorf("%w: replication ID is not set", dom.ErrInvalidArg)
	}
	fromBucket, toBucket := dereferStr(in.FromBucket), dereferStr(in.ToBucket)
	isUser := fromBucket == "" && toBucket == ""
	var result entity.UniversalReplicationID
	if isUser {
		// user replication
		result = entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy(in.User, in.FromStorage, in.ToStorage))
	} else {
		// bucket replication
		result = entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
			User:        in.User,
			FromStorage: in.FromStorage,
			FromBucket:  fromBucket,
			ToStorage:   in.ToStorage,
			ToBucket:    toBucket,
		})
	}
	return result, result.Validate()
}

func replicationIDToPb(in entity.UniversalReplicationID) *pb.ReplicationID {
	fromBucket, toBucket := "", ""
	if bucketID, ok := in.AsBucketID(); ok {
		fromBucket = bucketID.FromBucket
		toBucket = bucketID.ToBucket
	}
	return &pb.ReplicationID{
		User:        in.User(),
		FromStorage: in.FromStorage(),
		ToStorage:   in.ToStorage(),
		FromBucket:  strPtr(fromBucket),
		ToBucket:    strPtr(toBucket),
	}
}

func dereferStr(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func toUserRoutingsPb(filter *pb.RoutingsRequest_Filter, routings map[string]string, blocks map[string]bool) []*pb.UserRouting {
	var res []*pb.UserRouting
	for user, toStorage := range routings {
		if filter != nil && filter.User != nil && *filter.User != "" && user != *filter.User {
			continue
		}
		if filter != nil && filter.ToStorage != nil && *filter.ToStorage != "" && toStorage != *filter.ToStorage {
			continue
		}
		blocked := blocks[user]
		if filter != nil && filter.IsBlocked != nil && *filter.IsBlocked != blocked {
			continue
		}

		res = append(res, &pb.UserRouting{
			User:      user,
			ToStorage: toStorage,
			IsBlocked: blocked,
		})
	}
	for user, isBlocked := range blocks {
		if filter != nil && filter.User != nil && *filter.User != "" && user != *filter.User {
			continue
		}
		if filter != nil && filter.IsBlocked != nil && *filter.IsBlocked != isBlocked {
			continue
		}
		_, exists := routings[user]
		if !exists && isBlocked {
			// add blocked routing without target
			res = append(res, &pb.UserRouting{
				User:      user,
				ToStorage: "",
				IsBlocked: isBlocked,
			})
		}
	}
	return res
}

func toBucketRoutingsPb(filter *pb.RoutingsRequest_Filter, user string, routings map[string]string, blocks map[string]bool) []*pb.BucketRouting {
	var res []*pb.BucketRouting
	for bucket, toStorage := range routings {
		if filter != nil && filter.Bucket != nil && *filter.Bucket != "" && bucket != *filter.Bucket {
			continue
		}
		if filter != nil && filter.ToStorage != nil && *filter.ToStorage != "" && toStorage != *filter.ToStorage {
			continue
		}
		blocked := blocks[bucket]
		if filter != nil && filter.IsBlocked != nil && *filter.IsBlocked != blocked {
			continue
		}
		res = append(res, &pb.BucketRouting{
			User:      user,
			Bucket:    bucket,
			ToStorage: toStorage,
			IsBlocked: blocked,
		})
	}
	for bucket, isBlocked := range blocks {
		if filter != nil && filter.Bucket != nil && *filter.Bucket != "" && bucket != *filter.Bucket {
			continue
		}
		if filter != nil && filter.IsBlocked != nil && *filter.IsBlocked != isBlocked {
			continue
		}
		_, exists := routings[bucket]
		if !exists && isBlocked {
			// add blocked routing without target
			res = append(res, &pb.BucketRouting{
				User:      user,
				Bucket:    bucket,
				ToStorage: "",
				IsBlocked: isBlocked,
			})
		}
	}
	return res
}

func pbToDiffID(in []*pb.MigrateLocation) entity.DiffID {
	if in == nil {
		return entity.NewDiffID()
	}
	diffLocations := make([]entity.DiffLocation, 0, len(in))
	for _, reqLocation := range in {
		diffLocations = append(diffLocations, entity.NewDiffLocation(reqLocation.Storage, reqLocation.Bucket))
	}
	return entity.NewDiffID(diffLocations...)
}

func diffLocationsToPB(in []entity.DiffLocation) []*pb.MigrateLocation {
	locations := make([]*pb.MigrateLocation, 0, len(in))
	for _, diffLocation := range in {
		locations = append(locations, &pb.MigrateLocation{
			Storage: diffLocation.Storage,
			Bucket:  diffLocation.Bucket,
		})
	}
	return locations
}

func diffStatusToPB(in entity.DiffStatus) *pb.DiffCheck {
	status := &pb.DiffCheck{
		Locations:   diffLocationsToPB(in.Locations),
		Queued:      in.Check.Queue.Queued,
		Completed:   in.Check.Queue.Completed,
		Failed:      in.Check.Queue.Failed,
		Attempted:   in.Check.Queue.Attempted,
		Ready:       in.Check.Queue.Ready,
		Consistent:  in.Check.Consistent,
		Versioned:   in.Check.Settings.Versioned,
		IgnoreSizes: in.Check.Settings.IgnoreSizes,
		IgnoreEtags: in.Check.Settings.IgnoreEtags,
	}

	if in.FixQueue != nil {
		status.FixQueued = in.FixQueue.Queued
		status.FixCompleted = in.FixQueue.Completed
		status.FixFailed = in.FixQueue.Failed
		status.FixAttempted = in.FixQueue.Attempted
		status.FixReady = in.FixQueue.Ready
	}

	return status
}
