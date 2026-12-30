// Copyright 2026 Clyso GmbH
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
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/service/worker/copy"
)

type versionInfoCopySvc struct {
	copy.CopySvc
	versions []entity.ObjectVersionInfo
	copied   map[string][]string
}

func (s *versionInfoCopySvc) GetVersionInfo(context.Context, string, copy.File) ([]entity.ObjectVersionInfo, error) {
	return s.versions, nil
}

func (s *versionInfoCopySvc) GetLastMigratedVersionInfo(context.Context, string, copy.File) (entity.ObjectVersionInfo, error) {
	return entity.ObjectVersionInfo{}, dom.ErrNotFound
}

func (s *versionInfoCopySvc) PrepareVersion(_ context.Context, _ entity.UniversalReplicationID, from, to copy.File, _ bool) (*copy.PreparedVersion, error) {
	return &copy.PreparedVersion{
		Write: func() error {
			s.copied[to.Storage] = append(s.copied[to.Storage], from.Version)
			return nil
		},
	}, nil
}

func TestVersionedMigrationKeepsPendingVersionsForOtherDestination(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	versions := store.NewObjectVersionInfoStore(client)
	copier := &versionInfoCopySvc{
		versions: []entity.ObjectVersionInfo{
			{Version: "v3"},
			{Version: "v2"},
			{Version: "v1"},
		},
		copied: make(map[string][]string),
	}
	worker := &svc{
		queueSvc:     tasks.NewQueueService(asynq.NewClientFromRedisClient(client), inspector),
		versionedSvc: NewVersionedMigrationSvc(copier, versions, store.NewObjectLocker(client, 0)),
		limit:        ratelimit.New(client, nil),
	}

	listVersions := func(destination string) *asynq.Task {
		t.Helper()
		policy := entity.NewBucketReplicationPolicy("user", "src", "bucket", destination, "bucket")
		id := entity.UniversalFromBucketReplication(policy)
		listing := tasks.ListObjectVersionsPayload{
			Bucket: policy.FromBucket,
			Prefix: "photo.jpg",
		}
		listing.SetReplicationID(id, 1)
		data, err := json.Marshal(listing)
		r.NoError(err)
		r.NoError(worker.HandleObjectVersionList(ctx, asynq.NewTask(tasks.TypeMigrateObjectListVersions, data)))

		pending, err := inspector.ListPendingTasks(tasks.InitMigrationCopyQueue(id))
		r.NoError(err)
		r.Len(pending, 1)
		r.Equal(tasks.TypeMigrateVersionedObject, pending[0].Type)
		return asynq.NewTask(pending[0].Type, pending[0].Payload)
	}

	t.Log("listing the same source object for both destinations before either copy runs")
	east := listVersions("east")
	west := listVersions("west")
	want := []string{
		"v1",
		"v2",
		"v3",
	}

	r.NoError(worker.HandleVersionedObjectMigration(ctx, east))
	r.Equal(want, copier.copied["east"])
	remaining, err := versions.GetAllIDs(ctx)
	r.NoError(err)
	r.Len(remaining, 1, "the west migration must still have its pending versions")

	r.NoError(worker.HandleVersionedObjectMigration(ctx, west))
	r.Equal(map[string][]string{
		"east": want,
		"west": want,
	}, copier.copied)
	remaining, err = versions.GetAllIDs(ctx)
	r.NoError(err)
	r.Empty(remaining)
}

func TestVersionedMigrationSvc_ListVersionsReplacesStoredList(t *testing.T) {
	r := require.New(t)
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	versionStore := store.NewObjectVersionInfoStore(client)
	copySvc := &versionInfoCopySvc{versions: []entity.ObjectVersionInfo{{Version: "v2", Size: 2}, {Version: "v1", Size: 1}}}
	svc := NewVersionedMigrationSvc(copySvc, versionStore, nil)
	replicationID := entity.NewBucketReplicationPolicy("user", "src", "bucket", "dst", "bucket")
	objectID := entity.NewVersionedObjectID(entity.UniversalFromBucketReplication(replicationID), replicationID.FromBucket, "obj")

	r.NoError(svc.ListVersions(t.Context(), objectID, replicationID))
	r.NoError(svc.ListVersions(t.Context(), objectID, replicationID))
	got, err := versionStore.GetAll(t.Context(), objectID)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "v1", Size: 1}, {Version: "v2", Size: 2}}, got, "listing the same object twice must store its versions once, oldest first")

	copySvc.versions = []entity.ObjectVersionInfo{{Version: "v3", Size: 3}, {Version: "v2", Size: 2}}
	r.NoError(svc.ListVersions(t.Context(), objectID, replicationID))
	got, err = versionStore.GetAll(t.Context(), objectID)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "v2", Size: 2}, {Version: "v3", Size: 3}}, got, "relisting must replace the stored versions with the current source versions")
}

func TestVersionedMigrationSvc_ListVersionsWithoutSourceVersionsDropsStoredList(t *testing.T) {
	r := require.New(t)
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	versionStore := store.NewObjectVersionInfoStore(client)
	copySvc := &versionInfoCopySvc{versions: []entity.ObjectVersionInfo{{Version: "v1", Size: 1}}}
	svc := NewVersionedMigrationSvc(copySvc, versionStore, nil)
	replicationID := entity.NewBucketReplicationPolicy("user", "src", "bucket", "dst", "bucket")
	objectID := entity.NewVersionedObjectID(entity.UniversalFromBucketReplication(replicationID), replicationID.FromBucket, "obj")

	r.NoError(svc.ListVersions(t.Context(), objectID, replicationID))

	copySvc.versions = []entity.ObjectVersionInfo{}
	r.NoError(svc.ListVersions(t.Context(), objectID, replicationID))
	got, err := versionStore.GetAll(t.Context(), objectID)
	r.NoError(err)
	r.Empty(got, "relisting an object without source versions must drop its stored versions")
}

type backupVersionsCopySvc struct {
	copy.CopySvc
	versions  map[string][]entity.ObjectVersionInfo
	last      entity.ObjectVersionInfo
	common    string
	copied    []string
	cleared   bool
	suspended bool
}

func (s *backupVersionsCopySvc) IsBucketVersioned(context.Context, string, copy.Bucket) (bool, error) {
	return !s.suspended, nil
}

func (s *backupVersionsCopySvc) GetVersionInfo(_ context.Context, _ string, file copy.File) ([]entity.ObjectVersionInfo, error) {
	return s.versions[file.Storage], nil
}

func (s *backupVersionsCopySvc) GetLastMigratedVersionInfo(context.Context, string, copy.File) (entity.ObjectVersionInfo, error) {
	if s.last.Version == "" {
		return entity.ObjectVersionInfo{}, dom.ErrInvalidArg
	}
	return s.last, nil
}

func (s *backupVersionsCopySvc) MatchVersions(context.Context, string, copy.File, copy.File) (entity.ObjectVersionInfo, error) {
	if s.common == "" {
		return entity.ObjectVersionInfo{}, dom.ErrInvalidArg
	}
	return entity.ObjectVersionInfo{Version: s.common}, nil
}

func (s *backupVersionsCopySvc) PrepareVersion(_ context.Context, _ entity.UniversalReplicationID, from, _ copy.File, replace bool) (*copy.PreparedVersion, error) {
	version := &copy.PreparedVersion{}
	if replace {
		version.ClearDestination = func() error {
			s.cleared = true
			s.copied = nil
			return nil
		}
	}
	version.Write = func() error {
		s.copied = append(s.copied, from.Version)
		return nil
	}
	return version, nil
}

func TestVersionedMigrationSvc_ResumesVersions(t *testing.T) {
	versions := func(ids ...string) []entity.ObjectVersionInfo {
		var res []entity.ObjectVersionInfo
		for _, id := range ids {
			res = append(res, entity.ObjectVersionInfo{Version: id})
		}
		return res
	}
	tests := []struct {
		name        string
		last        string
		common      string
		destination []entity.ObjectVersionInfo
		// written are source versions added after the listing
		written     []entity.ObjectVersionInfo
		emptyRelist bool
		wantCopied  []string
		wantCleared bool
		suspended   bool
		mode        entity.ReplicationMode
	}{
		{name: "complete", last: "v2", destination: versions("b", "a"), wantCopied: []string{"v3"}, mode: entity.ModeBackup},
		{name: "more versions than the source", last: "v2", destination: versions("c", "b", "a"), wantCopied: []string{"v3"}, mode: entity.ModeBackup},
		{name: "an older version is missing", last: "v2", destination: versions("b"), wantCopied: []string{"v1", "v2", "v3"}, wantCleared: true, mode: entity.ModeBackup},
		{name: "nothing is older than the first version, so the backup is not listed", last: "v1", wantCopied: []string{"v2", "v3"}, mode: entity.ModeBackup},
		{name: "suspended versioning keeps one version", last: "v2", destination: versions("null"), wantCopied: []string{"v3"}, suspended: true, mode: entity.ModeBackup},
		{name: "an event copied a new version first", last: "v4", destination: versions("d"), written: versions("v4"), wantCopied: []string{"v1", "v2", "v3", "v4"}, wantCleared: true, mode: entity.ModeBackup},
		{name: "an event copied a new version to a complete backup", last: "v4", destination: versions("d", "c", "b", "a"), written: versions("v4"), mode: entity.ModeBackup},
		{
			name:        "all source versions are gone when backup lists again",
			last:        "v0",
			destination: versions("b", "a"),
			emptyRelist: true,
			mode:        entity.ModeBackup,
		},
		{
			name:    "an event copied a newer version before migration",
			written: versions("v4"),
			wantCopied: []string{
				"v1",
				"v2",
				"v3",
				"v4",
			},
			wantCleared: true,
			mode:        entity.ModeMigration,
		},
		{name: "last migrated version is deleted from the source", last: "v0", destination: versions("a"), wantCopied: []string{"v1", "v2", "v3"}, wantCleared: true, mode: entity.ModeMigration},
		{name: "a restore changed the version IDs of the source", last: "old", common: "v2", destination: versions("b", "a"), wantCopied: []string{"v3"}, mode: entity.ModeBackup},
		{name: "a backup without versioning is overwritten, not cleared", last: "old", destination: versions("null"), wantCopied: []string{"v1", "v2", "v3"}, suspended: true, mode: entity.ModeBackup},
		{name: "a backup without versioning has the latest restored version", last: "v1", common: "v3", destination: versions("null"), suspended: true, mode: entity.ModeBackup},
		{name: "restore continues after the last common version", last: "v3", common: "v1", wantCopied: []string{"v2", "v3"}, mode: entity.ModeRestore},
		{name: "restore replaces another history", last: "v3", wantCopied: []string{"v1", "v2", "v3"}, wantCleared: true, mode: entity.ModeRestore},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := xctx.SetReplicationMode(t.Context(), tt.mode)
			client := testutil.SetupRedis(t)
			copySvc := &backupVersionsCopySvc{
				versions:  map[string][]entity.ObjectVersionInfo{"src": versions("v3", "v2", "v1"), "dst": tt.destination},
				last:      entity.ObjectVersionInfo{Version: tt.last},
				common:    tt.common,
				suspended: tt.suspended,
			}
			svc := NewVersionedMigrationSvc(copySvc, store.NewObjectVersionInfoStore(client), store.NewObjectLocker(client, 0))
			replicationID := entity.NewBucketReplicationPolicy("user", "src", "bucket", "dst", "bucket")
			objectID := entity.NewVersionedObjectID(entity.UniversalFromBucketReplication(replicationID), replicationID.FromBucket, "obj")

			r.NoError(svc.ListVersions(ctx, objectID, replicationID))
			copySvc.versions["src"] = append(tt.written, copySvc.versions["src"]...)
			if tt.emptyRelist {
				delete(copySvc.versions, "src")
			}

			if tt.mode == entity.ModeMigration && tt.wantCleared {
				t.Log("another worker holds the destination lock")
				key := entity.NewObjectLockID(replicationID.ToStorage, replicationID.ToBucket, objectID.Name)
				lock, err := svc.objectLocker.Lock(ctx, key)
				r.NoError(err)
				err = svc.MigrateVersions(ctx, replicationID, objectID)
				lock.Release(ctx)

				var busy *dom.ErrRateLimitExceeded
				r.ErrorAs(err, &busy)
				r.False(copySvc.cleared)
				r.Empty(copySvc.copied)
			}

			r.NoError(svc.MigrateVersions(ctx, replicationID, objectID))
			r.Equal(tt.wantCopied, copySvc.copied)
			r.Equal(tt.wantCleared, copySvc.cleared)
		})
	}
}
