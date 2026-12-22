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

func (s *versionInfoCopySvc) CopyObject(_ context.Context, _ entity.UniversalReplicationID, from, to copy.File, _ copy.Resume) error {
	s.copied[to.Storage] = append(s.copied[to.Storage], from.Version)
	return nil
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
