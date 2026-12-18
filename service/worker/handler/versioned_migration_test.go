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
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/service/worker/copy"
)

type versionInfoCopySvc struct {
	copy.CopySvc
	versions []entity.ObjectVersionInfo
}

func (s *versionInfoCopySvc) GetVersionInfo(context.Context, string, copy.File) ([]entity.ObjectVersionInfo, error) {
	return s.versions, nil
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
