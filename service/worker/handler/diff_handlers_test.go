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

// DiffCtrl and the migration worker can list the same object before either
// copy runs. A shared destination exposes missing versions, and reading the
// other job's list catches a premature deletion even if its copy is skipped.

package handler

import (
	"context"
	"encoding/json"
	"io"
	"iter"
	"slices"
	"strconv"
	"testing"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/service/worker/copy"
)

const (
	diffUser            = "admin"
	diffKey             = "photo.jpg"
	diffNotesKey        = "notes.txt"
	diffSource          = "main"
	diffTarget          = "east"
	diffOrigin          = "origin"
	diffBackup          = "backup"
	diffPhotoSize       = 4
	diffReportPageSize  = 2
	diffMigrationQueue  = "migr_copy_obj:admin:main:east:origin:backup"
	expectedVersionCopy = `{
		"Locations":[{"Storage":"east","Bucket":"backup"},{"Storage":"main","Bucket":"origin"}],
		"User":"admin","SourceIndex":1,"DestinationIndex":0,"Object":"photo.jpg"
	}`
	missingCopySource = `{
		"Locations":[{"Storage":"main","Bucket":"origin"},{"Storage":"west","Bucket":"archive"}],
		"User":"admin","DestinationIndex":1,"Object":"photo.jpg"
	}`
	missingCopyDestination = `{
		"Locations":[{"Storage":"main","Bucket":"backup"},{"Storage":"main","Bucket":"origin"}],
		"User":"admin","SourceIndex":1,"Object":"photo.jpg"
	}`
	invalidCopyDestination = `{
		"Locations":[{"Storage":"main","Bucket":"origin"},{"Storage":"west","Bucket":"archive"}],
		"User":"admin","SourceIndex":0,"DestinationIndex":2,"Object":"photo.jpg"
	}`
)

type diffVersionHistory struct {
	copy.CopySvc
	listErr     error
	beforeCopy  func() error
	failVersion string
	source      []entity.ObjectVersionInfo
	target      []string
	clears      int
}

func (h *diffVersionHistory) GetVersionInfo(_ context.Context, user string, from copy.File) ([]entity.ObjectVersionInfo, error) {
	if user != diffUser || from != copy.NewFile(diffSource, diffOrigin, diffKey) {
		return nil, dom.ErrInvalidArg
	}
	return h.source, h.listErr
}

func (h *diffVersionHistory) GetLastMigratedVersionInfo(_ context.Context, user string, to copy.File) (entity.ObjectVersionInfo, error) {
	if user != diffUser || to != copy.NewFile(diffTarget, diffBackup, diffKey) {
		return entity.ObjectVersionInfo{}, dom.ErrInvalidArg
	}
	if len(h.target) == 0 {
		return entity.ObjectVersionInfo{}, dom.ErrNotFound
	}
	return entity.ObjectVersionInfo{Version: h.target[len(h.target)-1]}, nil
}

func (h *diffVersionHistory) ClearDestination(context.Context, string, copy.File, bool) error {
	h.clears++
	h.target = nil
	return nil
}

func (h *diffVersionHistory) CopyObject(_ context.Context, id entity.UniversalReplicationID, from, to copy.File, resume copy.Resume) error {
	if h.beforeCopy != nil {
		before := h.beforeCopy
		h.beforeCopy = nil
		if err := before(); err != nil {
			return err
		}
	}

	if from.Version == h.failVersion {
		return dom.ErrInternal
	}
	if resume != copy.ResumeVerified || id != diffObjectID().ReplicationID ||
		from != copy.NewVersionedFile(diffSource, diffOrigin, diffKey, from.Version) ||
		to != copy.NewVersionedFile(diffTarget, diffBackup, diffKey, from.Version) {
		return dom.ErrInvalidArg
	}
	h.target = append(h.target, from.Version)
	return nil
}

func diffObjectID() entity.VersionedObjectID {
	policy := entity.NewBucketReplicationPolicy(diffUser, diffSource, diffOrigin, diffTarget, diffBackup)
	return entity.NewVersionedObjectID(entity.UniversalFromBucketReplication(policy), diffOrigin, diffKey)
}

func diffReports() (entity.DiffID, entity.DiffID) {
	main := entity.NewDiffLocation(diffSource, diffOrigin)
	east := entity.NewDiffLocation(diffTarget, diffBackup)
	return entity.NewDiffID(main, east), entity.NewDiffID(main, east, entity.NewDiffLocation("west", "archive"))
}

type diffQueueHook struct {
	tasks.QueueService
	beforeEnqueue func()
}

func (q diffQueueHook) EnqueueTask(ctx context.Context, task any) error {
	q.beforeEnqueue()
	return q.QueueService.EnqueueTask(ctx, task)
}

func TestStartDiffExcludesPurgeUntilEnqueued(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	queue := tasks.NewQueueService(asynq.NewClientFromRedisClient(client), inspector)
	other := NewDiffSvc(client, nil, queue, nil, nil, store.NewDiffLocker(client, 0), nil)

	pair, triple := diffReports()
	original := entity.NewDiffSettings(diffUser, false, false, false)
	replacement := entity.NewDiffSettings(diffUser, false, true, true)

	var (
		purgeErr    error
		restartErr  error
		startErr    error
		neighborErr error
	)
	hook := diffQueueHook{
		QueueService: queue,
		beforeEnqueue: func() {
			purgeErr = other.DeleteDiff(ctx, pair)
			restartErr = other.RestartDiff(ctx, pair)
			startErr = other.StartDiff(ctx, pair, replacement)
			neighborErr = other.StartDiff(ctx, triple, original)
		},
	}
	first := NewDiffSvc(client, nil, hook, nil, nil, store.NewDiffLocker(client, 0), nil)

	t.Log("issuing competing commands between registration and the first enqueue")
	r.NoError(first.StartDiff(ctx, pair, original))
	var contention *dom.ErrRateLimitExceeded
	r.ErrorAs(purgeErr, &contention, "purge")
	r.ErrorAs(restartErr, &contention, "recheck")
	r.ErrorAs(startErr, &contention, "duplicate start")
	status, err := other.GetDiffStatus(ctx, pair)
	r.NoError(err)
	r.Equal(original, status.Check.Settings)

	r.NoError(neighborErr)
	status, err = other.GetDiffStatus(ctx, triple)
	r.NoError(err)
	r.Equal(original, status.Check.Settings)

	t.Log("purging the submitted check and rechecking its replacement")
	r.NoError(other.DeleteDiff(ctx, pair))
	r.NoError(other.StartDiff(ctx, pair, replacement))
	r.NoError(other.RestartDiff(ctx, pair))
	status, err = other.GetDiffStatus(ctx, pair)
	r.NoError(err)
	r.Equal(replacement, status.Check.Settings)
}

type diffStatusQueues struct {
	tasks.QueueService
	stats map[string]*tasks.QueueStats
}

func (q diffStatusQueues) Stats(_ context.Context, queue string) (*tasks.QueueStats, error) {
	stats, ok := q.stats[queue]
	if !ok {
		return nil, dom.ErrNotFound
	}
	return stats, nil
}

func TestGetDiffStatusDuringRetries(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	queues := diffStatusQueues{stats: make(map[string]*tasks.QueueStats)}
	svc := NewDiffSvc(client, nil, queues, nil, nil, nil, nil)
	pair, _ := diffReports()
	r.NoError(svc.settingsStore.Set(ctx, pair, entity.NewDiffSettings(diffUser, false, false, false)))

	requireStatus := func(check entity.DiffQueueStatus, fix *entity.DiffQueueStatus) {
		t.Helper()
		status, err := svc.GetDiffStatus(ctx, pair)
		r.NoError(err)
		r.Equal(check, status.Check.Queue)
		r.False(status.Check.Consistent)
		r.Equal(fix, status.FixQueue)
	}

	t.Log("the root task was archived on its first attempt")
	checkQueue := tasks.DiffQueue(pair)
	queues.stats[checkQueue] = &tasks.QueueStats{
		ProcessedTotal: 1,
		FailedTotal:    1,
		Unprocessed:    1,
		Archived:       1,
	}
	requireStatus(entity.DiffQueueStatus{
		Queued:    1,
		Failed:    1,
		Attempted: 1,
	}, nil)

	t.Log("on recheck the source listing succeeds and the destination listing fails twice")
	source := entity.NewDiffLocation(diffSource, diffOrigin)
	row := entity.NewEtagDiffSetID(pair, diffKey, diffPhotoSize, "source-etag")
	r.NoError(svc.setStore.Add(ctx, row, entity.NewDiffSetEntry(source, false), uint8(len(pair.Locations))))

	queues.stats[checkQueue] = &tasks.QueueStats{
		ProcessedTotal: 3,
		FailedTotal:    1,
		Unprocessed:    1,
	}
	waiting := entity.DiffQueueStatus{
		Queued:    3,
		Completed: 2,
		Attempted: 1,
	}
	requireStatus(waiting, nil)

	queues.stats[checkQueue].ProcessedTotal++
	queues.stats[checkQueue].FailedTotal++
	waiting.Attempted = 2
	requireStatus(waiting, nil)

	t.Log("the destination listing succeeds on the second retry")
	queues.stats[checkQueue].ProcessedTotal++
	queues.stats[checkQueue].Unprocessed = 0
	ready := entity.DiffQueueStatus{
		Queued:    3,
		Completed: 3,
		Attempted: 2,
		Ready:     true,
	}
	requireStatus(ready, nil)

	t.Log("a copy waits for a retry and then succeeds")
	fixQueue := tasks.DiffFixQueue(pair)
	queues.stats[fixQueue] = &tasks.QueueStats{
		ProcessedTotal: 4,
		FailedTotal:    1,
		Unprocessed:    1,
	}
	requireStatus(ready, &entity.DiffQueueStatus{
		Queued:    4,
		Completed: 3,
		Attempted: 1,
	})

	queues.stats[fixQueue].ProcessedTotal++
	queues.stats[fixQueue].Unprocessed = 0
	requireStatus(ready, &entity.DiffQueueStatus{
		Queued:    4,
		Completed: 4,
		Attempted: 1,
		Ready:     true,
	})

	t.Log("a separate repair has two archived copies and one pending copy")
	queues.stats[fixQueue] = &tasks.QueueStats{
		ProcessedTotal: 55,
		FailedTotal:    52,
		Unprocessed:    3,
		Archived:       2,
	}
	requireStatus(ready, &entity.DiffQueueStatus{
		Queued:    6,
		Completed: 3,
		Failed:    2,
		Attempted: 52,
	})
}

type versionCopyWorkers struct {
	diff      *DiffCtrl
	migration *svc
	inspector *asynq.Inspector
	history   *diffVersionHistory
}

func newVersionCopyWorkers(t *testing.T) *versionCopyWorkers {
	t.Helper()
	client := testutil.SetupRedis(t)
	inspector := asynq.NewInspectorFromRedisClient(client)
	queue := tasks.NewQueueService(asynq.NewClientFromRedisClient(client), inspector)
	history := &diffVersionHistory{}
	locker := store.NewObjectLocker(client, 0)
	limit := ratelimit.New(client, nil)

	migration := &svc{
		queueSvc:     queue,
		versionedSvc: NewVersionedMigrationSvc(history, store.NewObjectVersionInfoStore(client), locker),
		limit:        limit,
	}
	diff := NewDiffSvc(client, nil, queue, history, locker, store.NewDiffLocker(client, 0), limit)

	return &versionCopyWorkers{
		diff:      NewDiffCtrl(diff, nil, nil),
		migration: migration,
		inspector: inspector,
		history:   history,
	}
}

func repairListing(t *testing.T, report entity.DiffID) *asynq.Task {
	t.Helper()
	r := require.New(t)
	data, err := json.Marshal(tasks.DiffFixS3ListVersionsPayload{
		DiffID:           report,
		User:             diffUser,
		SourceIndex:      1,
		DestinationIndex: 0,
		Object:           diffKey,
	})
	r.NoError(err)
	return asynq.NewTask(tasks.TypeDiffFixS3ListVersions, data)
}

func migrationListing(t *testing.T) *asynq.Task {
	t.Helper()
	r := require.New(t)
	p := tasks.ListObjectVersionsPayload{
		Bucket: diffOrigin,
		Prefix: diffKey,
	}
	p.SetReplicationID(diffObjectID().ReplicationID, 1)
	data, err := json.Marshal(p)
	r.NoError(err)
	return asynq.NewTask(tasks.TypeMigrateObjectListVersions, data)
}

func (w *versionCopyWorkers) pending(t *testing.T, queue string) *asynq.Task {
	t.Helper()
	r := require.New(t)

	pending, err := w.inspector.ListPendingTasks(queue)
	r.NoError(err)
	r.Len(pending, 1)

	task := pending[0]
	if queue == diffMigrationQueue {
		r.Equal(tasks.TypeMigrateVersionedObject, task.Type)
		r.Equal("mgr:cov:admin:main:east:origin:backup:origin:photo.jpg", task.ID)
		r.JSONEq(string(migrationListing(t).Payload()), string(task.Payload))
	} else {
		r.Equal(tasks.TypeDiffFixS3CopyVersions, task.Type)
	}
	return asynq.NewTask(task.Type, task.Payload)
}

func (w *versionCopyWorkers) copyAndCheck(t *testing.T, task *asynq.Task) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	if task.Type() == tasks.TypeMigrateVersionedObject {
		r.NoError(w.migration.HandleVersionedObjectMigration(ctx, task))
	} else {
		r.NoError(w.diff.HandleDiffFixS3CopyVersions(ctx, task))
	}
	r.Equal([]string{
		"v1",
		"v2",
	}, w.history.target)
	r.Zero(w.history.clears)
}

type copyOrder struct {
	name      string
	migration bool
	pairFirst bool
}

func TestDiffFixVersionCopiesPreserveHistory(t *testing.T) {
	pair, triple := diffReports()
	tests := []copyOrder{
		{
			name:      "two repairs, smaller report first",
			pairFirst: true,
		},
		{name: "two repairs, larger report first"},
		{
			name:      "repair before migration",
			migration: true,
			pairFirst: true,
		},
		{
			name:      "migration before repair",
			migration: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			w := newVersionCopyWorkers(t)
			w.history.source = []entity.ObjectVersionInfo{
				{Version: "v2"},
				{Version: "v1"},
			}

			t.Log("listing the object for both jobs before either copy runs")
			r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, repairListing(t, pair)))
			first := w.pending(t, tasks.DiffFixQueue(pair))

			other := tasks.DiffFixQueue(triple)
			if tt.migration {
				r.NoError(w.migration.HandleObjectVersionList(ctx, migrationListing(t)))
				other = diffMigrationQueue
			} else {
				r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, repairListing(t, triple)))
			}
			second := w.pending(t, other)
			secondReport := triple
			if !tt.pairFirst {
				first, second = second, first
				secondReport = pair
			}

			t.Log("the first completion must leave the other job's input intact")
			w.copyAndCheck(t, first)

			var remaining []entity.ObjectVersionInfo
			var err error
			if second.Type() == tasks.TypeMigrateVersionedObject {
				remaining, err = w.migration.versionedSvc.objectVersionInfoStore.GetAll(ctx, diffObjectID())
			} else {
				id := entity.NewDiffFixVersionID(secondReport, diffObjectID())
				remaining, err = w.diff.diffSvc.fixVersionsStore.GetAll(ctx, id)
			}
			r.NoError(err)
			r.Equal([]entity.ObjectVersionInfo{
				{Version: "v1"},
				{Version: "v2"},
			}, remaining)

			w.copyAndCheck(t, second)

			t.Log("both jobs must release their lists even when the destination is already current")
			repairs, err := w.diff.diffSvc.fixVersionsStore.GetAllIDs(ctx)
			r.NoError(err)
			r.Empty(repairs)
			migrations, err := w.migration.versionedSvc.objectVersionInfoStore.GetAllIDs(ctx)
			r.NoError(err)
			r.Empty(migrations)
		})
	}
}

func TestDiffFixVersionListingSurvivesMigrationCompletion(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	w := newVersionCopyWorkers(t)
	pair, _ := diffReports()
	w.history.source = []entity.ObjectVersionInfo{{Version: "v1"}}
	r.NoError(w.migration.HandleObjectVersionList(ctx, migrationListing(t)))

	t.Log("relisting after the migration has read its page")
	listing := repairListing(t, pair)
	w.history.beforeCopy = func() error {
		w.history.source = []entity.ObjectVersionInfo{
			{Version: "v2"},
			{Version: "v1"},
		}
		return w.diff.HandleDiffFixS3ListVersions(ctx, listing)
	}
	r.NoError(w.migration.HandleVersionedObjectMigration(ctx, w.pending(t, diffMigrationQueue)))
	r.Equal([]string{"v1"}, w.history.target)

	task := w.pending(t, tasks.DiffFixQueue(pair))
	r.JSONEq(expectedVersionCopy, string(task.Payload()))

	r.NoError(w.diff.HandleDiffFixS3CopyVersions(ctx, task))
	r.Equal([]string{
		"v1",
		"v2",
	}, w.history.target)
	r.Zero(w.history.clears)
}

func TestDiffFixVersionCopyKeepsReport(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	w := newVersionCopyWorkers(t)
	pair, triple := diffReports()
	w.history.source = []entity.ObjectVersionInfo{{Version: "pair"}}
	r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, repairListing(t, pair)))

	t.Log("relisting the larger report while both copies are pending")
	listing := repairListing(t, triple)
	w.history.source = []entity.ObjectVersionInfo{{Version: "obsolete"}}
	r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, listing))
	w.history.source = []entity.ObjectVersionInfo{{Version: "replacement"}}
	r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, listing))

	task := w.pending(t, tasks.DiffFixQueue(triple))
	r.JSONEq(string(listing.Payload()), string(task.Payload()))
	r.NoError(w.diff.HandleDiffFixS3CopyVersions(ctx, task))
	r.Equal([]string{"replacement"}, w.history.target)

	id := entity.NewDiffFixVersionID(pair, diffObjectID())
	remaining, err := w.diff.diffSvc.fixVersionsStore.GetAll(ctx, id)
	r.NoError(err)
	r.Equal([]entity.ObjectVersionInfo{{Version: "pair"}}, remaining)
}

func TestDiffFixVersionCopyRetry(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	w := newVersionCopyWorkers(t)
	pair, _ := diffReports()
	want := make([]string, CMaxBufferedMoveObjectVersions+2)
	w.history.source = make([]entity.ObjectVersionInfo, len(want))
	for i := range want {
		want[i] = strconv.Itoa(i + 1)
		w.history.source[len(want)-1-i].Version = want[i]
	}
	listing := repairListing(t, pair)
	r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, listing))

	t.Log("a failed relist must leave the pending versions intact")
	w.history.listErr = dom.ErrInternal
	r.ErrorIs(w.diff.HandleDiffFixS3ListVersions(ctx, listing), dom.ErrInternal)
	task := w.pending(t, tasks.DiffFixQueue(pair))

	t.Log("retrying from the first version of the second page")
	w.history.failVersion = want[CMaxBufferedMoveObjectVersions]
	err := w.diff.HandleDiffFixS3CopyVersions(ctx, task)
	r.ErrorIs(err, dom.ErrInternal)
	r.NotErrorIs(err, asynq.SkipRetry)
	r.Equal(want[:CMaxBufferedMoveObjectVersions], w.history.target)

	w.history.failVersion = ""
	r.NoError(w.diff.HandleDiffFixS3CopyVersions(ctx, task))
	r.Equal(want, w.history.target)

	t.Log("redelivering the completed copy after cleanup")
	ids, err := w.diff.diffSvc.fixVersionsStore.GetAllIDs(ctx)
	r.NoError(err)
	r.Empty(ids)
	r.NoError(w.diff.HandleDiffFixS3CopyVersions(ctx, task))
	r.Equal(want, w.history.target)
	r.Zero(w.history.clears)
}

type versionRemovalClient struct {
	objstore.Clients
	objstore.Common
	versions      []objstore.NameAndVersion
	listings      int
	failOnListing int
	removals      [][]objstore.NameAndVersion
}

func (c *versionRemovalClient) AsCommon(context.Context, string, string) (objstore.Common, error) {
	return c, nil
}

func (c *versionRemovalClient) ObjectVersions(_ context.Context, _, name string) iter.Seq2[objstore.CommonObjectInfo, error] {
	return func(yield func(objstore.CommonObjectInfo, error) bool) {
		c.listings++
		for _, version := range c.versions {
			if version.Name != name {
				continue
			}
			info := objstore.CommonObjectInfo{
				Key:       name,
				VersionID: version.Version,
			}
			if !yield(info, nil) {
				return
			}
			if c.listings == c.failOnListing {
				yield(objstore.CommonObjectInfo{}, io.ErrUnexpectedEOF)
				return
			}
		}
	}
}

func (c *versionRemovalClient) RemoveVersionedObjects(_ context.Context, _ string, versions []objstore.NameAndVersion) []error {
	c.removals = append(c.removals, slices.Clone(versions))
	return nil
}

func TestVersionRemovalRequiresCompleteListing(t *testing.T) {
	photo := []objstore.NameAndVersion{
		{
			Name:    diffKey,
			Version: "photo-v2",
		},
		{
			Name:    diffKey,
			Version: "photo-v1",
		},
	}
	t.Run("migration", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		client := &versionRemovalClient{
			versions:      photo,
			failOnListing: 1,
		}
		copier := copy.NewS3CopySvc(0, nil, client, nil, nil, "")
		to := copy.NewFile(diffTarget, diffBackup, diffKey)

		r.ErrorIs(copier.ClearDestination(ctx, diffUser, to, true), io.ErrUnexpectedEOF)
		r.Empty(client.removals)

		r.NoError(copier.ClearDestination(ctx, diffUser, to, true))
		r.Len(client.removals, 1)
		r.ElementsMatch(photo, client.removals[0])
	})

	t.Run("repair", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		notes := []objstore.NameAndVersion{
			{
				Name:    diffNotesKey,
				Version: "notes-v2",
			},
			{
				Name:    diffNotesKey,
				Version: "notes-v1",
			},
		}
		client := &versionRemovalClient{
			versions:      slices.Concat(photo, notes),
			failOnListing: 2,
		}
		svc := NewDiffSvc(testutil.SetupRedis(t), client, nil, nil, nil, nil, nil)
		pair, _ := diffReports()
		fix := entity.NewDiffFixID(pair, entity.NewDiffLocation(diffTarget, diffBackup))
		_, err := svc.fixRemoveSetStore.Add(ctx, fix, diffKey, diffNotesKey)
		r.NoError(err)

		r.ErrorIs(svc.RemoveDiffObjects(ctx, fix, diffUser, true), io.ErrUnexpectedEOF)
		r.Empty(client.removals)

		r.NoError(svc.RemoveDiffObjects(ctx, fix, diffUser, true))
		r.Len(client.removals, 1)
		r.ElementsMatch(client.versions, client.removals[0])
	})
}

func TestDiffFixVersionListsOnRestart(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	w := newVersionCopyWorkers(t)
	svc := w.diff.diffSvc
	pair, triple := diffReports()
	r.NoError(svc.StartDiff(ctx, pair, entity.NewDiffSettings(diffUser, true, false, false)))
	w.history.source = []entity.ObjectVersionInfo{{Version: "v1"}}
	r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, repairListing(t, pair)))
	r.NoError(w.diff.HandleDiffFixS3ListVersions(ctx, repairListing(t, triple)))
	r.NoError(w.migration.HandleObjectVersionList(ctx, migrationListing(t)))

	ids, err := svc.fixVersionsStore.GetAllIDs(ctx)
	r.NoError(err)
	r.Len(ids, 2)

	r.NoError(svc.RestartDiff(ctx, pair))
	ids, err = svc.fixVersionsStore.GetAllIDs(ctx)
	r.NoError(err)
	r.Equal([]entity.DiffFixVersionID{entity.NewDiffFixVersionID(triple, diffObjectID())}, ids)
	got, err := w.migration.versionedSvc.objectVersionInfoStore.GetAll(ctx, diffObjectID())
	r.NoError(err)
	r.Equal(w.history.source, got)
}

func TestDiffRejectsMalformedComparisonEntry(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	svc := NewDiffSvc(client, nil, nil, nil, nil, nil, nil)

	pair, _ := diffReports()
	source := entity.NewDiffLocation(diffSource, diffOrigin)
	target := entity.NewDiffLocation(diffTarget, diffBackup)
	locationCount := uint8(len(pair.Locations))

	sourceRow := entity.NewEtagDiffSetID(pair, diffKey, diffPhotoSize, "source-etag")
	targetRow := entity.NewEtagDiffSetID(pair, diffKey, diffPhotoSize, "target-etag")
	r.NoError(svc.setStore.Add(ctx, sourceRow, entity.NewDiffSetEntry(source, false), locationCount))
	r.NoError(svc.setStore.Add(ctx, targetRow, entity.NewDiffSetEntry(target, false), locationCount))

	key, err := svc.setStore.MakeKey(sourceRow)
	r.NoError(err)
	r.NoError(client.SAdd(ctx, key, "incomplete").Err())

	t.Run("report", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		page, err := svc.GetDiffReportEntries(ctx, pair, 0, diffReportPageSize)
		for err == nil && page.Cursor != 0 {
			page, err = svc.GetDiffReportEntries(ctx, pair, page.Cursor, diffReportPageSize)
		}

		var syntaxErr *json.SyntaxError
		r.ErrorAs(err, &syntaxErr)
		r.Zero(page)
	})

	t.Run("collection", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		fix := entity.NewDiffFixID(pair, target)

		err := svc.CollectObjectsToFix(ctx, fix, source, false)
		var syntaxErr *json.SyntaxError
		r.ErrorAs(err, &syntaxErr)

		removals, err := svc.fixRemoveSetStore.Get(ctx, fix)
		r.NoError(err)
		r.Empty(removals)

		copies, err := svc.fixCopySetStore.Get(ctx, fix)
		r.NoError(err)
		r.Empty(copies)
	})
}

func TestDiffFixVersionListingRejectsInvalidIndexes(t *testing.T) {
	r := require.New(t)
	ctrl := DiffCtrl{}
	for _, data := range []string{
		missingCopySource,
		missingCopyDestination,
		invalidCopyDestination,
		`{"Locations":[{"Storage":"main","Bucket":"origin"}],"User":"admin","SourceIndex":0,"DestinationIndex":0,"Object":"photo.jpg"}`,
	} {
		err := ctrl.HandleDiffFixS3ListVersions(t.Context(), asynq.NewTask(tasks.TypeDiffFixS3ListVersions, []byte(data)))
		r.ErrorIs(err, dom.ErrInvalidArg)
		r.ErrorIs(err, asynq.SkipRetry)
	}
}

func TestDiffFixCopyUsesReportLocations(t *testing.T) {
	r := require.New(t)
	policy := entity.NewBucketReplicationPolicy(diffUser, "main", "origin:a", "main", "backup:b")
	data, err := json.Marshal(tasks.DiffFixCopyPayload{
		DiffID: entity.NewDiffID(
			entity.NewDiffLocation("main", "backup:b"),
			entity.NewDiffLocation("main", "origin:a"),
		),
		User:             diffUser,
		SourceIndex:      1,
		DestinationIndex: 0,
		Object:           diffKey,
	})
	r.NoError(err)

	var copied []string
	provider := func(name string) ObjectCopyFunc {
		return func(_ context.Context, id entity.UniversalReplicationID, object dom.Object) error {
			r.Equal(entity.UniversalFromBucketReplication(policy), id)
			r.Equal(dom.Object{
				Bucket: "origin:a",
				Name:   diffKey,
			}, object)
			copied = append(copied, name)
			return nil
		}
	}
	ctrl := DiffCtrl{
		copyS3:    provider("S3"),
		copySwift: provider("Swift"),
	}

	s3 := asynq.NewTask(tasks.TypeDiffFixCopyS3, data)
	swift := asynq.NewTask(tasks.TypeDiffFixCopySwift, data)
	r.NoError(ctrl.HandleDiffFixS3Copy(t.Context(), s3))
	r.NoError(ctrl.HandleDiffFixSwiftCopy(t.Context(), swift))
	r.Equal([]string{
		"S3",
		"Swift",
	}, copied)
}
