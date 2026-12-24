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

package migration

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func TestBackup_WrongStates(t *testing.T) {
	const (
		stuck     = "stuck"
		stuckRead = "stuck-read"
		broken    = "broken"
	)
	ctx := t.Context()
	release := make(chan struct{})
	var rejectBroken atomic.Bool
	conf := confWithMaxRetry(t)
	e := app.SetupEmbedded(t, conf, proxyConf, app.WithStorageMiddleware("f1", func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch {
			case req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/"+stuck),
				req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/"+stuckRead):
				select {
				case <-release:
				case <-req.Context().Done():
				}
			case rejectBroken.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/"+broken):
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, req)
		})
	}))
	t.Cleanup(func() { close(release) })
	insp := asynq.NewInspector(util.NewRedisAsynq(conf.Redis, conf.Redis.QueueDB))
	t.Cleanup(func() { require.NoError(t, insp.Close()) })

	restore := func(id *pb.ReplicationID, force bool) error {
		_, err := e.PolicyClient.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id, Force: force})
		return err
	}
	pause := func(id *pb.ReplicationID) error {
		_, err := e.PolicyClient.PauseReplication(ctx, id)
		return err
	}
	backup := func(t *testing.T, id *pb.ReplicationID) {
		t.Helper()
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id, Mode: pb.ReplicationMode_MODE_BACKUP})
		require.NoError(t, err)
		waitInitDone(t, e, id)
	}
	startRestore := func(t *testing.T, id *pb.ReplicationID) *pb.Replication {
		t.Helper()
		require.NoError(t, restore(id, false))
		return waitInitDone(t, e, id)
	}
	operations := []struct {
		name string
		call func(id *pb.ReplicationID) error
	}{
		{"pause", pause},
		{"restart", func(id *pb.ReplicationID) error { _, err := e.PolicyClient.RestartReplication(ctx, id); return err }},
		{"restore", func(id *pb.ReplicationID) error { return restore(id, false) }},
		{"restore with force", func(id *pb.ReplicationID) error { return restore(id, true) }},
		{"resume", func(id *pb.ReplicationID) error {
			_, err := e.PolicyClient.ResumeReplication(ctx, id)
			return err
		}},
		{"end restore", func(id *pb.ReplicationID) error {
			_, err := e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
			return err
		}},
		{"end restore with force", func(id *pb.ReplicationID) error {
			_, err := e.PolicyClient.EndRestore(ctx, &pb.EndRestoreRequest{Id: id, Force: true})
			return err
		}},
		{"switch", func(id *pb.ReplicationID) error {
			_, err := e.PolicyClient.SwitchWithDowntime(ctx, &pb.SwitchDowntimeRequest{ReplicationId: id})
			return err
		}},
		{"switch without downtime", func(id *pb.ReplicationID) error {
			_, err := e.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{ReplicationId: id})
			return err
		}},
		{"same options", func(id *pb.ReplicationID) error {
			_, err := e.PolicyClient.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: id})
			return err
		}},
	}
	const (
		allowed    = "changes the replication, so it is not called"
		noEffect   = ""
		unfinished = "InvalidArg: cannot restore: the replication has unfinished tasks (listing: 0, objects: 0, events: 1), wait for them or use force to delete them"
	)
	paused := func(action string) string {
		return "InvalidArg: cannot " + action + ": the replication is paused, resume it first"
	}
	const (
		restoring      = "InvalidArg: cannot restore: the replication is already in restore mode, use restart to run the restore again"
		notRestoring   = "InvalidArg: cannot end restore: the replication is not in restore mode"
		runningRestore = "running restore"
		noBackup       = `InvalidArg: cannot restore: no backup found on storage "f1" in bucket "%[1]s": worker.backupPrefix is ".chorus/" and must be the same as when the backup was made`
		pausedRestart  = "InvalidArg: paused replication cannot be restarted, resume it first"
	)
	for _, tt := range []struct {
		name  string
		setup func(t *testing.T, id *pb.ReplicationID)
		// want has the error of each operation. The others are in the common errors below.
		want map[string]string
	}{
		{"backup", backup, map[string]string{
			"pause": allowed, "restart": allowed, "resume": noEffect,
			"restore": allowed, "restore with force": allowed,
		}},
		{"paused backup", func(t *testing.T, id *pb.ReplicationID) {
			backup(t, id)
			require.NoError(t, pause(id))
		}, map[string]string{
			"pause": noEffect, "restart": pausedRestart, "resume": allowed,
			"restore": paused("restore"), "restore with force": paused("restore"),
		}},
		{"backup with unfinished tasks", func(t *testing.T, id *pb.ReplicationID) {
			backup(t, id)
			putObj(t, e.ProxyClient, *id.FromBucket, stuck, stuck)
		}, map[string]string{
			"pause": allowed, "restart": allowed, "resume": noEffect,
			"restore": unfinished, "restore with force": allowed,
		}},
		{"deleted backup bucket", func(t *testing.T, id *pb.ReplicationID) {
			backup(t, id)
			removeBucketWithVersions(t, e.F1Client, *id.ToBucket)
		}, map[string]string{
			"pause": allowed, "restart": allowed, "resume": noEffect,
			"restore": noBackup, "restore with force": noBackup,
		}},
		{"restore", func(t *testing.T, id *pb.ReplicationID) {
			backup(t, id)
			startRestore(t, id)
		}, map[string]string{
			"pause": allowed, "restart": allowed, "resume": noEffect, "end restore": allowed, "end restore with force": allowed,
			"restore": restoring, "restore with force": restoring,
		}},
		{runningRestore, func(t *testing.T, id *pb.ReplicationID) {
			putObj(t, e.MainClient, *id.FromBucket, stuckRead, stuckRead)
			backup(t, id)
			require.NoError(t, e.MainClient.RemoveObject(ctx, *id.FromBucket, stuckRead, mclient.RemoveObjectOptions{}))
			require.NoError(t, restore(id, false))
			uid := entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
				User: id.User, FromStorage: id.FromStorage, FromBucket: *id.FromBucket, ToStorage: id.ToStorage, ToBucket: *id.ToBucket,
			})
			require.Eventually(t, func() bool {
				repl, err := e.PolicyClient.GetReplication(ctx, id)
				if err != nil || repl.InitObjListed != 2 || repl.InitObjDone != 1 {
					return false
				}
				// the bucket settings wait for the last object
				lists, err := insp.GetQueueInfo(tasks.InitMigrationListQueue(uid))
				return err == nil && lists.Size == 1
			}, e.WaitLong, e.RetryShort, "only one object must be left to restore")
		}, map[string]string{
			"pause": allowed, "restart": allowed, "resume": noEffect, "end restore with force": allowed,
			"end restore": "InvalidArg: cannot end restore: the replication has unfinished tasks (listing: 1, objects: 1, events: 0), wait for them or use force to delete them",
			"restore":     restoring, "restore with force": restoring,
		}},
		{"paused restore", func(t *testing.T, id *pb.ReplicationID) {
			backup(t, id)
			startRestore(t, id)
			require.NoError(t, pause(id))
		}, map[string]string{
			"pause": noEffect, "restart": pausedRestart, "resume": allowed,
			"end restore": paused("end restore"), "end restore with force": paused("end restore"),
			"restore": restoring, "restore with force": restoring,
		}},
		{"restore with failures", func(t *testing.T, id *pb.ReplicationID) {
			putObj(t, e.MainClient, *id.FromBucket, broken, broken)
			backup(t, id)
			require.NoError(t, e.MainClient.RemoveObject(ctx, *id.FromBucket, broken, mclient.RemoveObjectOptions{}))
			rejectBroken.Store(true)
			require.EqualValues(t, 1, startRestore(t, id).InitObjFailed)
		}, map[string]string{
			"pause": allowed, "restart": allowed, "resume": noEffect, "end restore with force": allowed,
			"end restore": "InvalidArg: cannot end restore: the restore has failures (objects: 1, buckets and listings: 0), use restart to run it again or force to accept them",
			"restore":     restoring, "restore with force": restoring,
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			bucket := "state-" + strings.ReplaceAll(tt.name, " ", "-")
			id := bucketReplID(bucket)
			r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
			putObj(t, e.MainClient, bucket, "obj", "obj")
			tt.setup(t, id)
			state := func() *pb.Replication {
				repl, err := e.PolicyClient.GetReplication(ctx, id)
				r.NoError(err)
				repl.EventLag = nil
				return repl
			}
			common := map[string]string{
				"switch":                  "InvalidArg: cannot create downtime switch: replication is a backup",
				"switch without downtime": "InvalidArg: cannot create zero downtime switch: replication is a backup",
				"same options":            noEffect,
				"end restore":             notRestoring,
				"end restore with force":  notRestoring,
			}
			if tt.name != runningRestore {
				// it is set some time after the end of the run
				waitInitDoneAt(t, e, id)
			}
			before := state()
			for _, op := range operations {
				want, ok := tt.want[op.name]
				if !ok {
					want, ok = common[op.name]
				}
				r.True(ok, "no expected result of %q", op.name)
				if want == allowed {
					continue
				}
				if strings.Contains(want, "%") {
					want = fmt.Sprintf(want, bucket)
				}
				err := op.call(id)
				if want == noEffect {
					r.NoError(err, op.name)
				} else {
					requireStatus(t, err, codes.InvalidArgument, want)
				}
				after := state()
				r.True(proto.Equal(before, after), "%s must not change the replication:\n%s\n%s", op.name, before, after)
			}
		})
	}
}
