package migration

import (
	"bytes"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

func TestDeleteReplication_RedisFailure_ReplicationStaysUntilRemoved(t *testing.T) {
	uid := entity.UniversalFromUserReplication(entity.UserReplicationPolicy{User: user, FromStorage: "main", ToStorage: "f1"})
	copyQ := tasks.InitMigrationCopyQueue(uid)
	tests := []struct {
		// Redis fails all commands starting from the first one matching failFrom.
		failFrom func(cmd string, args []string) bool
		name     string
	}{
		{
			name: "queue stop",
			failFrom: func(cmd string, args []string) bool {
				return cmd == "SET" && args[0] == "asynq:{"+copyQ+"}:paused"
			},
		},
		{
			name: "queue purge",
			failFrom: func(cmd string, args []string) bool {
				// asynq queue removal script
				return (cmd == "EVALSHA" || cmd == "EVAL") && len(args) > 2 && args[1] == "10" && args[2] == "asynq:{"+copyQ+"}:pending"
			},
		},
		{
			name: "metadata cleanup",
			failFrom: func(cmd string, args []string) bool {
				// version metadata removal script
				return (cmd == "EVALSHA" || cmd == "EVAL") && len(args) > 2 && args[2] == "v:"+uid.AsString()+":*"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := app.SetupEmbedded(t, workerConf, proxyConf)
			if e.Redis == nil {
				t.Skip("requires miniredis")
			}
			insp := newInspector(t)
			ctx := t.Context()
			r := require.New(t)

			fillBucket(t, e.MainClient, "del-redis-fail-a", 300, 512)
			fillBucket(t, e.MainClient, "del-redis-fail-b", 300, 512)

			id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
			queues := tasks.AllReplicationQueues(uid)

			_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
			r.NoError(err)
			r.Eventually(func() bool {
				return queueState(t, insp, copyQ).pending > 0
			}, e.WaitLong, e.RetryShort, "copy queue must have pending tasks")
			obj := getTestObj("proxied", "del-redis-fail-a")
			_, err = e.ProxyClient.PutObject(ctx, obj.bucket, obj.name, bytes.NewReader(obj.data), int64(len(obj.data)), mclient.PutObjectOptions{})
			r.NoError(err)
			r.NotEmpty(versionKeys(e, uid), "proxied write must create version metadata")
			_, err = e.PolicyClient.PauseReplication(ctx, id)
			r.NoError(err)
			// tasks whose completion cannot be written to Redis stay active until their lease expires
			r.Eventually(func() bool {
				for _, q := range queues {
					if queueState(t, insp, q).active != 0 {
						return false
					}
				}
				return true
			}, e.WaitLong, e.RetryShort, "paused queues must have no active tasks")

			var failing atomic.Bool
			e.Redis.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
				if !failing.Load() && len(args) > 0 && tt.failFrom(strings.ToUpper(cmd), args) {
					failing.Store(true)
				}
				if failing.Load() {
					c.WriteError("LOADING Redis is loading the dataset in memory")
					return true
				}
				return false
			})
			_, err = e.PolicyClient.DeleteReplication(ctx, id)
			r.True(failing.Load(), "delete must reach the failing step")
			e.Redis.Server().SetPreHook(nil)
			// miniredis expires keys only on fast-forward: expire API locks left by the failed delete (safe while queues are paused)
			e.Redis.FastForward(time.Minute)

			r.Error(err, "delete must fail while Redis is failing")
			reps, err := e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
			r.NoError(err)
			r.Len(reps.Replications, 1, "replication must stay listed after failed delete")

			_, err = e.PolicyClient.DeleteReplication(ctx, id)
			r.NoError(err, "retried delete must succeed")
			reps, err = e.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
			r.NoError(err)
			r.Empty(reps.Replications)
			all, err := insp.Queues()
			r.NoError(err)
			for _, q := range queues {
				r.NotContains(all, q, "replication queue must be removed after delete")
			}
			r.Empty(versionKeys(e, uid), "version metadata must be removed after delete")
		})
	}
}

func versionKeys(e app.EmbeddedEnv, uid entity.UniversalReplicationID) []string {
	var keys []string
	for _, key := range e.Redis.DB(workerConf.Redis.MetaDB).Keys() {
		if strings.HasPrefix(key, "v:"+uid.AsString()+":") {
			keys = append(keys, key)
		}
	}
	return keys
}
