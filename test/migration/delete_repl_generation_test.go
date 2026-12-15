package migration

import (
	"bytes"
	"testing"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const initialGenerationObjects = 10

// A proxy request that read the policy before delete can create a task after it; that task must not run.
func TestDeleteReplication_DropsTaskOfDeletedReplication(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)

	bucket := "del-stale-gen"
	fillBucket(t, e.MainClient, bucket, initialGenerationObjects, 64)
	id, uid := bucketReplicationIDs(bucket)

	configDB := util.NewRedis(workerConf.Redis, workerConf.Redis.ConfigDB)
	t.Cleanup(func() { r.NoError(configDB.Close()) })

	metaDB := util.NewRedis(workerConf.Redis, workerConf.Redis.MetaDB)
	t.Cleanup(func() { r.NoError(metaDB.Close()) })

	generations := store.NewReplicationGenerationStore(configDB)
	versionSvc := meta.NewVersionService(metaDB)
	queueSvc := tasks.NewQueueService(e.TaskClient, insp)

	putWithProxyTask := func(name string, generation int64) {
		t.Helper()
		data := []byte(name)
		_, err := e.MainClient.PutObject(ctx, bucket, name, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
		r.NoError(err)

		obj := dom.Object{
			Bucket: bucket,
			Name:   name,
		}
		_, err = versionSvc.IncrementObj(ctx, uid, obj, meta.Destination{
			Storage: app.EmbeddedMain,
			Bucket:  bucket,
		})
		r.NoError(err)

		task := tasks.ObjectSyncPayload{
			Object:  obj,
			ObjSize: int64(len(data)),
		}
		task.SetReplicationID(uid, generation)
		r.NoError(queueSvc.EnqueueTask(ctx, task))
	}

	_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		rep, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && rep.IsInitDone
	}, e.WaitLong, e.RetryShort)
	generation, err := generations.Get(ctx, uid)
	r.NoError(err)

	t.Log("confirm a task from this generation copies before deletion")
	putWithProxyTask("before-delete", generation)
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		check.Equal(initialGenerationObjects+1, countObjs(check, e.F1Client, bucket))
	}, e.WaitLong, e.RetryShort)

	_, err = e.PolicyClient.DeleteReplication(ctx, id)
	r.NoError(err)

	t.Log("let the queue drain after a late task from the deleted generation")
	putWithProxyTask("after-delete", generation)

	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		info, err := insp.GetQueueInfo(tasks.EventMigrationQueue(uid))
		check.NoError(err)
		check.Zero(info.Size, "a stale task must be dropped, including from the archive")
	}, e.WaitLong, e.RetryShort)

	r.Equal(initialGenerationObjects+1, countObjs(r, e.F1Client, bucket), "task of deleted replication must not be executed")

	t.Log("the new replication must pick up the previously skipped object")
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		rep, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && rep.IsInitDone
	}, e.WaitLong, e.RetryShort)
	r.Equal(initialGenerationObjects+2, countObjs(r, e.F1Client, bucket), "re-added replication must copy all objects")
}

type deletedReplicationCase struct {
	name string
	id   *pb.ReplicationID
	uid  entity.UniversalReplicationID
}

func TestDeleteReplication_MissingRemovesLeftoverQueues(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	insp := newInspector(t)
	queueSvc := tasks.NewQueueService(e.TaskClient, insp)

	bucket := "del-missing"
	bucketID, bucketUID := bucketReplicationIDs(bucket)
	userPolicy := entity.NewUserReplicationPolicy(user, app.EmbeddedMain, app.EmbeddedFirstFollower)
	tests := []deletedReplicationCase{
		{
			name: "user",
			id: &pb.ReplicationID{
				User:        userPolicy.User,
				FromStorage: userPolicy.FromStorage,
				ToStorage:   userPolicy.ToStorage,
			},
			uid: entity.UniversalFromUserReplication(userPolicy),
		},
		{
			name: "bucket",
			id:   bucketID,
			uid:  bucketUID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			t.Log("enqueue work on a stopped queue without a matching replication")
			queue := tasks.EventMigrationQueue(tt.uid)
			r.NoError(queueSvc.Stop(ctx, queue))
			task := tasks.ObjectSyncPayload{
				Object: dom.Object{
					Bucket: bucket,
					Name:   "obj",
				},
			}
			task.SetReplicationID(tt.uid, 0)
			r.NoError(queueSvc.EnqueueTask(ctx, task))

			_, err := insp.GetQueueInfo(queue)
			r.NoError(err)

			t.Log("delete the absent replication and confirm the leftover queue is gone")
			_, err = e.PolicyClient.DeleteReplication(ctx, tt.id)
			r.NoError(err)

			_, err = insp.GetQueueInfo(queue)
			r.ErrorIs(err, asynq.ErrQueueNotFound)
		})
	}
}
