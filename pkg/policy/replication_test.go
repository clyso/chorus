package policy

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

func Test_replicationName(t *testing.T) {
	r := require.New(t)
	r.Equal("user:main->follower", replicationName(testUserReplID))
	r.Equal("user:main:src->follower:dst", replicationName(entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("user", "main", "src", "follower", "dst"))))
}

func Test_AddUserReplicationPolicy(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage                     string
		routingBlock                    *entity.UniversalReplicationID
		userRepl                        *entity.UserReplicationPolicy
		userReplHasSwitch               bool
		bucketRepl                      *entity.BucketReplicationPolicy
		bucketReplHasSwitch             bool
		bucketReplHasZeroDowntimeSwitch bool
		bucketRoute                     *entity.BucketRoutingPolicyID
		bucketRouteToStorage            string
	}
	tests := []struct {
		name    string
		before  before
		policy  entity.UserReplicationPolicy
		wantErr error
	}{
		{
			name: "ok",
			before: before{
				mainStorage: "main",
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
		{
			name: "ok - same source but other destination",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower2",
			},
			wantErr: nil,
		},
		{
			name: "err: source not main",
			before: before{
				mainStorage: "main",
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "follower",
				ToStorage:   "main",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "err: user routing blocked",
			before: before{
				mainStorage: "main",
				routingBlock: uidPtr(entity.UniversalFromUserReplication(
					entity.UserReplicationPolicy{
						User:        "user",
						FromStorage: "main",
						ToStorage:   "follower",
					})),
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: dom.ErrRoutingBlock,
		},
		{
			name: "err: already exists",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: dom.ErrAlreadyExists,
		},
		{
			name: "err: bucket replication exists for user",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "any",
					ToBucket:    "any",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "err: bucket replication in zero-downtime switch for user",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "any",
					ToBucket:    "any",
				},
				bucketReplHasZeroDowntimeSwitch: true,
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower2",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "err: user bucket routed to other storage",
			before: before{
				mainStorage:          "main",
				bucketRoute:          &entity.BucketRoutingPolicyID{User: "user", Bucket: "any"},
				bucketRouteToStorage: "follower2",
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: user bucket routed to source storage",
			before: before{
				mainStorage:          "main",
				bucketRoute:          &entity.BucketRoutingPolicyID{User: "user", Bucket: "any"},
				bucketRouteToStorage: "main",
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
		{
			name: "ok: bucket routed to other storage for different user",
			before: before{
				mainStorage:          "main",
				bucketRoute:          &entity.BucketRoutingPolicyID{User: "user-2", Bucket: "any"},
				bucketRouteToStorage: "follower2",
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
		{
			name: "ok: bucket replication exists for different user",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "any",
					ToBucket:    "any",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
		{
			name: "ok: user replication exists for different user",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
		{
			name: "err: switch exists for user",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				},
				userReplHasSwitch: true,
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower2",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: switch exists for different user",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
				},
				userReplHasSwitch: true,
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower2",
			},
			wantErr: nil,
		},
		{
			name: "err: same from/to storage",
			before: before{
				mainStorage: "main",
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "main",
			},
			wantErr: dom.ErrInvalidArg,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := c.FlushAll(t.Context()).Err(); err != nil {
				t.Fatal(err)
			}
			qs := tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			r := require.New(t)
			svc := newTestService(t, c, &qs, tt.before.mainStorage, false)

			ctx := t.Context()

			if tt.before.routingBlock != nil {
				tx := svc.userReplicationPolicyStore.TxExecutor()
				svc.blockRouteInTx(ctx, tx, *tt.before.routingBlock)
				err := tx.Exec(ctx)
				r.NoError(err)
			}

			if tt.before.userRepl != nil {
				_, err := svc.AddUserReplicationPolicy(ctx, *tt.before.userRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.userReplHasSwitch {
					uid := entity.UniversalFromUserReplication(*tt.before.userRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, uid, nil)
					r.NoError(err)
				}
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.bucketReplHasSwitch {
					bid := entity.UniversalFromBucketReplication(*tt.before.bucketRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, bid, nil)
					r.NoError(err)
				}
				if tt.before.bucketReplHasZeroDowntimeSwitch {
					startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromBucketReplication(*tt.before.bucketRepl))
				}
			}

			if tt.before.bucketRoute != nil {
				err := svc.SetBucketRouting(ctx, *tt.before.bucketRoute, tt.before.bucketRouteToStorage)
				r.NoError(err)
			}

			_, err := svc.AddUserReplicationPolicy(ctx, tt.policy, entity.ReplicationOptions{})
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
				return
			}
			r.NoError(err)
			// check if added
			uid := entity.UniversalFromUserReplication(tt.policy)
			info, err := svc.GetReplicationPolicyInfoExtended(ctx, uid)
			r.NoError(err)
			r.WithinDuration(time.Now(), info.CreatedAt, time.Second)

			// list
			policies, err := svc.ListUserReplicationsInfo(ctx)
			r.NoError(err)
			infoFromList, ok := policies[tt.policy]
			r.True(ok)
			r.WithinDuration(info.CreatedAt, infoFromList.CreatedAt, time.Millisecond)
		})
	}
}

func Test_AddBucketReplicationPolicy(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage                   string
		routingBlock                  *entity.UniversalReplicationID
		userRepl                      *entity.UserReplicationPolicy
		userReplHasSwitch             bool
		bucketRepl                    *entity.BucketReplicationPolicy
		bucketReplHasSwitch           bool
		userReplHasZeroDowntimeSwitch bool
	}
	tests := []struct {
		name    string
		before  before
		policy  entity.BucketReplicationPolicy
		wantErr error
	}{
		{
			name: "ok",
			before: before{
				mainStorage: "main",
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "ok - same source but other destination",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower2",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "err: source not main",
			before: before{
				mainStorage: "main",
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "follower",
				ToStorage:   "main",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "err: user routing blocked",
			before: before{
				mainStorage: "main",
				routingBlock: uidPtr(entity.UniversalFromUserReplication(
					entity.UserReplicationPolicy{
						User:        "user",
						FromStorage: "main",
						ToStorage:   "follower",
					})),
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrRoutingBlock,
		},
		{
			name: "err: already exists",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrAlreadyExists,
		},
		{
			name: "err: user replication exists",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "err: user replication in zero-downtime switch",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				},
				userReplHasZeroDowntimeSwitch: true,
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "follower",
				ToStorage:   "follower2",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: user replication exists for different user",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "ok: bucket replication exists for different bucket",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket-2",
					ToBucket:    "bucket-2",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "ok: bucket replication exists for different to bucket",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket-2",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "ok: bucket replication exists for different user",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "err: switch exists for bucket",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				},
				bucketReplHasSwitch: true,
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower-2",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: switch exists for different bucket",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				},
				userReplHasSwitch: true,
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket-2",
				ToBucket:    "bucket-2",
			},
			wantErr: nil,
		},
		{
			name: "err: destination is already in use",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket-2",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket-3",
				ToBucket:    "bucket-2",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "err: same from/to storage",
			before: before{
				mainStorage: "main",
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "main",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: same from/to storage but different buckets",
			before: before{
				mainStorage: "main",
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "main",
				FromBucket:  "bucket",
				ToBucket:    "bucket-2",
			},
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := c.FlushAll(t.Context()).Err(); err != nil {
				t.Fatal(err)
			}
			qs := tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			r := require.New(t)
			svc := newTestService(t, c, &qs, tt.before.mainStorage, false)

			ctx := t.Context()

			if tt.before.routingBlock != nil {
				tx := svc.userReplicationPolicyStore.TxExecutor()
				svc.blockRouteInTx(ctx, tx, *tt.before.routingBlock)
				err := tx.Exec(ctx)
				r.NoError(err)
			}

			if tt.before.userRepl != nil {
				_, err := svc.AddUserReplicationPolicy(ctx, *tt.before.userRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.userReplHasSwitch {
					uid := entity.UniversalFromUserReplication(*tt.before.userRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, uid, nil)
					r.NoError(err)
				}
				if tt.before.userReplHasZeroDowntimeSwitch {
					startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromUserReplication(*tt.before.userRepl))
				}
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.bucketReplHasSwitch {
					bid := entity.UniversalFromBucketReplication(*tt.before.bucketRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, bid, nil)
					r.NoError(err)
				}
			}

			_, err := svc.AddBucketReplicationPolicy(ctx, tt.policy, entity.ReplicationOptions{AgentURL: tt.name, EventSource: dom.EventSourceS3Notification})
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
				return
			}
			r.NoError(err)
			// check if added
			uid := entity.UniversalFromBucketReplication(tt.policy)
			info, err := svc.GetReplicationPolicyInfoExtended(ctx, uid)
			r.NoError(err)
			r.WithinDuration(time.Now(), info.CreatedAt, time.Second)
			r.Equal(tt.name, info.AgentURL)
			r.Equal(string(dom.EventSourceS3Notification), info.EventSource)

			// list
			policies, err := svc.ListBucketReplicationsInfo(ctx, tt.policy.User)
			r.NoError(err)
			infoFromList, ok := policies[tt.policy]
			r.True(ok)
			r.WithinDuration(info.CreatedAt, infoFromList.CreatedAt, time.Millisecond)
			r.Equal(tt.name, infoFromList.AgentURL)
			r.Equal(string(dom.EventSourceS3Notification), infoFromList.EventSource)
			_, err = svc.ListBucketReplicationsInfo(ctx, tt.policy.User+"-qwerasdfasdf")
			r.ErrorIs(err, dom.ErrNotFound, "other user not affected")
			// custom bucket blocked
			if tt.policy.FromBucket != tt.policy.ToBucket {
				destPolicy := tt.policy
				destPolicy.FromBucket, destPolicy.ToBucket = destPolicy.ToBucket, destPolicy.FromBucket

				_, err = svc.getRoutingForReplication(ctx, entity.UniversalFromBucketReplication(destPolicy))
				r.ErrorIs(err, dom.ErrRoutingBlock, "custom bucket should be blocked")
			}
		})
	}
}

func Test_DeleteBucketReplicationPolicy(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage         string
		userRepl            *entity.UserReplicationPolicy
		userReplHasSwitch   bool
		bucketRepl          *entity.BucketReplicationPolicy
		bucketReplHasSwitch bool
	}
	tests := []struct {
		name    string
		before  before
		policy  entity.BucketReplicationPolicy
		wantErr error
		missing bool
	}{
		{
			name: "ok",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
		{
			name: "ok: not exists-different user",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user-2",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			missing: true,
		},
		{
			name: "ok: not exists-different from storage",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main-2",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			missing: true,
		},
		{
			name: "ok: not exists-different to storage",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower-2",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			missing: true,
		},
		{
			name: "ok: not exists-different from bucket",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket-2",
				ToBucket:    "bucket",
			},
			missing: true,
		},
		{
			name: "ok: not exists-different to bucket",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				}},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket-2",
			},
			missing: true,
		},
		{
			name: "err: has switch",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				},
				bucketReplHasSwitch: true,
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: user replication not affected",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
				},
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "bucket",
					ToBucket:    "bucket",
				},
			},
			policy: entity.BucketReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
				FromBucket:  "bucket",
				ToBucket:    "bucket",
			},
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := c.FlushAll(t.Context()).Err(); err != nil {
				t.Fatal(err)
			}
			qs := tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			r := require.New(t)
			svc := newTestService(t, c, &qs, tt.before.mainStorage, false)

			ctx := t.Context()

			if tt.before.userRepl != nil {
				_, err := svc.AddUserReplicationPolicy(ctx, *tt.before.userRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.userReplHasSwitch {
					uid := entity.UniversalFromUserReplication(*tt.before.userRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, uid, nil)
					r.NoError(err)
				}
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.bucketReplHasSwitch {
					bid := entity.UniversalFromBucketReplication(*tt.before.bucketRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, bid, nil)
					r.NoError(err)
				}
			}

			uid := entity.UniversalFromBucketReplication(tt.policy)
			if tt.missing {
				for _, q := range tasks.AllReplicationQueues(uid) {
					qs.Queues[q] = 1
				}
			}
			err := deleteBucketReplication(ctx, svc, tt.policy)
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
				return
			}
			r.NoError(err)
			if tt.missing {
				r.Empty(qs.Queues, "delete of missing replication removes its leftover queues")
				_, err = svc.GetReplicationPolicyInfoExtended(ctx, entity.UniversalFromBucketReplication(*tt.before.bucketRepl))
				r.NoError(err, "existing replication is not affected")
				return
			}

			// check if deleted
			_, err = svc.GetReplicationPolicyInfoExtended(ctx, uid)
			r.ErrorIs(err, dom.ErrNotFound)

			if tt.before.userRepl != nil {
				// user replication should not be affected
				_, err = svc.GetReplicationPolicyInfoExtended(ctx, entity.UniversalFromUserReplication(*tt.before.userRepl))
				r.NoError(err)
			}
			// can recreate
			_, err = svc.AddBucketReplicationPolicy(ctx, tt.policy, entity.ReplicationOptions{})
			r.NoError(err)
			// check if added
			uid = entity.UniversalFromBucketReplication(tt.policy)
			_, err = svc.GetReplicationPolicyInfoExtended(ctx, uid)
			r.NoError(err)
		})
	}
}

func Test_DeleteUserReplicationPolicy(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage         string
		userRepl            *entity.UserReplicationPolicy
		userReplHasSwitch   bool
		bucketRepl          *entity.BucketReplicationPolicy
		bucketReplHasSwitch bool
	}
	tests := []struct {
		name    string
		before  before
		policy  entity.UserReplicationPolicy
		wantErr error
		missing bool
	}{
		{
			name: "ok",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
		{
			name: "ok: not exists-different user",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user-2",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			missing: true,
		},
		{
			name: "ok: not exists-different from storage",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main-2",
				ToStorage:   "follower",
			},
			missing: true,
		},
		{
			name: "ok: not exists-different to storage",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				}},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower-2",
			},
			missing: true,
		},
		{
			name: "err: has switch",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				},
				userReplHasSwitch: true,
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "ok: user replication not affected",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user-2",
					FromStorage: "main",
					ToStorage:   "follower",
					FromBucket:  "any",
					ToBucket:    "any",
				},
				userRepl: &entity.UserReplicationPolicy{
					User:        "user",
					FromStorage: "main",
					ToStorage:   "follower",
				},
			},
			policy: entity.UserReplicationPolicy{
				User:        "user",
				FromStorage: "main",
				ToStorage:   "follower",
			},
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := c.FlushAll(t.Context()).Err(); err != nil {
				t.Fatal(err)
			}
			qs := tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			r := require.New(t)
			svc := newTestService(t, c, &qs, tt.before.mainStorage, false)

			ctx := t.Context()

			if tt.before.userRepl != nil {
				_, err := svc.AddUserReplicationPolicy(ctx, *tt.before.userRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.userReplHasSwitch {
					uid := entity.UniversalFromUserReplication(*tt.before.userRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, uid, nil)
					r.NoError(err)
				}
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
				if tt.before.bucketReplHasSwitch {
					bid := entity.UniversalFromBucketReplication(*tt.before.bucketRepl)
					err = svc.SetDowntimeReplicationSwitch(ctx, bid, nil)
					r.NoError(err)
				}
			}

			uid := entity.UniversalFromUserReplication(tt.policy)
			if tt.missing {
				for _, q := range tasks.AllReplicationQueues(uid) {
					qs.Queues[q] = 1
				}
			}
			err := deleteUserReplication(ctx, svc, tt.policy)
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
				return
			}
			r.NoError(err)
			if tt.missing {
				r.Empty(qs.Queues, "delete of missing replication removes its leftover queues")
				_, err = svc.GetReplicationPolicyInfoExtended(ctx, entity.UniversalFromUserReplication(*tt.before.userRepl))
				r.NoError(err, "existing replication is not affected")
				return
			}

			// check if deleted
			_, err = svc.GetReplicationPolicyInfoExtended(ctx, uid)
			r.ErrorIs(err, dom.ErrNotFound)

			if tt.before.bucketRepl != nil {
				// user replication should not be affected
				_, err = svc.GetReplicationPolicyInfoExtended(ctx, entity.UniversalFromBucketReplication(*tt.before.bucketRepl))
				r.NoError(err)
			}
			// can recreate
			_, err = svc.AddUserReplicationPolicy(ctx, tt.policy, entity.ReplicationOptions{})
			r.NoError(err)
			// check if added
			uid = entity.UniversalFromUserReplication(tt.policy)
			_, err = svc.GetReplicationPolicyInfoExtended(ctx, uid)
			r.NoError(err)
		})
	}
}

func uidPtr(u entity.UniversalReplicationID) *entity.UniversalReplicationID {
	return &u
}

func Test_ReplicationGeneration(t *testing.T) {
	c := testutil.SetupRedis(t)
	userPolicy := entity.UserReplicationPolicy{
		User:        "user",
		FromStorage: "main",
		ToStorage:   "follower",
	}
	bucketPolicy := entity.BucketReplicationPolicy{
		User:        "user",
		FromStorage: "main",
		ToStorage:   "follower",
		FromBucket:  "bucket",
		ToBucket:    "bucket",
	}
	tests := []struct {
		name    string
		id      entity.UniversalReplicationID
		otherID entity.UniversalReplicationID
		add     func(svc *policySvc) (int64, error)
		delete  func(svc *policySvc) error
	}{
		{
			name: "user replication",
			add: func(svc *policySvc) (int64, error) {
				return svc.AddUserReplicationPolicy(t.Context(), userPolicy, entity.ReplicationOptions{})
			},
			delete: func(svc *policySvc) error {
				return deleteUserReplication(t.Context(), svc, userPolicy)
			},
			id:      entity.UniversalFromUserReplication(userPolicy),
			otherID: entity.UniversalFromBucketReplication(bucketPolicy),
		},
		{
			name: "bucket replication",
			add: func(svc *policySvc) (int64, error) {
				return svc.AddBucketReplicationPolicy(t.Context(), bucketPolicy, entity.ReplicationOptions{})
			},
			delete: func(svc *policySvc) error {
				return deleteBucketReplication(t.Context(), svc, bucketPolicy)
			},
			id:      entity.UniversalFromBucketReplication(bucketPolicy),
			otherID: entity.UniversalFromUserReplication(userPolicy),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := c.FlushAll(t.Context()).Err(); err != nil {
				t.Fatal(err)
			}
			qs := tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			r := require.New(t)
			svc := newTestService(t, c, &qs, "main", false)
			ctx := t.Context()

			gen, err := svc.GetReplicationGeneration(ctx, tt.id)
			r.NoError(err)
			r.Zero(gen, "generation of never created replication")

			created, err := tt.add(svc)
			r.NoError(err)
			r.EqualValues(1, created)
			gen, err = svc.GetReplicationGeneration(ctx, tt.id)
			r.NoError(err)
			r.Equal(created, gen)

			proxyCtx, err := svc.BuildProxyContext(ctx, "user", "bucket")
			r.NoError(err)
			r.Equal(created, xctx.GetReplicationGeneration(proxyCtx, tt.id), "proxy uses generation of active replication")

			_, err = tt.add(svc)
			r.ErrorIs(err, dom.ErrAlreadyExists)
			gen, err = svc.GetReplicationGeneration(ctx, tt.id)
			r.NoError(err)
			r.Equal(created, gen, "failed add does not change generation")

			for _, q := range tasks.AllReplicationQueues(tt.id) {
				qs.Queues[q] = 1
			}
			r.NoError(tt.delete(svc))
			gen, err = svc.GetReplicationGeneration(ctx, tt.id)
			r.NoError(err)
			r.Greater(gen, created, "delete starts new generation")
			r.Empty(qs.Queues, "delete removes replication queues")

			deleted := gen
			for _, q := range tasks.AllReplicationQueues(tt.id) {
				qs.Queues[q] = 1
			}
			r.NoError(tt.delete(svc), "delete of missing replication succeeds")
			gen, err = svc.GetReplicationGeneration(ctx, tt.id)
			r.NoError(err)
			r.Equal(deleted, gen, "delete of missing replication does not change generation")
			r.Empty(qs.Queues, "delete of missing replication removes leftover queues")

			recreated, err := tt.add(svc)
			r.NoError(err)
			r.Greater(recreated, deleted, "recreated replication gets new generation")

			gen, err = svc.GetReplicationGeneration(ctx, tt.otherID)
			r.NoError(err)
			r.Zero(gen, "other replication of the same user and storages is not affected")
		})
	}
}

func Test_DeleteReplication_ZeroDowntimeSwitchInProgress(t *testing.T) {
	userPolicy := entity.UserReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower"}
	bucketPolicy := entity.BucketReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower", FromBucket: "bucket", ToBucket: "bucket"}
	tests := []struct {
		add    func(svc *policySvc) error
		delete func(svc *policySvc) error
		name   string
		id     entity.UniversalReplicationID
	}{
		{
			name: "user replication",
			id:   entity.UniversalFromUserReplication(userPolicy),
			add: func(svc *policySvc) error {
				_, err := svc.AddUserReplicationPolicy(t.Context(), userPolicy, entity.ReplicationOptions{})
				return err
			},
			delete: func(svc *policySvc) error {
				return deleteUserReplication(t.Context(), svc, userPolicy)
			},
		},
		{
			name: "bucket replication",
			id:   entity.UniversalFromBucketReplication(bucketPolicy),
			add: func(svc *policySvc) error {
				_, err := svc.AddBucketReplicationPolicy(t.Context(), bucketPolicy, entity.ReplicationOptions{})
				return err
			},
			delete: func(svc *policySvc) error {
				return deleteBucketReplication(t.Context(), svc, bucketPolicy)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			qs := &tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			svc := newTestService(t, c, qs, "main", false)
			r.NoError(tt.add(svc))
			startZeroDowntimeSwitch(t, svc, qs, tt.id)
			for _, q := range tasks.AllReplicationQueues(tt.id) {
				qs.Queues[q] = 1
			}

			r.ErrorIs(tt.delete(svc), dom.ErrInvalidArg)
			for _, q := range tasks.AllReplicationQueues(tt.id) {
				r.Contains(qs.Queues, q, "queues of replication in switch are not purged")
			}
		})
	}
}

func Test_DeleteReplication_KeepsStatusUntilDeleted(t *testing.T) {
	userPolicy := entity.UserReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower"}
	bucketPolicy := entity.BucketReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower", FromBucket: "bucket", ToBucket: "bucket"}
	tests := []struct {
		add               func(svc *policySvc) error
		delete            func(svc *policySvc) error
		hasPolicy         func(svc *policySvc) (bool, error)
		validateOtherKind func(svc *policySvc) error
		name              string
		id                entity.UniversalReplicationID
	}{
		{
			name: "user replication",
			id:   entity.UniversalFromUserReplication(userPolicy),
			add: func(svc *policySvc) error {
				_, err := svc.AddUserReplicationPolicy(t.Context(), userPolicy, entity.ReplicationOptions{})
				return err
			},
			delete: func(svc *policySvc) error {
				return svc.DeleteUserReplication(t.Context(), userPolicy)
			},
			hasPolicy: func(svc *policySvc) (bool, error) {
				return svc.hasUserReplication(t.Context(), userPolicy.User)
			},
			validateOtherKind: func(svc *policySvc) error {
				return svc.ValidateBucketReplicationCreation(t.Context(), bucketPolicy)
			},
		},
		{
			name: "bucket replication",
			id:   entity.UniversalFromBucketReplication(bucketPolicy),
			add: func(svc *policySvc) error {
				_, err := svc.AddBucketReplicationPolicy(t.Context(), bucketPolicy, entity.ReplicationOptions{})
				return err
			},
			delete: func(svc *policySvc) error {
				return svc.DeleteBucketReplication(t.Context(), bucketPolicy)
			},
			hasPolicy: func(svc *policySvc) (bool, error) {
				return svc.hasBucketReplication(t.Context(), bucketPolicy.LookupID())
			},
			validateOtherKind: func(svc *policySvc) error {
				return svc.ValidateUserReplicationCreation(t.Context(), userPolicy)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			qs := &tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			svc := newTestService(t, c, qs, "main", false)
			r.NoError(tt.add(svc))

			r.NoError(tt.delete(svc))
			_, err := svc.GetReplicationPolicyInfoExtended(t.Context(), tt.id)
			r.NoError(err, "replication must stay listed until its status is deleted")
			hasPolicy, err := tt.hasPolicy(svc)
			r.NoError(err)
			r.False(hasPolicy)
			r.ErrorIs(tt.validateOtherKind(svc), dom.ErrInvalidArg, "replication of other kind must not be created before delete is complete")
			r.NoError(tt.delete(svc), "delete must be retryable")

			r.NoError(svc.DeleteReplicationStatus(t.Context(), tt.id))
			_, err = svc.GetReplicationPolicyInfoExtended(t.Context(), tt.id)
			r.ErrorIs(err, dom.ErrNotFound)
			r.NoError(tt.validateOtherKind(svc))
		})
	}
}

func Test_DeleteBucketReplication_DestinationReusedAfterStatusDeleted(t *testing.T) {
	r := require.New(t)
	c := testutil.SetupRedis(t)
	qs := &tasks.QueueServiceMock{
		Queues: map[string]int{},
		Paused: map[string]bool{},
	}
	svc := newTestService(t, c, qs, "main", false)
	deleted := entity.NewBucketReplicationPolicy("user", "main", "b1", "follower", "b2")
	reusing := entity.NewBucketReplicationPolicy("user", "main", "b3", "follower", "b2")
	_, err := svc.AddBucketReplicationPolicy(t.Context(), deleted, entity.ReplicationOptions{})
	r.NoError(err)

	r.NoError(svc.DeleteBucketReplication(t.Context(), deleted))
	r.ErrorIs(svc.ValidateBucketReplicationCreation(t.Context(), reusing), dom.ErrInvalidArg, "destination must not be reused before delete is complete")

	r.NoError(svc.DeleteReplicationStatus(t.Context(), entity.UniversalFromBucketReplication(deleted)))
	r.NoError(svc.ValidateBucketReplicationCreation(t.Context(), reusing))
}

func Test_ReplicationWithoutProxy(t *testing.T) {
	r := require.New(t)
	c := testutil.SetupRedis(t)
	qs := &tasks.QueueServiceMock{
		Queues: map[string]int{},
		Paused: map[string]bool{},
	}
	svc := newTestService(t, c, qs, "", true)
	ctx := t.Context()

	userPolicy := entity.NewUserReplicationPolicy("user", "two", "one")
	_, err := svc.AddUserReplicationPolicy(ctx, userPolicy, entity.ReplicationOptions{})
	r.NoError(err, "user replication starts from any storage")
	_, err = svc.AddUserReplicationPolicy(ctx, entity.NewUserReplicationPolicy("user", "two", "three"), entity.ReplicationOptions{})
	r.NoError(err, "same source, other destination")

	bucketPolicy := entity.NewBucketReplicationPolicy("other", "three", "bucket", "one", "custom")
	_, err = svc.AddBucketReplicationPolicy(ctx, bucketPolicy, entity.ReplicationOptions{})
	r.NoError(err, "bucket replication starts from any storage")

	userRoutes, err := svc.userRoutingStore.ListRoutesOp(ctx).Get()
	r.NoError(err)
	r.Empty(userRoutes, "user replication does not set routing")
	bucketRoutes, err := svc.bucketRoutingStore.ListRoutesOp(ctx, "other").Get()
	r.NoError(err)
	r.Empty(bucketRoutes, "bucket replication does not set routing")
	bucketBlocks, err := svc.bucketRoutingStore.ListBlocksOp(ctx, "other").Get()
	r.NoError(err)
	r.Empty(bucketBlocks, "custom destination bucket is not blocked")

	backwards := entity.NewBucketReplicationPolicy("other", "one", "custom", "three", "bucket")
	r.ErrorIs(svc.ValidateBucketReplicationCreation(ctx, backwards), dom.ErrInvalidArg, "destination bucket cannot replicate back to its source")
	chained := entity.NewBucketReplicationPolicy("other", "one", "custom", "two", "next")
	r.ErrorIs(svc.ValidateBucketReplicationCreation(ctx, chained), dom.ErrInvalidArg, "destination bucket cannot be a source")

	r.NoError(deleteBucketReplication(ctx, svc, bucketPolicy))
	r.NoError(deleteUserReplication(ctx, svc, userPolicy))
	r.NoError(deleteUserReplication(ctx, svc, entity.NewUserReplicationPolicy("user", "two", "three")))
	_, err = svc.bucketReplicationStatusStore.GetOp(ctx, bucketPolicy).Get()
	r.ErrorIs(err, dom.ErrNotFound, "bucket replication is deleted")
	_, err = svc.userReplicationStatusStore.GetOp(ctx, userPolicy).Get()
	r.ErrorIs(err, dom.ErrNotFound, "user replication is deleted")

	r.NoError(svc.ValidateUserReplicationCreation(ctx, entity.NewUserReplicationPolicy("user", "one", "two")), "deleting the last user replication frees the source")
	r.NoError(svc.ValidateBucketReplicationCreation(ctx, entity.NewBucketReplicationPolicy("other", "one", "bucket", "two", "bucket")), "deleting the last bucket replication frees the source")
	r.NoError(svc.ValidateBucketReplicationCreation(ctx, backwards), "deleted destination can be a source")
}

func Test_ReplicationSingleSource(t *testing.T) {
	for _, disableProxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("disableProxy=%v", disableProxy), func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, &tasks.QueueServiceMock{}, "main", disableProxy)
			ctx := t.Context()
			wantErr := "different from routing"
			if disableProxy {
				wantErr = "already has replication from"
			}

			_, err := svc.AddUserReplicationPolicy(ctx, entity.NewUserReplicationPolicy("user", "main", "one"), entity.ReplicationOptions{})
			r.NoError(err)
			err = svc.ValidateUserReplicationCreation(ctx, entity.NewUserReplicationPolicy("user", "one", "two"))
			r.ErrorIs(err, dom.ErrInvalidArg, "user replication from second source")
			r.ErrorContains(err, wantErr)

			_, err = svc.AddBucketReplicationPolicy(ctx, entity.NewBucketReplicationPolicy("other", "main", "bucket", "one", "bucket"), entity.ReplicationOptions{})
			r.NoError(err)
			err = svc.ValidateBucketReplicationCreation(ctx, entity.NewBucketReplicationPolicy("other", "one", "bucket", "two", "bucket"))
			r.ErrorIs(err, dom.ErrInvalidArg, "bucket replication from second source")
			r.ErrorContains(err, wantErr)
		})
	}
}

func deleteUserReplication(ctx context.Context, svc *policySvc, policy entity.UserReplicationPolicy) error {
	if err := svc.DeleteUserReplication(ctx, policy); err != nil {
		return err
	}
	return svc.DeleteReplicationStatus(ctx, entity.UniversalFromUserReplication(policy))
}

func deleteBucketReplication(ctx context.Context, svc *policySvc, policy entity.BucketReplicationPolicy) error {
	if err := svc.DeleteBucketReplication(ctx, policy); err != nil {
		return err
	}
	return svc.DeleteReplicationStatus(ctx, entity.UniversalFromBucketReplication(policy))
}

func Test_IncrementReplicationFailed(t *testing.T) {
	userPolicy := entity.UserReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower"}
	bucketPolicy := entity.BucketReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower", FromBucket: "bucket", ToBucket: "bucket"}
	tests := []struct {
		add  func(svc *policySvc) error
		name string
		id   entity.UniversalReplicationID
	}{
		{
			name: "user replication",
			id:   entity.UniversalFromUserReplication(userPolicy),
			add: func(svc *policySvc) error {
				_, err := svc.AddUserReplicationPolicy(t.Context(), userPolicy, entity.ReplicationOptions{})
				return err
			},
		},
		{
			name: "bucket replication",
			id:   entity.UniversalFromBucketReplication(bucketPolicy),
			add: func(svc *policySvc) error {
				_, err := svc.AddBucketReplicationPolicy(t.Context(), bucketPolicy, entity.ReplicationOptions{})
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			qs := &tasks.QueueServiceMock{
				Queues: map[string]int{},
				Paused: map[string]bool{},
			}
			svc := newTestService(t, c, qs, "main", false)

			r.ErrorIs(svc.IncrementReplicationFailed(ctx, tt.id, tasks.QueueEventsPrefix), dom.ErrNotFound)
			keys, err := c.Keys(ctx, "p:repl_status_*").Result()
			r.NoError(err)
			r.Empty(keys, "status of missing replication must not be created")

			r.NoError(tt.add(svc))
			r.NoError(svc.IncrementReplicationFailed(ctx, tt.id, tasks.QueueMigrateListObjectsPrefix))
			for range 2 {
				r.NoError(svc.IncrementReplicationFailed(ctx, tt.id, tasks.QueueMigrateCopyObjectPrefix))
			}
			for range 3 {
				r.NoError(svc.IncrementReplicationFailed(ctx, tt.id, tasks.QueueEventsPrefix))
			}
			r.ErrorIs(svc.IncrementReplicationFailed(ctx, tt.id, tasks.QueueAPI), dom.ErrInvalidArg)

			info, err := svc.GetReplicationPolicyInfoExtended(ctx, tt.id)
			r.NoError(err)
			r.EqualValues(1, info.InitListFailed)
			r.EqualValues(2, info.InitObjFailed)
			r.EqualValues(3, info.EventsFailed)

			r.NoError(svc.DeleteReplicationStatus(ctx, tt.id))
			r.ErrorIs(svc.IncrementReplicationFailed(ctx, tt.id, tasks.QueueEventsPrefix), dom.ErrNotFound)
			_, err = svc.GetReplicationPolicyInfoExtended(ctx, tt.id)
			r.ErrorIs(err, dom.ErrNotFound, "deleted status must not be recreated")
		})
	}
}

func Test_IncrementReplicationFailed_OtherReplicationsUnchanged(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	c := testutil.SetupRedis(t)
	svc := newTestService(t, c, &tasks.QueueServiceMock{Queues: map[string]int{}, Paused: map[string]bool{}}, "main", false)

	userPolicy := entity.UserReplicationPolicy{User: "user", FromStorage: "main", ToStorage: "follower"}
	otherUserPolicy := entity.UserReplicationPolicy{User: "other", FromStorage: "main", ToStorage: "follower"}
	bucketPolicy := entity.BucketReplicationPolicy{User: "bucket-user", FromStorage: "main", ToStorage: "f2", FromBucket: "bucket", ToBucket: "bucket"}
	otherBucketPolicy := entity.BucketReplicationPolicy{User: "bucket-user", FromStorage: "main", ToStorage: "f2", FromBucket: "other", ToBucket: "other"}
	for _, p := range []entity.UserReplicationPolicy{userPolicy, otherUserPolicy} {
		_, err := svc.AddUserReplicationPolicy(ctx, p, entity.ReplicationOptions{})
		r.NoError(err)
	}
	for _, p := range []entity.BucketReplicationPolicy{bucketPolicy, otherBucketPolicy} {
		_, err := svc.AddBucketReplicationPolicy(ctx, p, entity.ReplicationOptions{})
		r.NoError(err)
	}
	failing := entity.UniversalFromBucketReplication(bucketPolicy)
	r.NoError(svc.IncrementReplicationFailed(ctx, failing, tasks.QueueMigrateCopyObjectPrefix))

	for _, id := range []entity.UniversalReplicationID{
		entity.UniversalFromUserReplication(userPolicy),
		entity.UniversalFromUserReplication(otherUserPolicy),
		entity.UniversalFromBucketReplication(otherBucketPolicy),
	} {
		info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
		r.NoError(err)
		r.Zero(info.InitObjFailed+info.InitListFailed+info.EventsFailed, "failure of %s must not be counted for %s", failing.AsString(), id.AsString())
	}
	info, err := svc.GetReplicationPolicyInfoExtended(ctx, failing)
	r.NoError(err)
	r.EqualValues(1, info.InitObjFailed)
}

func Test_RestartReplication_Validation(t *testing.T) {
	userPolicy := entity.NewUserReplicationPolicy("user", "main", "follower")
	bucketPolicy := entity.NewBucketReplicationPolicy("user", "main", "bucket", "follower", "bucket")
	type setup func(r *require.Assertions, svc *policySvc, qs *tasks.QueueServiceMock, id entity.UniversalReplicationID)
	setDowntimeSwitchStatus := func(statuses ...entity.ReplicationSwitchStatus) setup {
		return func(r *require.Assertions, svc *policySvc, _ *tasks.QueueServiceMock, id entity.UniversalReplicationID) {
			r.NoError(svc.SetDowntimeReplicationSwitch(t.Context(), id, nil))
			for _, status := range statuses {
				r.NoError(svc.UpdateDowntimeSwitchStatus(t.Context(), id, status, ""))
			}
		}
	}
	tests := []struct {
		setup   setup
		wantErr error
		name    string
		noAdd   bool
	}{
		{name: "ok"},
		{name: "init replication running", setup: func(_ *require.Assertions, _ *policySvc, qs *tasks.QueueServiceMock, id entity.UniversalReplicationID) {
			qs.InitReplicationInProgress(id)
		}},
		{name: "unknown replication", noAdd: true, wantErr: dom.ErrNotFound},
		{name: "delete not complete", wantErr: dom.ErrNotFound, setup: func(r *require.Assertions, svc *policySvc, _ *tasks.QueueServiceMock, id entity.UniversalReplicationID) {
			if p, ok := id.AsUserID(); ok {
				r.NoError(svc.DeleteUserReplication(t.Context(), p))
			} else if p, ok := id.AsBucketID(); ok {
				r.NoError(svc.DeleteBucketReplication(t.Context(), p))
			}
		}},
		{name: "paused", wantErr: dom.ErrInvalidArg, setup: func(r *require.Assertions, svc *policySvc, qs *tasks.QueueServiceMock, id entity.UniversalReplicationID) {
			qs.InitReplicationDone(id)
			r.NoError(svc.PauseReplication(t.Context(), id))
		}},
		{name: "archived by zero downtime switch", wantErr: dom.ErrInvalidArg, setup: func(r *require.Assertions, svc *policySvc, _ *tasks.QueueServiceMock, id entity.UniversalReplicationID) {
			r.NoError(svc.AddZeroDowntimeReplicationSwitch(t.Context(), id, &entity.ReplicationSwitchZeroDowntimeOpts{MultipartTTL: time.Hour}))
		}},
		{name: "archived by downtime switch", wantErr: dom.ErrInvalidArg, setup: setDowntimeSwitchStatus(entity.StatusInProgress, entity.StatusCheckInProgress, entity.StatusDone)},
		{name: "downtime switch in progress", wantErr: dom.ErrInvalidArg, setup: setDowntimeSwitchStatus(entity.StatusInProgress)},
		{name: "downtime switch check in progress", wantErr: dom.ErrInvalidArg, setup: setDowntimeSwitchStatus(entity.StatusInProgress, entity.StatusCheckInProgress)},
		{name: "downtime switch not started", setup: setDowntimeSwitchStatus()},
		{name: "downtime switch failed", setup: setDowntimeSwitchStatus(entity.StatusInProgress, entity.StatusError)},
	}
	for _, id := range []entity.UniversalReplicationID{entity.UniversalFromUserReplication(userPolicy), entity.UniversalFromBucketReplication(bucketPolicy)} {
		for _, tt := range tests {
			t.Run(id.AsString()+"/"+tt.name, func(t *testing.T) {
				r := require.New(t)
				ctx := t.Context()
				c := testutil.SetupRedis(t)
				qs := &tasks.QueueServiceMock{Queues: map[string]int{}, Paused: map[string]bool{}}
				svc := newTestService(t, c, qs, "main", false)
				if !tt.noAdd {
					var err error
					if p, ok := id.AsUserID(); ok {
						_, err = svc.AddUserReplicationPolicy(ctx, p, entity.ReplicationOptions{})
					} else if p, ok := id.AsBucketID(); ok {
						_, err = svc.AddBucketReplicationPolicy(ctx, p, entity.ReplicationOptions{})
					}
					r.NoError(err)
				}
				if tt.setup != nil {
					tt.setup(r, svc, qs, id)
				}
				err := restartTestReplication(ctx, svc, id, 0)
				if tt.wantErr != nil {
					r.ErrorIs(err, tt.wantErr)
				} else {
					r.NoError(err)
				}
				if tt.noAdd {
					return
				}
				info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
				r.NoError(err)
				r.Equal(tt.wantErr == nil, info.InitStartedAt != nil, "restart time is set only if restart is allowed")
			})
		}
	}
}

func Test_RestartReplication(t *testing.T) {
	userPolicy := entity.NewUserReplicationPolicy("user", "main", "follower")
	bucketPolicy := entity.NewBucketReplicationPolicy("user", "main", "bucket", "follower", "bucket")
	for _, id := range []entity.UniversalReplicationID{entity.UniversalFromUserReplication(userPolicy), entity.UniversalFromBucketReplication(bucketPolicy)} {
		t.Run(id.AsString(), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, &tasks.QueueServiceMock{Queues: map[string]int{}, Paused: map[string]bool{}}, "main", false)
			r.ErrorIs(restartTestReplication(ctx, svc, id, 0), dom.ErrNotFound)
			keys, err := c.Keys(ctx, "p:repl_status_*").Result()
			r.NoError(err)
			r.Empty(keys, "status of missing replication must not be created")
			if p, ok := id.AsUserID(); ok {
				_, err = svc.AddUserReplicationPolicy(ctx, p, entity.ReplicationOptions{})
			} else if p, ok := id.AsBucketID(); ok {
				_, err = svc.AddBucketReplicationPolicy(ctx, p, entity.ReplicationOptions{})
			}
			r.NoError(err)
			info, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
			r.NoError(err)
			r.Nil(info.InitStartedAt, "replication that was never restarted has no restart time")
			for _, q := range []tasks.Queue{tasks.QueueMigrateListObjectsPrefix, tasks.QueueMigrateCopyObjectPrefix, tasks.QueueEventsPrefix} {
				r.NoError(svc.IncrementReplicationFailed(ctx, id, q))
			}

			before := time.Now()
			r.NoError(restartTestReplication(ctx, svc, id, 0))

			info, err = svc.GetReplicationPolicyInfoExtended(ctx, id)
			r.NoError(err)
			r.NotNil(info.InitStartedAt)
			r.WithinRange(*info.InitStartedAt, before.Add(-time.Second), time.Now().Add(time.Second))
			r.Zero(info.InitObjFailed)
			r.Zero(info.InitListFailed)
			r.EqualValues(1, info.EventsFailed, "restart keeps failed events")
			r.False(info.CreatedAt.IsZero(), "restart keeps the other status fields")
		})
	}
}

func Test_MissingReplicationErrorMessage(t *testing.T) {
	calls := map[string]func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error{
		"get": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			_, err := svc.GetReplicationPolicyInfoExtended(ctx, id)
			return err
		},
		"restart": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			return restartTestReplication(ctx, svc, id, 0)
		},
		"update options": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			return svc.UpdateReplicationOptions(ctx, id, entity.ReplicationOptions{})
		},
		"downtime switch": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			return svc.SetDowntimeReplicationSwitch(ctx, id, nil)
		},
		"zero downtime switch": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			return svc.AddZeroDowntimeReplicationSwitch(ctx, id, &entity.ReplicationSwitchZeroDowntimeOpts{MultipartTTL: time.Hour})
		},
	}
	switchCalls := map[string]func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error{
		"get switch": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			_, err := svc.GetReplicationSwitchInfo(ctx, id)
			return err
		},
		"delete switch": func(ctx context.Context, svc *policySvc, id entity.UniversalReplicationID) error {
			return svc.DeleteReplicationSwitch(ctx, id)
		},
	}
	for _, id := range []entity.UniversalReplicationID{testUserReplID, testBucketReplID} {
		for name, call := range calls {
			t.Run(id.AsString()+"/"+name, func(t *testing.T) {
				r := require.New(t)
				svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{Queues: map[string]int{}, Paused: map[string]bool{}}, "main", false)
				err := call(t.Context(), svc, id)
				r.ErrorIs(err, dom.ErrNotFound)
				r.EqualError(err, "NotFound: replication "+replicationName(id)+" not found")
			})
		}
		for name, call := range switchCalls {
			t.Run(id.AsString()+"/"+name, func(t *testing.T) {
				r := require.New(t)
				svc := newTestService(t, testutil.SetupRedis(t), &tasks.QueueServiceMock{Queues: map[string]int{}, Paused: map[string]bool{}}, "main", false)
				addTestReplication(t, svc, id, entity.ReplicationOptions{})
				err := call(t.Context(), svc, id)
				r.ErrorIs(err, dom.ErrNotFound)
				r.EqualError(err, "NotFound: switch of replication "+replicationName(id)+" not found")
			})
		}
	}
}
