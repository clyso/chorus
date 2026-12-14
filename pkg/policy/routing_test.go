// Copyright 2025 Clyso GmbH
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

package policy

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

func Test_policySvc_SetBucketRouting(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage                     string
		userRepl                        *entity.UserReplicationPolicy
		bucketRepl                      *entity.BucketReplicationPolicy
		userReplHasZeroDowntimeSwitch   bool
		bucketReplHasZeroDowntimeSwitch bool
		id                              *entity.BucketRoutingPolicyID
		toStorage                       string
	}
	tests := []struct {
		name      string
		before    before
		id        entity.BucketRoutingPolicyID
		toStorage string
		wantErr   error
	}{
		{
			name: "set routing without replications",
			before: before{
				mainStorage: "main",
			},
			id:        entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			toStorage: "storageA",
			wantErr:   nil,
		},
		{
			name: "fail when user-level replication exists",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					ToStorage:   "storageB",
				},
			},
			id:        entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			toStorage: "main",
			wantErr:   dom.ErrInvalidArg,
		},
		{
			name: "fail when bucket-level replication exists",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					FromBucket:  "bucket1",
					ToStorage:   "storageC",
					ToBucket:    "bucket1",
				},
			},
			id:        entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			toStorage: "main",
			wantErr:   dom.ErrInvalidArg,
		},
		{
			name: "fail when user-level replication is in zero-downtime switch",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					ToStorage:   "storageB",
				},
				userReplHasZeroDowntimeSwitch: true,
			},
			id:        entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			toStorage: "storageA",
			wantErr:   dom.ErrInvalidArg,
		},
		{
			name: "fail when bucket-level replication is in zero-downtime switch",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					FromBucket:  "bucket1",
					ToStorage:   "storageC",
					ToBucket:    "bucket1",
				},
				bucketReplHasZeroDowntimeSwitch: true,
			},
			id:        entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			toStorage: "storageA",
			wantErr:   dom.ErrInvalidArg,
		},
		{
			name: "update routing",
			before: before{
				mainStorage: "main",
				id: &entity.BucketRoutingPolicyID{
					User:   "user1",
					Bucket: "bucket1",
				},
				toStorage: "storageB",
			},
			id:        entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			toStorage: "storageA",
			wantErr:   nil,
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
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
			}
			if tt.before.userReplHasZeroDowntimeSwitch {
				startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromUserReplication(*tt.before.userRepl))
			}
			if tt.before.bucketReplHasZeroDowntimeSwitch {
				startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromBucketReplication(*tt.before.bucketRepl))
			}
			if tt.before.id != nil {
				err := svc.SetBucketRouting(ctx, *tt.before.id, tt.before.toStorage)
				r.NoError(err)
			}

			err := svc.SetBucketRouting(ctx, tt.id, tt.toStorage)
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
			} else {
				r.NoError(err)

				res, err := svc.GetBucketRoutings(ctx, tt.id.User)
				r.NoError(err)
				r.Equal(tt.toStorage, res[tt.id.Bucket])
				if tt.before.id != nil && tt.before.toStorage != tt.toStorage {
					// check update
					r.NotEqual(tt.before.toStorage, res[tt.id.Bucket])
				}
			}
		})
	}
}
func Test_policySvc_DeleteBucketRouting(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage                     string
		userRepl                        *entity.UserReplicationPolicy
		bucketRepl                      *entity.BucketReplicationPolicy
		bucketReplHasZeroDowntimeSwitch bool
		bucketRoute                     *entity.BucketRoutingPolicyID
		buckeRouteToStorage             string
	}
	tests := []struct {
		name    string
		before  before
		id      entity.BucketRoutingPolicyID
		wantErr error
	}{
		{
			name: "delete routing without dependent replications",
			before: before{
				mainStorage: "main",
				bucketRoute: &entity.BucketRoutingPolicyID{
					User:   "user1",
					Bucket: "bucket1",
				},
				buckeRouteToStorage: "storageA",
			},
			id:      entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			wantErr: nil,
		},
		{
			name: "fail when dependent bucket-level replication exists",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					FromBucket:  "bucket1",
					ToStorage:   "storageC",
					ToBucket:    "bucket1-replica",
				},
			},
			id:      entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "fail when bucket-level replication is in zero-downtime switch",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					FromBucket:  "bucket1",
					ToStorage:   "storageC",
					ToBucket:    "bucket1",
				},
				bucketReplHasZeroDowntimeSwitch: true,
			},
			id:      entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "delete idempotent",
			before: before{
				mainStorage: "main",
			},
			id:      entity.BucketRoutingPolicyID{User: "user1", Bucket: "bucket1"},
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
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
			}
			if tt.before.bucketReplHasZeroDowntimeSwitch {
				startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromBucketReplication(*tt.before.bucketRepl))
			}
			if tt.before.bucketRoute != nil {
				err := svc.SetBucketRouting(ctx, *tt.before.bucketRoute, tt.before.buckeRouteToStorage)
				r.NoError(err)
			}

			err := svc.DeleteBucketRouting(ctx, tt.id)
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
			} else {
				r.NoError(err)

				res, err := svc.GetBucketRoutings(ctx, tt.id.User)
				r.NoError(err)
				_, exists := res[tt.id.Bucket]
				r.False(exists)
			}
		})
	}
}

func Test_policySvc_SetUserRouting(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage                   string
		userRepl                      *entity.UserReplicationPolicy
		bucketRepl                    *entity.BucketReplicationPolicy
		userReplHasZeroDowntimeSwitch bool
		userRoute                     *string
		toStorage                     string
	}
	tests := []struct {
		name      string
		before    before
		user      string
		toStorage string
		wantErr   error
	}{
		{
			name: "set routing without replications",
			before: before{
				mainStorage: "main",
			},
			user:      "user1",
			toStorage: "storageA",
			wantErr:   nil,
		},
		{
			name: "fail when user-level replication exists",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					ToStorage:   "storageB",
				},
			},
			user:      "user1",
			toStorage: "storageA",
			wantErr:   dom.ErrInvalidArg,
		},
		{
			name: "succeed when bucket-level replication exists",
			before: before{
				mainStorage: "main",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					FromBucket:  "bucket1",
					ToStorage:   "storageC",
					ToBucket:    "bucket1-replica",
				},
			},
			user:      "user1",
			toStorage: "storageA",
			wantErr:   nil,
		},
		{
			name: "fail when user-level replication is in zero-downtime switch",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					ToStorage:   "storageB",
				},
				userReplHasZeroDowntimeSwitch: true,
			},
			user:      "user1",
			toStorage: "storageA",
			wantErr:   dom.ErrInvalidArg,
		},
		{
			name: "update routing",
			before: before{
				mainStorage: "main",
				userRoute:   stringPtr("user1"),
				toStorage:   "storageB",
			},
			user:      "user1",
			toStorage: "storageA",
			wantErr:   nil,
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
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
			}
			if tt.before.userReplHasZeroDowntimeSwitch {
				startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromUserReplication(*tt.before.userRepl))
			}
			if tt.before.userRoute != nil {
				err := svc.SetUserRouting(ctx, *tt.before.userRoute, tt.before.toStorage)
				r.NoError(err)
			}

			err := svc.SetUserRouting(ctx, tt.user, tt.toStorage)
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
			} else {
				r.NoError(err)

				res, err := svc.GetUserRoutings(ctx)
				r.NoError(err)
				r.Equal(tt.toStorage, res[tt.user])
				if tt.before.userRoute != nil && *tt.before.userRoute == tt.user && tt.before.toStorage != tt.toStorage {
					// check update
					r.NotEqual(tt.before.toStorage, res[tt.user])
				}
			}
		})
	}
}

func Test_policySvc_DeleteUserRouting(t *testing.T) {
	c := testutil.SetupRedis(t)
	type before struct {
		mainStorage                   string
		userRepl                      *entity.UserReplicationPolicy
		bucketRepl                    *entity.BucketReplicationPolicy
		userReplHasZeroDowntimeSwitch bool
		userRoute                     *string
		routeTo                       string
	}
	tests := []struct {
		name    string
		before  before
		user    string
		wantErr error
	}{
		{
			name: "delete routing without dependent replications",
			before: before{
				mainStorage: "main",
				userRoute:   stringPtr("user1"),
				routeTo:     "storageA",
			},
			user:    "user1",
			wantErr: nil,
		},
		{
			name: "fail when dependent user-level replication exists",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					ToStorage:   "storageB",
				},
			},
			user:    "user1",
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "succeed when bucket-level replication exists",
			before: before{
				mainStorage: "main",
				userRoute:   stringPtr("user1"),
				routeTo:     "storageA",
				bucketRepl: &entity.BucketReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					FromBucket:  "bucket1",
					ToStorage:   "storageC",
					ToBucket:    "bucket1-replica",
				},
			},
			user:    "user1",
			wantErr: nil,
		},
		{
			name: "fail when user-level replication is in zero-downtime switch",
			before: before{
				mainStorage: "main",
				userRepl: &entity.UserReplicationPolicy{
					User:        "user1",
					FromStorage: "main",
					ToStorage:   "storageB",
				},
				userReplHasZeroDowntimeSwitch: true,
			},
			user:    "user1",
			wantErr: dom.ErrInvalidArg,
		},
		{
			name: "delete idempotent",
			before: before{
				mainStorage: "main",
			},
			user:    "user1",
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
			}
			if tt.before.bucketRepl != nil {
				_, err := svc.AddBucketReplicationPolicy(ctx, *tt.before.bucketRepl, entity.ReplicationOptions{})
				r.NoError(err)
			}
			if tt.before.userReplHasZeroDowntimeSwitch {
				startZeroDowntimeSwitch(t, svc, &qs, entity.UniversalFromUserReplication(*tt.before.userRepl))
			}
			if tt.before.userRoute != nil {
				err := svc.SetUserRouting(ctx, *tt.before.userRoute, tt.before.routeTo)
				r.NoError(err)
			}

			err := svc.DeleteUserRouting(ctx, tt.user)
			if tt.wantErr != nil {
				r.ErrorIs(err, tt.wantErr)
			} else {
				r.NoError(err)

				res, err := svc.GetUserRoutings(ctx)
				r.NoError(err)
				_, exists := res[tt.user]
				r.False(exists)
			}
		})
	}
}

func Test_policySvc_RoutingWithoutProxy(t *testing.T) {
	r := require.New(t)
	c := testutil.SetupRedis(t)
	svc := newTestService(t, c, &tasks.QueueServiceMock{}, "", true)
	ctx := t.Context()
	bucketID := entity.NewBucketRoutingPolicyID("user", "bucket")

	calls := map[string]func() error{
		"SetUserRouting":       func() error { return svc.SetUserRouting(ctx, "user", "one") },
		"DeleteUserRouting":    func() error { return svc.DeleteUserRouting(ctx, "user") },
		"BlockUserRouting":     func() error { return svc.BlockUserRouting(ctx, "user") },
		"UnblockUserRouting":   func() error { return svc.UnblockUserRouting(ctx, "user") },
		"SetBucketRouting":     func() error { return svc.SetBucketRouting(ctx, bucketID, "one") },
		"DeleteBucketRouting":  func() error { return svc.DeleteBucketRouting(ctx, bucketID) },
		"BlockBucketRouting":   func() error { return svc.BlockBucketRouting(ctx, bucketID) },
		"UnblockBucketRouting": func() error { return svc.UnblockBucketRouting(ctx, bucketID) },
		"GetUserRoutings": func() error {
			_, err := svc.GetUserRoutings(ctx)
			return err
		},
		"GetUserRoutingBlocks": func() error {
			_, err := svc.GetUserRoutingBlocks(ctx)
			return err
		},
		"GetBucketRoutings": func() error {
			_, err := svc.GetBucketRoutings(ctx, "user")
			return err
		},
		"GetBucketRoutingBlocks": func() error {
			_, err := svc.GetBucketRoutingBlocks(ctx, "user")
			return err
		},
	}
	for name, call := range calls {
		err := call()
		r.ErrorIs(err, dom.ErrNotImplemented, name)
		r.ErrorContains(err, "storage.disableProxy", name)
	}
}
