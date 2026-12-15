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

package policy

import (
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

func newTestService(t *testing.T, client redis.UniversalClient, queueSvc tasks.QueueService, mainStorage string, disableProxy bool) *policySvc {
	t.Helper()
	svc, err := NewService(t.Context(), client, queueSvc, mainStorage, disableProxy, nil)
	require.NoError(t, err)
	return svc
}

func Test_ReplicationStatusDisableProxy(t *testing.T) {
	for _, disableProxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("disableProxy=%v", disableProxy), func(t *testing.T) {
			r := require.New(t)
			c := testutil.SetupRedis(t)
			svc := newTestService(t, c, &tasks.QueueServiceMock{}, "main", disableProxy)
			ctx := t.Context()

			userPolicy := entity.NewUserReplicationPolicy("user", "main", "one")
			_, err := svc.AddUserReplicationPolicy(ctx, userPolicy, entity.ReplicationOptions{})
			r.NoError(err)
			bucketPolicy := entity.NewBucketReplicationPolicy("other", "main", "bucket", "one", "bucket")
			_, err = svc.AddBucketReplicationPolicy(ctx, bucketPolicy, entity.ReplicationOptions{})
			r.NoError(err)

			userStatus, err := svc.userReplicationStatusStore.GetOp(ctx, userPolicy).Get()
			r.NoError(err)
			r.Equal(disableProxy, userStatus.DisableProxy, "user replication status records the mode")
			bucketStatus, err := svc.bucketReplicationStatusStore.GetOp(ctx, bucketPolicy).Get()
			r.NoError(err)
			r.Equal(disableProxy, bucketStatus.DisableProxy, "bucket replication status records the mode")

			stored, err := c.HExists(ctx, "p:repl_status_user:user:main:one", "disable_proxy").Result()
			r.NoError(err)
			r.Equal(disableProxy, stored, "disable_proxy field is stored only when set")
		})
	}
}

func Test_NewServiceWithDisableProxyReplications(t *testing.T) {
	userRepl := entity.NewUserReplicationPolicy("user", "one", "two")
	bucketRepl := entity.NewBucketReplicationPolicy("other", "one", "bucket", "two", "bucket")

	t.Run("user replication created without proxy", func(t *testing.T) {
		r := require.New(t)
		c := testutil.SetupRedis(t)
		ctx := t.Context()
		_, err := newTestService(t, c, &tasks.QueueServiceMock{}, "", true).AddUserReplicationPolicy(ctx, userRepl, entity.ReplicationOptions{})
		r.NoError(err)

		_, err = NewService(ctx, c, &tasks.QueueServiceMock{}, "one", false, nil)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "user:one:two")
		r.ErrorContains(err, "storage.disableProxy: true")

		_, err = NewService(ctx, c, &tasks.QueueServiceMock{}, "", true, nil)
		r.NoError(err, "no check without proxy")
	})

	t.Run("bucket replication created without proxy", func(t *testing.T) {
		r := require.New(t)
		c := testutil.SetupRedis(t)
		ctx := t.Context()
		_, err := newTestService(t, c, &tasks.QueueServiceMock{}, "", true).AddBucketReplicationPolicy(ctx, bucketRepl, entity.ReplicationOptions{})
		r.NoError(err)

		_, err = NewService(ctx, c, &tasks.QueueServiceMock{}, "one", false, []string{"user", "other"})
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "other:one:two:bucket:bucket")

		_, err = NewService(ctx, c, &tasks.QueueServiceMock{}, "one", false, []string{"user"})
		r.NoError(err, "bucket replications are checked only for given users and users with user replications")
	})

	t.Run("bucket replication created without proxy of user with user replication status", func(t *testing.T) {
		r := require.New(t)
		c := testutil.SetupRedis(t)
		ctx := t.Context()
		svc := newTestService(t, c, &tasks.QueueServiceMock{}, "", true)
		_, err := svc.AddBucketReplicationPolicy(ctx, bucketRepl, entity.ReplicationOptions{})
		r.NoError(err)
		r.NoError(svc.userReplicationStatusStore.AddOp(ctx, entity.NewUserReplicationPolicy("other", "three", "four"), entity.ReplicationStatus{}).Get())

		_, err = NewService(ctx, c, &tasks.QueueServiceMock{}, "one", false, nil)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "other:one:two:bucket:bucket", "user is found from its user replication status")
	})

	t.Run("lists at most 5 replications", func(t *testing.T) {
		r := require.New(t)
		c := testutil.SetupRedis(t)
		ctx := t.Context()
		svc := newTestService(t, c, &tasks.QueueServiceMock{}, "", true)
		for i := range 7 {
			r.NoError(svc.bucketReplicationStatusStore.AddOp(ctx, entity.NewBucketReplicationPolicy("user", "one", fmt.Sprintf("b%d", i), "two", fmt.Sprintf("b%d", i)), entity.ReplicationStatus{DisableProxy: true}).Get())
		}

		_, err := NewService(ctx, c, &tasks.QueueServiceMock{}, "one", false, []string{"user"})
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "user:one:two:b0:b0, user:one:two:b1:b1, user:one:two:b2:b2, user:one:two:b3:b3, user:one:two:b4:b4, and 2 more")
	})

	t.Run("only replications created with proxy", func(t *testing.T) {
		r := require.New(t)
		c := testutil.SetupRedis(t)
		ctx := t.Context()
		svc := newTestService(t, c, &tasks.QueueServiceMock{}, "one", false)
		_, err := svc.AddUserReplicationPolicy(ctx, userRepl, entity.ReplicationOptions{})
		r.NoError(err)
		_, err = svc.AddBucketReplicationPolicy(ctx, bucketRepl, entity.ReplicationOptions{})
		r.NoError(err)

		_, err = NewService(ctx, c, &tasks.QueueServiceMock{}, "one", false, []string{"user", "other"})
		r.NoError(err)
	})
}
