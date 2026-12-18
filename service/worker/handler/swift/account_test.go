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

// Swift account updates must serialize metadata writes for one user while
// allowing independent policy changes. The first client lookup shows whether
// a queued update acquired the lock, without contacting Swift.

package swift

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	accountUser       = "bob"
	otherAccountUser  = "alice"
	accountSource     = "src"
	accountTarget     = "east"
	accountGeneration = 1
)

type recordingSwiftClients struct {
	objstore.Clients
	storage string
	user    string
	calls   int
}

func (c *recordingSwiftClients) AsSwift(_ context.Context, storage, user string) (*gophercloud.ServiceClient, error) {
	c.storage = storage
	c.user = user
	c.calls++
	return nil, dom.ErrNotFound
}

func accountUpdateTask(t *testing.T, user, destination string) *asynq.Task {
	t.Helper()
	r := require.New(t)

	policy := entity.NewUserReplicationPolicy(user, accountSource, destination)
	var payload tasks.SwiftAccountUpdatePayload
	payload.SetReplicationID(entity.UniversalFromUserReplication(policy), accountGeneration)

	data, err := json.Marshal(payload)
	r.NoError(err)
	return asynq.NewTask(tasks.TypeSwiftAccountUpdate, data)
}

func TestAccountUpdateLockScope(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	client := testutil.SetupRedis(t)
	userLocker := store.NewUserLocker(client, 0)
	metaLocker := store.NewSwiftMetaLocker(client, 0)

	clients := &recordingSwiftClients{}
	limiter := ratelimit.New(client, nil)
	worker := New(nil, clients, nil, nil, nil, limiter, nil, metaLocker, nil)

	t.Log("holding policy locks for bob and the user named updbob")
	userLock, err := userLocker.Lock(ctx, accountUser)
	r.NoError(err)
	defer userLock.Release(ctx)

	otherUserLock, err := userLocker.Lock(ctx, "updbob")
	r.NoError(err)
	defer otherUserLock.Release(ctx)

	t.Log("checking that the Swift update reaches the source client")
	task := accountUpdateTask(t, accountUser, accountTarget)
	err = worker.HandleAccountUpdate(ctx, task)
	r.ErrorIs(err, dom.ErrNotFound, "source lookups made: %d", clients.calls)
	r.Equal(1, clients.calls)
	r.Equal(accountSource, clients.storage)
	r.Equal(accountUser, clients.user)

	t.Log("reacquiring the metadata lock after the lookup error")
	metaLock, err := metaLocker.Lock(ctx, accountUser)
	r.NoError(err)

	t.Log("checking that the same user cannot update a second destination concurrently")
	otherDestination := accountUpdateTask(t, accountUser, "west")
	err = worker.HandleAccountUpdate(ctx, otherDestination)
	var contention *dom.ErrRateLimitExceeded
	r.ErrorAs(err, &contention)
	r.Equal(1, clients.calls)

	t.Log("checking that another user can update metadata while bob is locked")
	otherUser := accountUpdateTask(t, otherAccountUser, accountTarget)
	err = worker.HandleAccountUpdate(ctx, otherUser)
	r.ErrorIs(err, dom.ErrNotFound)
	r.Equal(2, clients.calls)
	r.Equal(otherAccountUser, clients.user)

	t.Log("retrying the blocked update after releasing the metadata lock")
	metaLock.Release(ctx)
	err = worker.HandleAccountUpdate(ctx, otherDestination)
	r.ErrorIs(err, dom.ErrNotFound)
	r.Equal(3, clients.calls)
	r.Equal(accountUser, clients.user)
}
