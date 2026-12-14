/*
 * Copyright © 2024 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package policy

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
)

type Service interface {
	ContextSvc
	RoutingSvc
	ReplicationSvc
	ReplicationSwitchSvc
}

var errProxyDisabled = fmt.Errorf("%w: not supported with storage.disableProxy", dom.ErrNotImplemented)

func NewService(ctx context.Context, client redis.UniversalClient, queueSVC tasks.QueueService, mainStorage string, disableProxy bool, users []string) (*policySvc, error) {
	svc := &policySvc{
		mainStorage:                  mainStorage,
		disableProxy:                 disableProxy,
		userRoutingStore:             store.NewUserRoutingStore(client),
		bucketRoutingStore:           store.NewBucketRoutingStore(client),
		bucketReplicationPolicyStore: store.NewBucketReplicationPolicyStore(client),
		userReplicationPolicyStore:   store.NewUserReplicationPolicyStore(client),
		userReplicationSwitchStore:   store.NewUserReplicationSwitchStore(client),
		bucketReplicationSwitchStore: store.NewBucketReplicationSwitchStore(client),
		bucketReplicationStatusStore: store.NewBucketReplicationStatusStore(client),
		userReplicationStatusStore:   store.NewUserReplicationStatusStore(client),
		replicationGenerationStore:   store.NewReplicationGenerationStore(client),
		queueSvc:                     queueSVC,
	}
	if disableProxy {
		return svc, nil
	}
	if err := svc.checkNoDisableProxyReplications(ctx, users); err != nil {
		return nil, err
	}
	return svc, nil
}

func (r *policySvc) checkNoDisableProxyReplications(ctx context.Context, users []string) error {
	var ids []string
	userStatuses, err := r.userReplicationStatusStore.List(ctx)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return fmt.Errorf("unable to list user replications: %w", err)
	}
	users = slices.Clone(users)
	for id, status := range userStatuses {
		users = append(users, id.User)
		if status.DisableProxy {
			uid := entity.UniversalFromUserReplication(id)
			ids = append(ids, uid.AsString())
		}
	}
	slices.Sort(users)
	for _, user := range slices.Compact(users) {
		bucketStatuses, err := r.bucketReplicationStatusStore.List(ctx, user)
		if err != nil && !errors.Is(err, dom.ErrNotFound) {
			return fmt.Errorf("unable to list bucket replications of user %q: %w", user, err)
		}
		for id, status := range bucketStatuses {
			if status.DisableProxy {
				uid := entity.UniversalFromBucketReplication(id)
				ids = append(ids, uid.AsString())
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	const maxIDs = 5
	if len(ids) > maxIDs {
		ids = append(ids[:maxIDs], fmt.Sprintf("and %d more", len(ids)-maxIDs))
	}
	return fmt.Errorf("%w: replications created with storage.disableProxy exist (%s): delete them or set storage.disableProxy: true", dom.ErrInvalidArg, strings.Join(ids, ", "))
}

type policySvc struct {
	queueSvc           tasks.QueueService
	userRoutingStore   *store.UserRoutingStore
	bucketRoutingStore *store.BucketRoutingStore

	bucketReplicationPolicyStore *store.BucketReplicationPolicyStore
	userReplicationPolicyStore   *store.UserReplicationPolicyStore
	bucketReplicationStatusStore *store.BucketReplicationStatusStore
	userReplicationStatusStore   *store.UserReplicationStatusStore
	replicationGenerationStore   *store.ReplicationGenerationStore

	userReplicationSwitchStore   *store.UserReplicationSwitchStore
	bucketReplicationSwitchStore *store.BucketReplicationSwitchStore

	mainStorage  string
	disableProxy bool
}
