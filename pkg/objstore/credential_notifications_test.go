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

package objstore

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	notificationDB     = 5
	notificationTopic  = "__keyspace@5__:chorus:dynamic_creds"
	hashUpdateEvent    = "hset"
	refreshLimit       = 3 * time.Second
	refreshCheck       = 10 * time.Millisecond
	silentPollInterval = 50 * time.Millisecond
)

// Miniredis permits precise control over event delivery. Real Redis keyspace
// emission and reconnects are exercised in test/credentials.
func notificationClient(t *testing.T) *redis.Client {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: server.Addr(),
		DB:   notificationDB,
	})
	t.Cleanup(func() {
		require.NoError(t, client.Close())
	})
	return client
}

func TestDynamicCredentialNotifications(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := notificationClient(t)
	config := redisTestConfig(false)
	config.DynamicCredentials.Notifications = true
	lifetime, stop := context.WithCancel(ctx)
	defer stop()

	service, err := NewCredsSvc(lifetime, config, client)
	r.NoError(err)
	t.Log("Waiting until the non-default metadata DB has exactly one subscriber")
	subscribers := func() int64 {
		counts, err := client.PubSubNumSub(ctx, notificationTopic).Result()
		if err != nil {
			return -1
		}
		return counts[notificationTopic]
	}
	r.Eventually(func() bool { return subscribers() == 1 }, refreshLimit, refreshCheck)

	t.Log("An event reloads the hash even when the version did not advance")
	pair := redisTestPair()
	raw, err := json.Marshal(pair)
	r.NoError(err)
	field := credsToRedisField(dom.S3, referenceS3, redisTestAlias)
	r.NoError(client.HSet(ctx, redisHashKey, field, raw).Err())
	r.NoError(client.Publish(ctx, notificationTopic, hashUpdateEvent).Err())
	r.Eventually(func() bool {
		loaded, err := service.GetS3Credentials(ctx, referenceS3, redisTestAlias)
		return err == nil && loaded == pair
	}, refreshLimit, refreshCheck)

	t.Log("Shutdown closes only the subscriber and leaves the application Redis client usable")
	stop()
	r.Eventually(func() bool { return subscribers() == 0 }, refreshLimit, refreshCheck)
	r.NoError(client.Ping(ctx).Err())
}

func TestDynamicCredentialsWithoutEvents(t *testing.T) {
	for _, enabled := range []bool{
		false,
		true,
	} {
		name := "polling only"
		if enabled {
			name = "connected without keyspace emission"
		}
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			client := notificationClient(t)
			config := redisTestConfig(false)
			config.DynamicCredentials.Notifications = enabled
			config.DynamicCredentials.PollInterval = silentPollInterval
			service, err := NewCredsSvc(ctx, config, client)
			r.NoError(err)

			t.Log("Both modes must see a versioned change without an event")
			pair := redisTestPair()
			raw, err := json.Marshal(pair)
			r.NoError(err)
			field := credsToRedisField(dom.S3, referenceS3, redisTestAlias)
			r.NoError(client.HSet(ctx, redisHashKey, field, raw, redisHFieldVersion, 1).Err())
			r.Eventually(func() bool {
				loaded, err := service.GetS3Credentials(ctx, referenceS3, redisTestAlias)
				return err == nil && loaded == pair
			}, refreshLimit, refreshCheck)

			if !enabled {
				counts, err := client.PubSubNumSub(ctx, notificationTopic).Result()
				r.NoError(err)
				r.Zero(counts[notificationTopic])
			}
		})
	}
}
