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

package credentials

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/test/env"
)

const (
	redisComponent      = "metadata"
	redisStorage        = "primary"
	redisUser           = "operator"
	redisDatabase       = 5
	redisReader         = "poll-only"
	redisReaderPassword = "test-reader-password"
	redisMasterPassword = "synthetic-redis-master-password"
	publishedHash       = "chorus:dynamic_creds"
	publishedUser       = "S3:primary:operator"
	publishedTopic      = "__keyspace@5__:chorus:dynamic_creds"
	notificationSetting = "notify-keyspace-events"
	keyspaceHashEvents  = "Kghxe"
	reconnectLimit      = 8 * time.Second
	eventCheckInterval  = 20 * time.Millisecond
	fallbackInterval    = 200 * time.Millisecond
	eventOnlyInterval   = time.Hour
	concurrentUsers     = 12
)

func startRedis(t *testing.T) *redis.Client {
	t.Helper()
	r := require.New(t)
	ctx := context.WithoutCancel(t.Context())
	environment, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		redisComponent: env.AsRedis(env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()),
	})
	r.NoError(err)
	t.Cleanup(func() {
		r.NoError(environment.Terminate(ctx))
	})

	config, err := environment.GetRedisAccessConfig(redisComponent)
	r.NoError(err)
	client := redis.NewClient(&redis.Options{
		Addr:     config.Host.LocalAddress(config.Port),
		Password: config.Password,
		DB:       redisDatabase,
	})
	t.Cleanup(func() {
		r.NoError(client.Close())
	})
	return client
}

func redisConfig(interval time.Duration, notifications bool) *objstore.Config {
	return &objstore.Config{
		Main: redisStorage,
		Storages: map[string]objstore.Storage{
			redisStorage: {
				CommonConfig: objstore.CommonConfig{Type: dom.S3},
				S3:           &s3.Storage{},
			},
		},
		DynamicCredentials: objstore.DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			Notifications:     notifications,
			PollInterval:      interval,
		},
	}
}

func waitForRedisPair(t *testing.T, service objstore.CredsService, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)
	r.Eventually(func() bool {
		value, err := service.GetS3Credentials(t.Context(), redisStorage, redisUser)
		return err == nil && value == pair
	}, reconnectLimit, eventCheckInterval)
}

func TestRedisCredentialRefresh(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := startRedis(t)

	t.Log("Enabling events only on this disposable Redis instance, with a non-default metadata DB")
	r.NoError(client.ConfigSet(ctx, notificationSetting, keyspaceHashEvents).Err())
	writer, err := objstore.NewCredsSvc(ctx, redisConfig(eventOnlyInterval, false), client)
	r.NoError(err)
	reader, err := objstore.NewCredsSvc(ctx, redisConfig(eventOnlyInterval, true), client)
	r.NoError(err)
	r.Eventually(func() bool {
		counts, err := client.PubSubNumSub(ctx, publishedTopic).Result()
		return err == nil && counts[publishedTopic] == 1
	}, reconnectLimit, eventCheckInterval)

	t.Log("The reader subscribes to this database and hash only")
	channels, err := client.PubSubChannels(ctx, "*").Result()
	r.NoError(err)
	r.Equal([]string{publishedTopic}, channels)
	patterns, err := client.PubSubNumPat(ctx).Result()
	r.NoError(err)
	r.Zero(patterns)

	t.Log("The reader observes management updates long before its one-hour polling interval")
	pair := s3.CredentialsV4{
		AccessKeyID:     "original-id",
		SecretAccessKey: "original-key",
	}
	r.NoError(writer.SetS3Credentials(ctx, redisStorage, redisUser, pair))
	waitForRedisPair(t, reader, pair)

	t.Log("A same-version change reloads on a hash event")
	pair.SecretAccessKey = "event-key"
	raw, err := json.Marshal(pair)
	r.NoError(err)
	r.NoError(client.HSet(ctx, publishedHash, publishedUser, raw).Err())
	waitForRedisPair(t, reader, pair)

	t.Log("A dropped connection must reread the hash even with events disabled and no new version")
	r.NoError(client.ConfigSet(ctx, notificationSetting, "").Err())
	pair.SecretAccessKey = "reconnect-key"
	raw, err = json.Marshal(pair)
	r.NoError(err)
	r.NoError(client.HSet(ctx, publishedHash, publishedUser, raw).Err())
	killed, err := client.ClientKillByFilter(ctx, "TYPE", "pubsub").Result()
	r.NoError(err)
	r.EqualValues(1, killed)
	waitForRedisPair(t, reader, pair)

	t.Log("Silent connections and subscribers denied by ACLs both retain version polling")
	silent, err := objstore.NewCredsSvc(ctx, redisConfig(fallbackInterval, true), client)
	r.NoError(err)
	restricted := pollingClient(t, client)
	polling, err := objstore.NewCredsSvc(ctx, redisConfig(fallbackInterval, true), restricted)
	r.NoError(err)
	r.Eventually(func() bool {
		counts, err := client.PubSubNumSub(ctx, publishedTopic).Result()
		return err == nil && counts[publishedTopic] == 2
	}, reconnectLimit, eventCheckInterval)

	pair.SecretAccessKey = "poll-key"
	r.NoError(writer.SetS3Credentials(ctx, redisStorage, redisUser, pair))
	waitForRedisPair(t, silent, pair)
	waitForRedisPair(t, polling, pair)

	t.Log("Re-enabling events during a burst from two management replicas")
	r.NoError(client.ConfigSet(ctx, notificationSetting, keyspaceHashEvents).Err())

	expected := slices.Grow([]string{redisUser}, concurrentUsers)
	var writers errgroup.Group
	for i := range concurrentUsers {
		alias := strconv.Itoa(i)
		expected = append(expected, alias)
		replica := writer
		if i%2 == 1 {
			replica = silent
		}

		writers.Go(func() error {
			credential := s3.CredentialsV4{
				AccessKeyID:     alias,
				SecretAccessKey: pair.SecretAccessKey,
			}
			return replica.SetS3Credentials(ctx, redisStorage, alias, credential)
		})
	}

	r.NoError(writers.Wait())

	t.Log("The event subscriber and poll-only client both see every committed alias")
	for _, replica := range []objstore.CredsService{
		reader,
		polling,
	} {
		r.Eventually(func() bool {
			return len(replica.ListUsers(redisStorage)) == len(expected)
		}, reconnectLimit, eventCheckInterval)
		r.ElementsMatch(expected, replica.ListUsers(redisStorage))
	}
}

func TestEncryptedPollingWithReadAccess(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := startRedis(t)
	config := redisConfig(fallbackInterval, false)
	config.DynamicCredentials.DisableEncryption = false
	config.DynamicCredentials.MasterPassword = redisMasterPassword

	t.Log("Starting an encrypted reader with only the original HGET and HGETALL grants")
	reader, err := objstore.NewCredsSvc(ctx, config, pollingClient(t, client))
	r.NoError(err)
	writer, err := objstore.NewCredsSvc(ctx, config, client)
	r.NoError(err)

	t.Log("The first update creates the salt alongside the encrypted credential")
	pair := s3.CredentialsV4{
		AccessKeyID:     "polling-operator",
		SecretAccessKey: "synthetic-first-secret",
	}
	r.NoError(writer.SetS3Credentials(ctx, redisStorage, redisUser, pair))
	waitForRedisPair(t, reader, pair)

	t.Log("Rotation preserves the same read permissions")
	pair.SecretAccessKey = "synthetic-rotated-secret"
	r.NoError(writer.SetS3Credentials(ctx, redisStorage, redisUser, pair))
	waitForRedisPair(t, reader, pair)
}

func pollingClient(t *testing.T, admin *redis.Client) *redis.Client {
	t.Helper()
	r := require.New(t)
	r.NoError(admin.ACLSetUser(t.Context(), redisReader,
		"on",
		">"+redisReaderPassword,
		"~"+publishedHash,
		"+select",
		"+hgetall",
		"+hget",
	).Err())

	client := redis.NewClient(&redis.Options{
		Addr:     admin.Options().Addr,
		DB:       redisDatabase,
		Username: redisReader,
		Password: redisReaderPassword,
	})
	t.Cleanup(func() {
		r.NoError(client.Close())
	})
	return client
}
