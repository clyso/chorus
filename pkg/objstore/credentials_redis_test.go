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
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	redisTestAlias             = "dynamic"
	redisTestID                = "dynamic-ID"
	redisTestSecret            = "dynamic-secret"
	concurrentCredentialWrites = 12
	invalidRedisDocument       = "private-invalid-record"
	differentPassword          = "other-synthetic-master-password"
	otherStorage               = "secondary"
)

func redisTestConfig(encrypted bool) *Config {
	return &Config{
		Main: referenceS3,
		Storages: map[string]Storage{
			referenceS3: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &s3.Storage{},
			},
		},
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			MasterPassword:    referencePassword,
			DisableEncryption: !encrypted,
			PollInterval:      slowPoll,
		},
	}
}

func redisTestPair() s3.CredentialsV4 {
	return s3.CredentialsV4{
		AccessKeyID:     redisTestID,
		SecretAccessKey: redisTestSecret,
	}
}

func TestRedisRejectsInvalidCounterBeforeWriting(t *testing.T) {
	cases := []string{
		"not-an-integer",
		"9223372036854775807",
	}
	for _, counter := range cases {
		t.Run(counter, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			client := testutil.SetupRedis(t)
			svc, err := NewCredsSvc(ctx, redisTestConfig(false), client)
			r.NoError(err)

			t.Log("A rejected update must leave both the old record and counter unchanged")
			original := redisTestPair()
			r.NoError(svc.SetS3Credentials(ctx, referenceS3, redisTestAlias, original))
			r.NoError(client.HSet(ctx, redisHashKey, redisHFieldVersion, counter).Err())
			before, err := client.HGetAll(ctx, redisHashKey).Result()
			r.NoError(err)

			updated := original
			updated.SecretAccessKey = "replacement"
			err = svc.SetS3Credentials(ctx, referenceS3, redisTestAlias, updated)
			r.Error(err)
			r.NotContains(err.Error(), updated.SecretAccessKey)
			after, err := client.HGetAll(ctx, redisHashKey).Result()
			r.NoError(err)
			r.Equal(before, after)
		})
	}
}

func TestRedisCredentialSnapshots(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	pair := redisTestPair()
	service, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	r.NoError(service.SetS3Credentials(ctx, referenceS3, dynamicAlias, pair))

	t.Log("Rejecting an unreadable snapshot as a whole and retaining the last known alias")
	field := credsToRedisField(dom.S3, referenceS3, dynamicAlias)
	badField := credsToRedisField(dom.S3, referenceS3, invalidRedisDocument)
	r.NoError(client.HSet(ctx, redisHashKey, badField, invalidRedisDocument, redisHFieldVersion, 2).Err())
	r.NoError(client.HDel(ctx, redisHashKey, field).Err())
	err = service.sync(ctx)
	r.Error(err)
	r.NotContains(err.Error(), invalidRedisDocument)
	current, err := service.GetS3Credentials(ctx, referenceS3, dynamicAlias)
	r.NoError(err)
	r.Equal(pair, current)

	t.Log("Repairing the bad entry publishes the pending removal at the same version")
	r.NoError(client.HDel(ctx, redisHashKey, badField).Err())
	r.NoError(service.sync(ctx))
	r.Empty(service.ListUsers(referenceS3))
	_, _, err = service.FindS3Credentials(ctx, referenceS3, pair.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)

	t.Log("A reference to a provider absent from this replica fails only when used")
	missing := s3.CredentialsV4{
		AccessKeyID:     "missing",
		SecretAccessKey: "${undeclared:private-path}",
	}
	raw, err := json.Marshal(missing)
	r.NoError(err)
	r.NoError(client.HSet(ctx, redisHashKey, field, raw, redisHFieldVersion, 3).Err())
	r.NoError(service.sync(ctx))

	_, err = service.GetS3Credentials(ctx, referenceS3, dynamicAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), "private-path")

	r.NoError(service.SetS3Credentials(ctx, referenceS3, redisTestAlias, pair))
	current, err = service.GetS3Credentials(ctx, referenceS3, redisTestAlias)
	r.NoError(err)
	r.Equal(pair, current)

	t.Log("Dropping the Redis hash removes its aliases without a provider read")
	r.NoError(client.Del(ctx, redisHashKey).Err())
	r.NoError(service.sync(ctx))
	r.Empty(service.ListUsers(referenceS3))
}

func TestRedisStaticPrecedence(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	inline := redisTestPair()
	config.Storages[referenceS3].S3.Credentials = map[string]s3.CredentialsV4{
		referenceAlias: inline,
	}
	shadow := s3.CredentialsV4{
		AccessKeyID:     "old-id",
		SecretAccessKey: "old-secret",
	}
	encoded, err := json.Marshal(shadow)
	r.NoError(err)
	field := credsToRedisField(dom.S3, referenceS3, referenceAlias)
	r.NoError(client.HSet(ctx, redisHashKey, field, encoded, redisHFieldVersion, 1).Err())

	t.Log("A newly configured static alias must also suppress the Redis access ID")
	service, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	r.Equal([]string{referenceAlias}, service.ListUsers(referenceS3))
	_, _, err = service.FindS3Credentials(ctx, referenceS3, shadow.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
	user, actual, err := service.FindS3Credentials(ctx, referenceS3, inline.AccessKeyID)
	r.NoError(err)
	r.Equal(referenceAlias, user)
	r.Equal(inline, actual)
}

func TestEncryptedStartupPreservesPlaintextHash(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	writer, err := NewCredsSvc(ctx, redisTestConfig(false), client)
	r.NoError(err)
	r.NoError(writer.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair()))
	before, err := client.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)

	t.Log("A failed encrypted startup cannot add a new salt to plaintext data")
	_, err = NewCredsSvc(ctx, redisTestConfig(true), client)
	r.ErrorIs(err, dom.ErrInternal)
	after, err := client.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)
	r.Equal(before, after)
}

func TestRedisVerifiesShadowedRecords(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)

	t.Log("Starting a misconfigured replica before the first encrypted write")
	config := redisTestConfig(true)
	config.DynamicCredentials.MasterPassword = differentPassword
	config.Storages[referenceS3].S3.Credentials = map[string]s3.CredentialsV4{
		referenceAlias: redisTestPair(),
	}
	replica, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)

	writer, err := NewCredsSvc(ctx, redisTestConfig(true), client)
	r.NoError(err)
	r.NoError(writer.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair()))
	before, err := client.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)

	t.Log("An inline override must not allow a second master password into the same Redis hash")
	err = replica.SetS3Credentials(ctx, referenceS3, dynamicAlias, redisTestPair())
	r.ErrorIs(err, dom.ErrInternal)
	after, err := client.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)
	r.Equal(before, after)
	r.Equal([]string{referenceAlias}, replica.ListUsers(referenceS3))

	t.Log("A replica serving a different storage still needs to read the complete snapshot")
	config.Storages = map[string]Storage{
		otherStorage: {
			CommonConfig: CommonConfig{Type: dom.S3},
			S3:           &s3.Storage{},
		},
	}
	config.Main = otherStorage
	_, err = NewCredsSvc(ctx, config, client)
	r.ErrorIs(err, dom.ErrInternal)
	config.DynamicCredentials.DisableEncryption = true
	_, err = NewCredsSvc(ctx, config, client)
	r.ErrorIs(err, dom.ErrInternal)

	config.DynamicCredentials.DisableEncryption = false
	config.DynamicCredentials.MasterPassword = referencePassword
	reader, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	r.Empty(reader.ListAllUsers())
}

func TestRedisSaltReplacement(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	first, err := NewCredsSvc(ctx, redisTestConfig(true), client)
	r.NoError(err)
	r.NoError(first.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair()))

	t.Log("A new deployment can replace the hash and start again at version one")
	r.NoError(client.Del(ctx, redisHashKey).Err())
	second, err := NewCredsSvc(ctx, redisTestConfig(true), client)
	r.NoError(err)
	current := redisTestPair()
	current.AccessKeyID = "replacement-id"
	r.NoError(second.SetS3Credentials(ctx, referenceS3, dynamicAlias, current))

	t.Log("The next periodic check must compare salts even when the version is unchanged")
	r.NoError(first.sync(ctx))
	r.Error(first.HasUser(referenceS3, referenceAlias))
	got, err := first.GetS3Credentials(ctx, referenceS3, dynamicAlias)
	r.NoError(err)
	r.Equal(current, got)

	t.Log("The original replica must use the current salt on the next write")
	r.NoError(first.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair()))
	r.NoError(second.sync(ctx))
	got, err = second.GetS3Credentials(ctx, referenceS3, referenceAlias)
	r.NoError(err)
	r.Equal(redisTestPair(), got)
}

// An EXEC can succeed on the server while the reply fails to reach Chorus.
type lostCommitReply struct {
	armed atomic.Bool
}

func (h *lostCommitReply) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *lostCommitReply) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *lostCommitReply) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, commands []redis.Cmder) error {
		if err := next(ctx, commands); err != nil {
			return err
		}
		for _, cmd := range commands {
			if cmd.Name() == "exec" && h.armed.CompareAndSwap(true, false) {
				return fmt.Errorf("lost commit reply: %s", invalidRedisDocument)
			}
		}
		return nil
	}
}

func TestRedisUnknownWriteResult(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	failure := &lostCommitReply{}
	client.AddHook(failure)
	service, err := NewCredsSvc(ctx, redisTestConfig(false), client)
	r.NoError(err)

	t.Log("Reconciling an uncertain result without silently replaying a write")
	failure.armed.Store(true)
	err = service.SetS3Credentials(ctx, referenceS3, referenceAlias, redisTestPair())
	r.Error(err)
	r.NotContains(err.Error(), invalidRedisDocument)
	r.False(failure.armed.Load())
	r.NoError(service.sync(ctx))
	got, err := service.GetS3Credentials(ctx, referenceS3, referenceAlias)
	r.NoError(err)
	r.Equal(redisTestPair(), got)
	r.Equal("1", client.HGet(ctx, redisHashKey, redisHFieldVersion).Val())
}

func TestConcurrentCredentialReplicas(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)

	first, err := NewCredsSvc(ctx, redisTestConfig(false), client)
	r.NoError(err)
	second, err := NewCredsSvc(ctx, redisTestConfig(false), client)
	r.NoError(err)

	t.Log("Issuing independent updates from two replicas while both refresh")
	var jobs errgroup.Group
	for i := range concurrentCredentialWrites {
		writer := first
		if i%2 == 1 {
			writer = second
		}

		user := strconv.Itoa(i)
		jobs.Go(func() error {
			pair := redisTestPair()
			pair.AccessKeyID = user
			return writer.SetS3Credentials(ctx, referenceS3, user, pair)
		})
		jobs.Go(func() error { return writer.sync(ctx) })
	}

	r.NoError(jobs.Wait())
	r.NoError(first.sync(ctx))
	r.NoError(second.sync(ctx))
	r.Len(first.ListUsers(referenceS3), concurrentCredentialWrites)
	r.Equal(first.ListUsers(referenceS3), second.ListUsers(referenceS3))
	r.Equal(strconv.Itoa(concurrentCredentialWrites), client.HGet(ctx, redisHashKey, redisHFieldVersion).Val())
}

func TestRedisCredentialFields(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	service, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)

	t.Log("An unknown type must invalidate the snapshot without exposing its contents")
	r.NoError(client.HSet(ctx, redisHashKey, "unknown:primary:private", invalidRedisDocument, redisHFieldVersion, 1).Err())
	err = service.sync(ctx)
	r.ErrorIs(err, dom.ErrInternal)
	r.NotContains(err.Error(), "private")
	r.Empty(service.ListUsers(referenceS3))

	t.Log("A storage name containing the field delimiter cannot define an unambiguous Redis key")
	ambiguous := "primary:other"
	config = redisTestConfig(false)
	config.Storages[ambiguous] = config.Storages[referenceS3]
	r.NoError(client.Del(ctx, redisHashKey).Err())
	another, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	err = another.SetS3Credentials(ctx, ambiguous, redisTestAlias, redisTestPair())
	r.ErrorIs(err, dom.ErrInvalidArg)
	fields, err := client.HLen(ctx, redisHashKey).Result()
	r.NoError(err)
	r.Zero(fields)
}
