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
	"encoding/base64"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/vault"
)

const (
	observedMaxStale        = 5 * time.Hour
	managedMaxStale         = 2 * time.Hour
	sharedPollTimeout       = 2 * time.Second
	sharedPollInterval      = 10 * time.Millisecond
	providerRequestBuffer   = 5 // Leave room to observe unexpected extra requests.
	inlineProviderStorage   = "inline"
	legacyProviderStorage   = "legacy"
	identityListRepetitions = 16
	redisSecret             = "synthetic-redis-key"
	namedProviderStorage    = "explicit"
	redisHGetArgumentCount  = 3 // HGET hash field
)

const (
	providerStorage       = "source"
	providerDestination   = "destination"
	providerAlias         = "backup"
	providerPassword      = "test-only-passphrase"
	providerAccessKey     = "test-key"
	providerSecret        = "test-value"
	rotatedProviderSecret = "rotated-value"

	// Keep the background poller out of tests that advance the view explicitly.
	manualRedisPollInterval = time.Hour
)

// A fast refresh on a shared Redis hash must preserve each storage's own age limit and write permissions.
func TestNamedCredentialProvidersRuntime(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)
	r.NoError(redisClient.FlushDB(ctx).Err())

	writes := &credentialMutationCounter{}
	redisClient.AddHook(credentialCommandHook(writes.observe))

	t.Log("start two read-only storages and a writable storage on one Redis hash")
	var conf providerTestConfig
	r.NoError(yaml.Unmarshal([]byte(`
credentialProviders:
  observed:
    type: redis
    disableEncryption: true
    pollInterval: 1h
    maxStale: 5h
  managed:
    type: redis
    mode: readWrite
    disableEncryption: true
    pollInterval: 10ms
    maxStale: 2h
storage:
  main: source
  storages:
    source:
      type: S3
      credentialProvider: observed
    peer:
      type: S3
      credentialProvider: observed
    target:
      type: S3
      credentialProvider: managed
`), &conf))

	svc, err := NewCredsSvcWithProviders(ctx, &conf.Storage, conf.CredentialProviders, redisClient)
	r.NoError(err)

	source := svc.views[providerStorage].source
	r.Same(source, svc.views["peer"].source)
	r.Same(source, svc.views["target"].source, "Redis profiles share a single refresh for their hash")

	r.Equal(observedMaxStale, svc.views[providerStorage].maxStale)
	r.Equal(observedMaxStale, svc.views["peer"].maxStale)
	r.Equal(managedMaxStale, svc.views["target"].maxStale)

	reader := source.reader.(*redisCredentialProvider)
	r.Equal(managedMaxStale, reader.fullInterval)
	r.Equal(sharedPollInterval, reader.settings.PollInterval, "use the shortest active profile interval")

	// Wait for the poller's initial snapshot. Only a later poll can discover the external write.
	t.Log("wait for the initial empty Redis snapshot")
	r.Eventually(func() bool {
		identities, err := svc.ListUserIdentities(providerStorage)
		return err == nil && len(identities) == 0
	}, sharedPollTimeout, sharedPollInterval)

	t.Log("verify that the read-only profiles leave the hash untouched")
	sourcePair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}

	for _, name := range []string{
		providerStorage,
		"peer",
	} {
		r.ErrorIs(svc.SetS3Credentials(ctx, name, providerAlias, sourcePair), dom.ErrCredentialsReadOnly)
	}
	r.Zero(writes.count.Load(), "read-only startup, refresh and rejected writes must leave Redis unchanged")

	t.Log("publish a source credential outside Chorus and wait for the shared poller")
	r.NoError(redisClient.HSet(ctx, redisHashKey,
		redisHFieldVersion, 1,
		credsToRedisField(dom.S3, providerStorage, providerAlias), redisS3JSON(t, sourcePair),
	).Err())

	r.Eventually(func() bool {
		got, err := svc.GetS3Credentials(providerStorage, providerAlias)
		return err == nil && got == sourcePair
	}, sharedPollTimeout, sharedPollInterval, "shared Redis polling uses the shortest active profile interval")

	t.Log("write a different pair for the same alias through the managed profile")
	targetPair := s3.CredentialsV4{
		AccessKeyID:     "target-key",
		SecretAccessKey: "target-value",
	}
	r.NoError(svc.SetS3Credentials(ctx, "target", providerAlias, targetPair))

	t.Log("check that the shared refresh kept both pairs separate and the peer empty")
	got, err := svc.GetS3Credentials("target", providerAlias)
	r.NoError(err)
	r.True(got == targetPair, "the target must return the managed pair")

	got, err = svc.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(got == sourcePair, "the target write must preserve the source pair")

	_, err = svc.GetS3Credentials("peer", providerAlias)
	r.ErrorIs(err, dom.ErrNotFound, "a shared provider preserves individual storage scopes")
}

func TestCredentialProvidersReadPair(t *testing.T) {
	pair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}

	t.Run("inline", func(t *testing.T) {
		r := require.New(t)

		t.Log("read the configured alias directly")
		records := map[string]credentialRecord{
			providerAlias: {
				pair: credentialPair{s3: pair},
			},
		}
		reader := configCredentialProvider{
			providerStorage: {records: records},
		}

		record, err := reader.readPair(t.Context(), providerStorage, providerAlias)
		r.NoError(err)
		r.True(record.pair.s3 == pair, "the targeted read must return the requested pair")
	})

	t.Run("redis", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		redisClient := testutil.SetupRedis(t)
		r.NoError(redisClient.FlushDB(ctx).Err())

		salt := []byte(credentialTestSalt)
		encoded := strconv.Itoa(kdfParallelism) + ":" + base64.StdEncoding.EncodeToString(salt)

		reader := &redisCredentialProvider{
			client:   redisClient,
			settings: RedisCredentialConfig{MasterPassword: providerPassword},
			scopes: map[string]redisCredentialScope{
				providerStorage: {kind: dom.S3},
			},
		}

		t.Log("store an encrypted credential beside a malformed sibling")
		key := deriveKey(providerPassword, salt, kdfParallelism)
		raw, err := encryptCredential(pair, key)
		r.NoError(err)

		field := credsToRedisField(dom.S3, providerStorage, providerAlias)
		r.NoError(redisClient.HSet(ctx, redisHashKey,
			redisHFieldSalt, encoded,
			field, raw,
			credsToRedisField(dom.S3, providerStorage, "unrelated"), "invalid test record",
		).Err())

		// Record only command names and hash fields, never the values.
		var fields []string
		var unexpected []string
		redisClient.AddHook(credentialCommandHook(func(cmd redis.Cmder) {
			name, ok := credentialHashField(cmd)
			if !ok {
				unexpected = append(unexpected, cmd.Name())
				return
			}

			fields = append(fields, name)
		}))

		t.Log("read only the requested Redis field and the encryption salt")
		record, err := reader.readPair(ctx, providerStorage, providerAlias)
		r.NoError(err, "a malformed sibling must not block a targeted read")
		r.True(record.pair.s3 == pair, "the targeted read must return the requested pair")

		r.Empty(unexpected, "a targeted read must only use HGET")
		r.ElementsMatch([]string{
			field,
			redisHFieldSalt,
		}, fields)
	})

	t.Run("vault", func(t *testing.T) {
		r := require.New(t)

		requests := make(chan string, providerRequestBuffer)
		cfg := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
			requests <- req.Method + " " + req.URL.Path
			if req.URL.Path != "/v1/chorus-kv/data/credentials/S3/source/backup" {
				http.NotFound(w, req)
				return
			}
			writeVaultReply(t, w, 1, s3CredentialDocument(pair))
		})

		client, err := vault.NewKVClient(cfg.Address, cfg.CAFile, cfg.TokenFile, cfg.RequestTimeout)
		r.NoError(err)

		reader := vaultCredentialProvider{
			client: client,
			mount:  unitVaultMount,
			path: VaultStoragePath{
				Prefix:      unitVaultPrefix,
				StorageType: dom.S3,
				StorageName: providerStorage,
			},
		}

		t.Log("verify a single data request to the typed Vault path")
		record, err := reader.readPair(t.Context(), providerStorage, providerAlias)
		r.NoError(err)
		r.True(record.pair.s3 == pair, "the targeted read must return the requested pair")

		r.Len(requests, 1, "a targeted read needs only one data request")
		r.Equal("GET /v1/chorus-kv/data/credentials/S3/source/backup", <-requests)
	})
}

// A read-only service may start before the first writer has created the encryption salt.
func TestCredentialProviderAccessMode(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)
	r.NoError(redisClient.FlushDB(ctx).Err())

	writes := &credentialMutationCounter{}
	redisClient.AddHook(credentialCommandHook(writes.observe))

	pair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}

	provider := CredentialProviderConfig{
		Type:  CredentialProviderRedis,
		Mode:  CredentialReadOnly,
		Redis: &RedisCredentialConfig{MasterPassword: providerPassword},
	}

	conf := &Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			providerStorage: {
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: "observed",
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			},
		},
	}

	providers := CredentialProviders{"observed": provider}

	t.Log("start the read-only profile against an empty Redis hash")
	readOnly, err := NewCredsSvcWithProviders(ctx, conf, providers, redisClient)
	r.NoError(err)

	reader := readOnly.views[providerStorage].source
	r.NoError(reader.refresh(ctx))

	r.ErrorIs(readOnly.SetS3Credentials(ctx, providerStorage, providerAlias, pair), dom.ErrCredentialsReadOnly)
	r.Zero(writes.count.Load())

	hasSalt, err := redisClient.HExists(ctx, redisHashKey, redisHFieldSalt).Result()
	r.NoError(err)
	r.False(hasSalt, "the reader must not initialize a salt")

	t.Log("create the encrypted credential from a second instance with write access")
	provider.Mode = CredentialReadWrite
	writerProviders := CredentialProviders{"observed": provider}

	writer, err := NewCredsSvcWithProviders(ctx, conf, writerProviders, redisClient)
	r.NoError(err)

	r.NoError(writer.SetS3Credentials(ctx, providerStorage, providerAlias, pair))

	got, err := writer.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(got == pair, "the writer must verify the encrypted pair")

	hasSalt, err = redisClient.HExists(ctx, redisHashKey, redisHFieldSalt).Result()
	r.NoError(err)
	r.True(hasSalt)
	r.Positive(writes.count.Load(), "the same hook must observe writes from the writable instance")

	t.Log("refresh the reader and resolve the writer's pair by access key")
	r.NoError(reader.refresh(ctx))

	gotAlias, got, err := readOnly.FindS3Credentials(providerStorage, pair.AccessKeyID)
	r.NoError(err)
	r.Equal(providerAlias, gotAlias)
	r.True(got == pair, "the reader must see the writer's pair")

	t.Log("remove the alias in Redis and refresh the read-only instance")
	tx := redisClient.TxPipeline()
	tx.HDel(ctx, redisHashKey, credsToRedisField(dom.S3, providerStorage, providerAlias))
	tx.HIncrBy(ctx, redisHashKey, redisHFieldVersion, 1)
	_, err = tx.Exec(ctx)
	r.NoError(err)

	r.NoError(reader.refresh(ctx))
	_, _, err = readOnly.FindS3Credentials(providerStorage, pair.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
}

func TestRedisCredentialTransactionDenied(t *testing.T) {
	for _, denied := range [][]string{
		{"HSET"},
		{"HINCRBY"},
		{"MULTI"},
		{
			"MULTI",
			"HINCRBY",
		},
	} {
		t.Run(strings.Join(denied, "_and_"), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			db := miniredis.RunT(t)
			redisClient := redis.NewClient(&redis.Options{Addr: db.Addr()})
			t.Cleanup(func() { r.NoError(redisClient.Close()) })

			original := s3.CredentialsV4{
				AccessKeyID:     providerAccessKey,
				SecretAccessKey: providerSecret,
			}
			svc, before := seedEncryptedRedisCredential(t, redisClient, original)

			// Simulate the queued replies without leaving a live transaction in miniredis.
			// If MULTI itself fails, miniredis runs each permitted hash command independently.
			multiDenied := slices.Contains(denied, "MULTI")
			execSeen := make(chan struct{})
			db.Server().SetPreHook(func(peer *server.Peer, cmd string, _ ...string) bool {
				if slices.Contains(denied, cmd) {
					peer.WriteError("NOPERM no permission to run " + cmd)
					return true
				}

				if cmd == "EXEC" {
					close(execSeen)
				}
				if multiDenied {
					return false
				}

				switch cmd {
				case "MULTI":
					peer.WriteOK()
				case "HSET", "HINCRBY":
					peer.WriteInline("QUEUED")
				case "EXEC":
					peer.WriteError("EXECABORT Transaction discarded because of previous errors.")
				default:
					return false
				}
				return true
			})

			t.Logf("rotate the secret with %s denied", strings.Join(denied, " and "))
			replacement := s3.CredentialsV4{
				AccessKeyID:     original.AccessKeyID,
				SecretAccessKey: rotatedProviderSecret,
			}
			err := svc.SetS3Credentials(ctx, providerStorage, providerAlias, replacement)
			r.ErrorIs(err, dom.ErrCredentialsWriteDenied)

			// The client may return on the MULTI error before Redis finishes the pipeline.
			awaitSignal(t, execSeen)

			t.Log("compare the stored fields with the cached pair after EXEC")
			after, err := redisClient.HGetAll(ctx, redisHashKey).Result()
			r.NoError(err)

			got, err := svc.GetS3Credentials(providerStorage, providerAlias)
			if !multiDenied {
				r.True(maps.Equal(before, after), "EXECABORT must leave the entire credential hash intact")
				r.NoError(err)
				r.True(got == original, "a confirmed abort preserves the verified pair")
				return
			}

			field := credsToRedisField(dom.S3, providerStorage, providerAlias)
			r.True(before[field] != after[field], "Redis must have stored the replacement ciphertext")
			r.ErrorIs(err, dom.ErrCredentialsUnavailable, "HSET ran outside the transaction")

			if !slices.Contains(denied, "HINCRBY") {
				r.NotEqual(before[redisHFieldVersion], after[redisHFieldVersion])
				return
			}

			t.Log("refresh immediately after HSET succeeded without a version increment")
			r.Equal(before[redisHFieldVersion], after[redisHFieldVersion])
			r.NoError(svc.views[providerStorage].source.refresh(ctx))

			got, err = svc.GetS3Credentials(providerStorage, providerAlias)
			r.NoError(err)
			r.True(got == replacement, "refresh must recover the committed replacement")
		})
	}
}

func seedEncryptedRedisCredential(t *testing.T, redisClient redis.UniversalClient, original s3.CredentialsV4) (*credsSvc, map[string]string) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	conf := &Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			providerStorage: {
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: "managed",
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			},
		},
	}

	providers := CredentialProviders{
		"managed": {
			Type:  CredentialProviderRedis,
			Mode:  CredentialReadWrite,
			Redis: &RedisCredentialConfig{MasterPassword: providerPassword},
		},
	}

	// Only the setter should refresh the view until we inspect the result.
	pollCtx, stopPolling := context.WithCancel(ctx)
	svc, err := NewCredsSvcWithProviders(pollCtx, conf, providers, redisClient)
	stopPolling()
	r.NoError(err)

	t.Log("store and verify an encrypted pair before rotating the secret")
	r.NoError(svc.SetS3Credentials(ctx, providerStorage, providerAlias, original))

	got, err := svc.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(got == original, "the original pair must remain available")

	before, err := redisClient.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)
	r.NotEmpty(before[redisHFieldSalt])

	field := credsToRedisField(dom.S3, providerStorage, providerAlias)
	r.NotEmpty(before[field])
	r.False(strings.Contains(before[field], original.SecretAccessKey), "the Redis field must not contain the plaintext secret")

	return svc, before
}

type redisWriteCancellationCase struct {
	name         string
	failSaltRead bool
	afterExec    bool
}

// Before EXEC the old pair is safe to use. After a lost reply we must verify what Redis committed.
func TestRedisCredentialWriteCancellation(t *testing.T) {
	for _, tt := range []redisWriteCancellationCase{
		{
			name:         "canceledSaltRead",
			failSaltRead: true,
		},
		{
			name: "canceledAfterSaltRead",
		},
		{
			name:      "canceledAfterExec",
			afterExec: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			redisClient := testutil.SetupRedis(t)
			r.NoError(redisClient.FlushDB(ctx).Err())

			original := s3.CredentialsV4{
				AccessKeyID:     providerAccessKey,
				SecretAccessKey: providerSecret,
			}
			svc, before := seedEncryptedRedisCredential(t, redisClient, original)

			t.Log("rotate the secret and cancel at the selected Redis operation")
			writeCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			hook := &cancelRedisWriteHook{
				cancel:       cancel,
				failSaltRead: tt.failSaltRead,
				afterExec:    tt.afterExec,
			}
			redisClient.AddHook(hook)

			replacement := s3.CredentialsV4{
				AccessKeyID:     original.AccessKeyID,
				SecretAccessKey: rotatedProviderSecret,
			}
			writeErr := svc.SetS3Credentials(writeCtx, providerStorage, providerAlias, replacement)
			r.ErrorIs(writeCtx.Err(), context.Canceled, "the rotation must reach the selected cancellation point")

			t.Log("check whether the transaction ran and whether the cached pair is still usable")
			after, err := redisClient.HGetAll(ctx, redisHashKey).Result()
			r.NoError(err)

			if tt.afterExec {
				r.Equal(1, hook.transactions)
				r.ErrorIs(writeErr, dom.ErrCredentialsUnavailable)
				r.NotEqual(before[redisHFieldVersion], after[redisHFieldVersion])

				field := credsToRedisField(dom.S3, providerStorage, providerAlias)
				r.True(before[field] != after[field], "Redis must have stored the replacement ciphertext")

				_, err = svc.GetS3Credentials(providerStorage, providerAlias)
				r.ErrorIs(err, dom.ErrCredentialsUnavailable, "a lost EXEC reply leaves the result unverified")

				t.Log("refresh the view after the committed rotation")
				r.NoError(svc.views[providerStorage].source.refresh(ctx))

				got, err := svc.GetS3Credentials(providerStorage, providerAlias)
				r.NoError(err)
				r.True(got == replacement, "refresh must recover the committed replacement")
				return
			}

			r.Zero(hook.transactions, "cancellation during the salt lookup must prevent EXEC")
			r.ErrorIs(writeErr, context.Canceled)
			r.NotErrorIs(writeErr, dom.ErrCredentialsUnavailable)
			r.True(maps.Equal(before, after), "preflight cancellation must leave the entire hash intact")

			got, err := svc.GetS3Credentials(providerStorage, providerAlias)
			r.NoError(err)
			r.True(got == original, "alias lookup must still return the original pair")

			alias, got, err := svc.FindS3Credentials(providerStorage, original.AccessKeyID)
			r.NoError(err)
			r.Equal(providerAlias, alias)
			r.True(got == original, "access-key lookup must still return the original pair")
		})
	}
}

type cancelRedisWriteHook struct {
	cancel       context.CancelFunc
	transactions int
	failSaltRead bool
	afterExec    bool
}

func (h *cancelRedisWriteHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *cancelRedisWriteHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		field, ok := credentialHashField(cmd)
		if h.afterExec || !ok || field != redisHFieldSalt {
			return next(ctx, cmd)
		}

		if err := next(ctx, cmd); err != nil {
			return err
		}

		h.cancel()
		if h.failSaltRead {
			return ctx.Err()
		}
		return nil
	}
}

func (h *cancelRedisWriteHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.transactions++
		err := next(ctx, cmds)
		if err != nil || !h.afterExec {
			return err
		}

		// Redis committed the transaction, but the caller never received its reply.
		h.cancel()
		return ctx.Err()
	}
}

func TestCredentialIdentityListOrder(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)
	r.NoError(redisClient.FlushDB(ctx).Err())

	t.Log("Add a Redis alias that sorts before every inline alias")
	redisUser := UserIdentity{
		Alias:     "alpha",
		AccessKey: "redis-key",
	}

	redisPair := s3.CredentialsV4{
		AccessKeyID:     redisUser.AccessKey,
		SecretAccessKey: providerSecret,
	}
	field := credsToRedisField(dom.S3, legacyProviderStorage, redisUser.Alias)
	r.NoError(redisClient.HSet(ctx, redisHashKey,
		redisHFieldVersion, 1,
		field, redisS3JSON(t, redisPair),
	).Err())

	wantInline := []UserIdentity{
		{
			Alias:     "bravo",
			AccessKey: "bravo-key",
		},
		{
			Alias:     "charlie",
			AccessKey: "charlie-key",
		},
		{
			Alias:     "delta",
			AccessKey: "delta-key",
		},
	}
	wantLegacy := append(slices.Clone(wantInline), redisUser)

	storage := &s3.Storage{
		StorageAddress: validS3.StorageAddress,
		Credentials:    make(map[string]s3.CredentialsV4, len(wantInline)),
	}
	for _, user := range wantInline {
		storage.Credentials[user.Alias] = s3.CredentialsV4{
			AccessKeyID:     user.AccessKey,
			SecretAccessKey: providerSecret,
		}
	}

	inlineSvc, err := NewCredsSvc(ctx, &Config{
		Main: inlineProviderStorage,
		Storages: map[string]Storage{
			inlineProviderStorage: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           storage,
			},
		},
	}, nil)
	r.NoError(err)

	legacySvc, err := NewCredsSvc(ctx, &Config{
		Main: legacyProviderStorage,
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			PollInterval:      manualRedisPollInterval,
		},
		Storages: map[string]Storage{
			legacyProviderStorage: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           storage,
			},
		},
	}, redisClient)
	r.NoError(err)

	t.Log("repeat both listings to catch ordering that depends on map iteration")
	for range identityListRepetitions {
		got, err := inlineSvc.ListUserIdentities(inlineProviderStorage)
		r.NoError(err)
		r.Equal(wantInline, got)

		got, err = legacySvc.ListUserIdentities(legacyProviderStorage)
		r.NoError(err)
		r.Equal(wantLegacy, got, "legacy Redis lists sorted inline aliases first")
	}
}

type redisAliasOverlayCase struct {
	name         string
	storage      string
	stored       s3.CredentialsV4
	wantIncoming s3.CredentialsV4
}

// Legacy storage requests select a user by alias. Incoming S3 requests select a key by ID.
func TestRedisCredentialAliasOverlay(t *testing.T) {
	distinct := s3.CredentialsV4{
		AccessKeyID:     "redis-id",
		SecretAccessKey: redisSecret,
	}
	shared := s3.CredentialsV4{
		AccessKeyID:     unitStaticPair.AccessKeyID,
		SecretAccessKey: redisSecret,
	}

	for _, tt := range []redisAliasOverlayCase{
		{
			name:         "distinctAccessKeys",
			storage:      providerStorage,
			stored:       distinct,
			wantIncoming: distinct,
		},
		{
			name:         "sharedAccessKey",
			storage:      providerStorage,
			stored:       shared,
			wantIncoming: shared,
		},
		{
			name:         "legacyStorageWithColon",
			storage:      "source:archive",
			stored:       shared,
			wantIncoming: unitStaticPair,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			redisClient := testutil.SetupRedis(t)
			r.NoError(redisClient.FlushDB(ctx).Err())

			t.Log("start with the same alias in YAML and Redis")
			field := credsToRedisField(dom.S3, tt.storage, providerAlias)
			before := map[string]string{
				redisHFieldVersion: "1",
				field:              redisS3JSON(t, tt.stored),
			}
			r.NoError(redisClient.HSet(ctx, redisHashKey, before).Err())

			conf := &Config{
				Main: tt.storage,
				DynamicCredentials: DynamicCredentialsConfig{
					Enabled:           true,
					DisableEncryption: true,
					PollInterval:      manualRedisPollInterval,
				},
				Storages: map[string]Storage{tt.storage: yamlTestStorage(providerAlias)},
			}

			svc, err := NewCredsSvc(ctx, conf, redisClient)
			r.NoError(err)

			t.Log("compare outbound alias lookup with incoming access-key lookup")
			pair, err := svc.GetS3Credentials(tt.storage, providerAlias)
			r.NoError(err)
			r.True(pair == unitStaticPair, "inline credentials own the alias")

			alias, pair, err := svc.FindS3Credentials(tt.storage, tt.stored.AccessKeyID)
			r.NoError(err)
			r.Equal(providerAlias, alias)
			r.True(pair == tt.wantIncoming, "incoming requests must use the pair indexed for this storage")

			if tt.stored.AccessKeyID != unitStaticPair.AccessKeyID {
				alias, pair, err = svc.FindS3Credentials(tt.storage, unitStaticPair.AccessKeyID)
				r.NoError(err)
				r.Equal(providerAlias, alias)
				r.True(pair == unitStaticPair, "the inline key must still resolve to the configured pair")
			}

			t.Log("reject an overwrite and verify the Redis hash is unchanged")
			r.ErrorIs(svc.SetS3Credentials(ctx, tt.storage, providerAlias, unitStaticPair), dom.ErrInvalidArg)

			after, err := redisClient.HGetAll(ctx, redisHashKey).Result()
			r.NoError(err)
			r.True(maps.Equal(before, after), "a rejected overwrite must preserve the credentials and version")
		})
	}
}

func TestMixedRedisCredentialStartup(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)
	r.NoError(redisClient.FlushDB(ctx).Err())

	t.Log("seed a legacy storage and a named storage with one unreadable alias")
	legacyPair := s3.CredentialsV4{
		AccessKeyID:     "legacy-test",
		SecretAccessKey: providerSecret,
	}
	healthyPair := s3.CredentialsV4{
		AccessKeyID:     "explicit-test",
		SecretAccessKey: "explicit-value",
	}

	r.NoError(redisClient.HSet(ctx, redisHashKey,
		redisHFieldVersion, 1,
		credsToRedisField(dom.S3, legacyProviderStorage, providerAlias), redisS3JSON(t, legacyPair),
		credsToRedisField(dom.S3, namedProviderStorage, providerAlias), "invalid test record",
		credsToRedisField(dom.S3, namedProviderStorage, "healthy"), redisS3JSON(t, healthyPair),
	).Err())

	conf := &Config{
		Main: legacyProviderStorage,
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			PollInterval:      manualRedisPollInterval,
		},
		Storages: map[string]Storage{
			legacyProviderStorage: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3:           &validS3,
			},
			namedProviderStorage: {
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: "observed",
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			},
		},
	}

	providers := CredentialProviders{
		"observed": {
			Type:  CredentialProviderRedis,
			Redis: &RedisCredentialConfig{DisableEncryption: true},
		},
	}

	svc, err := NewCredsSvcWithProviders(ctx, conf, providers, redisClient)
	r.NoError(err)

	t.Log("verify that the broken named binding leaves legacy discovery available")
	alias, got, err := svc.FindS3Credentials(legacyProviderStorage, legacyPair.AccessKeyID)
	r.NoError(err)
	r.Equal(providerAlias, alias)
	r.True(got == legacyPair, "legacy discovery must return the original pair")

	t.Log("allow targeted reads but block discovery on the incomplete named storage")
	_, err = svc.GetS3Credentials(namedProviderStorage, providerAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	known, err := svc.GetS3Credentials(namedProviderStorage, "healthy")
	r.NoError(err)
	r.True(known == healthyPair, "the named storage must retain its own verified pair")

	_, _, err = svc.FindS3Credentials(namedProviderStorage, known.AccessKeyID)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable, "identity discovery needs the complete store")
}

// Restoring a Redis backup can change a pair without changing the version seen by a replica.
func TestRedisCredentialFullRefreshAfterSameVersionReplacement(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)
	r.NoError(redisClient.FlushDB(ctx).Err())

	t.Log("load the first Redis credential and remember its version")
	field := credsToRedisField(dom.S3, providerStorage, providerAlias)
	first := s3.CredentialsV4{
		AccessKeyID:     "first-key",
		SecretAccessKey: providerSecret,
	}

	r.NoError(redisClient.HSet(ctx, redisHashKey,
		redisHFieldVersion, 1,
		field, redisS3JSON(t, first),
	).Err())

	conf := &Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			providerStorage: {
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: "observed",
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			},
		},
	}

	providers := CredentialProviders{
		"observed": {
			Type: CredentialProviderRedis,
			Redis: &RedisCredentialConfig{
				CredentialCacheConfig: CredentialCacheConfig{
					PollInterval: manualRedisPollInterval,
					MaxStale:     2 * manualRedisPollInterval,
				},
				DisableEncryption: true,
			},
		},
	}

	svc, err := NewCredsSvcWithProviders(ctx, conf, providers, redisClient)
	r.NoError(err)

	source := svc.views[providerStorage].source
	r.NoError(source.refresh(ctx))

	t.Log("replace the pair without incrementing the Redis version")
	second := s3.CredentialsV4{
		AccessKeyID:     "second-key",
		SecretAccessKey: providerSecret,
	}

	r.NoError(redisClient.HSet(ctx, redisHashKey, field, redisS3JSON(t, second)).Err())

	r.NoError(source.refresh(ctx))

	_, _, err = svc.FindS3Credentials(providerStorage, first.AccessKeyID)
	r.NoError(err)

	t.Log("advance to the next full read and retire the original key")
	r.NoError(source.lock.Acquire(ctx, 1))
	store := source.reader.(*redisCredentialProvider)
	store.lastFullRead = store.lastFullRead.Add(-store.fullInterval)
	source.lock.Release(1)

	r.NoError(source.refresh(ctx))

	_, _, err = svc.FindS3Credentials(providerStorage, first.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)

	_, _, err = svc.FindS3Credentials(providerStorage, second.AccessKeyID)
	r.NoError(err)
}

func credentialHashField(cmd redis.Cmder) (string, bool) {
	args := cmd.Args()
	if cmd.Name() != "hget" || len(args) != redisHGetArgumentCount || args[1] != redisHashKey {
		return "", false
	}

	field, ok := args[2].(string)
	return field, ok
}

type credentialCommandHook func(redis.Cmder)

func (h credentialCommandHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h credentialCommandHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h(cmd)
		return next(ctx, cmd)
	}
}

func (h credentialCommandHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			h(cmd)
		}
		return next(ctx, cmds)
	}
}

type credentialMutationCounter struct {
	count atomic.Int32
}

func (h *credentialMutationCounter) observe(cmd redis.Cmder) {
	switch cmd.Name() {
	case "hset", "hsetnx", "hincrby", "hincrbyfloat", "hdel", "del", "unlink":
		for _, arg := range cmd.Args()[1:] {
			if key, ok := arg.(string); ok && key == redisHashKey {
				h.count.Add(1)
				return
			}
		}
	}
}
