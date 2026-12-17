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

// These tests follow a caller's credentials from configuration and Redis
// into the Proxy snapshot and S3 client cache. They check which keys take
// precedence, when rotation replaces a client and how conflicting owners
// affect a caller. The same Redis data must leave Worker keys unchanged.

package objstore

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	rotatedAccessID     = "alias-rotation"
	aliasFieldWithColon = "S3Alias:primary:new:operator"
	userFieldWithColon  = "S3:primary:new:operator"
	policyOwner         = "team"
	secondOwner         = "other"
	ownerAccessID       = "team-admin"
	ownerSecret         = "team-admin-secret"
)

func ownerPair() s3.CredentialsV4 {
	return s3.CredentialsV4{
		AccessKeyID:     ownerAccessID,
		SecretAccessKey: ownerSecret,
	}
}

func TestProxyUsesCredentialOnSelectedStorage(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	path := filepath.Join(directory, referenceDocument)

	var probes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		probes.Add(1)
		if _, err := io.WriteString(w, versioningResponse); err != nil {
			t.Errorf("unable to respond to the S3 probe: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	t.Log("Registering an owner and two callers, one with an unmounted signing key")
	config := referenceStorageConfig()
	delete(config.Storages, referenceSwift)
	main := config.Storages[referenceS3].S3
	main.Address = server.URL
	main.DefaultRegion = regionForProbe
	main.Credentials[policyOwner] = ownerPair()
	main.Credentials[redisTestAlias] = redisTestPair()

	proxyConfig := ProxyConfig{
		Config: *config,
		Owners: map[string]map[string]string{
			referenceS3: {
				referenceAlias: policyOwner,
				redisTestAlias: policyOwner,
			},
		},
	}
	service, err := NewProxyCredsSvc(ctx, &proxyConfig, nil, localProviders(directory))
	r.NoError(err)
	r.Equal(referenceS3, service.MainStorage())
	r.Equal(map[string]dom.StorageType{referenceS3: dom.S3}, service.Storages())
	address, err := service.GetS3Address(referenceS3)
	r.NoError(err)
	r.Equal(main.StorageAddress, address)
	r.Empty(service.ListCredentials(otherStorage))

	r.Equal([]string{policyOwner}, service.ListUsers(referenceS3))
	r.Equal([]string{policyOwner}, service.ListAllUsers())
	r.NoError(service.HasUser(referenceS3, policyOwner))
	r.Error(service.HasUser(referenceS3, referenceAlias))

	registry, err := NewRegistry(ctx, service, metrics.NewS3Service(false))
	r.NoError(err)
	r.EqualValues(2, probes.Load(), "only literal credentials are probed on startup")

	t.Log("Verifying that callers sharing a policy have independent client lifetimes")
	r.NoError(os.WriteFile(path, []byte(referenceContents), credentialsMode))
	snapshot := service.Snapshot()
	name, pair, err := snapshot.FindS3Credentials(ctx, referenceS3, "id-from-file")
	r.NoError(err)
	r.Equal(referenceAlias, name)
	r.Equal("secret-from-file", pair.SecretAccessKey)
	caller := snapshot.S3Identity(referenceS3, name)
	r.Equal(policyOwner, caller.User)
	r.Equal(referenceAlias, caller.Credential)

	t.Log("Unknown storage, unknown ID and a signing secret cannot identify a caller")
	_, _, err = snapshot.FindS3Credentials(ctx, otherStorage, pair.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
	_, _, err = snapshot.FindS3Credentials(ctx, referenceS3, "missing")
	r.ErrorIs(err, dom.ErrNotFound)
	_, _, err = snapshot.FindS3Credentials(ctx, referenceS3, pair.SecretAccessKey)
	r.ErrorIs(err, dom.ErrNotFound)
	_, err = registry.AsProxyS3(ctx, otherStorage, caller)
	r.ErrorIs(err, dom.ErrAuth)

	t.Log("Checking client reuse and isolation between two caller names")
	first, err := registry.AsProxyS3(ctx, referenceS3, caller)
	r.NoError(err)
	reused, err := registry.AsProxyS3(ctx, referenceS3, caller)
	r.NoError(err)
	r.Same(first, reused)

	other := snapshot.S3Identity(referenceS3, redisTestAlias)
	second, err := registry.AsProxyS3(ctx, referenceS3, other)
	r.NoError(err)
	r.NotSame(first, second)
	r.EqualValues(3, probes.Load())

	t.Log("Neither a different owner nor a missing credential may use the owner's client")
	wrongOwner := caller
	wrongOwner.User = secondOwner
	_, err = registry.AsProxyS3(ctx, referenceS3, wrongOwner)
	r.ErrorIs(err, dom.ErrAuth)
	missing := caller
	missing.Credential = "absent"
	_, err = registry.AsProxyS3(ctx, referenceS3, missing)
	r.ErrorIs(err, dom.ErrAuth)
	_, err = registry.AsS3(ctx, referenceS3, policyOwner)
	r.ErrorIs(err, dom.ErrInvalidArg, "the Worker client path cannot bypass the caller check")

	t.Log("Rotating or removing a secret must invalidate a warm client")
	r.NoError(os.WriteFile(path, []byte(replacementContents), credentialsMode))
	rotated, err := registry.AsProxyS3(ctx, referenceS3, caller)
	r.NoError(err)
	r.NotSame(first, rotated)
	r.EqualValues(4, probes.Load())

	r.NoError(os.Remove(path))
	unavailable, err := registry.AsProxyS3(ctx, referenceS3, caller)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.Nil(unavailable)
	r.EqualValues(4, probes.Load())
}

func TestDynamicProxyCredentials(t *testing.T) {
	t.Run("encrypted", func(t *testing.T) {
		checkDynamicProxyCredentials(t, true)
	})
	t.Run("plaintext", func(t *testing.T) {
		checkDynamicProxyCredentials(t, false)
	})
}

func checkDynamicProxyCredentials(t *testing.T, encrypted bool) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(encrypted)
	worker, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)

	t.Log("Registering a Proxy caller before the owner has a Worker credential")
	caller := s3.Identity{
		User:       policyOwner,
		Credential: dynamicAlias,
	}
	pair := redisTestPair()
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, caller, pair))
	r.Empty(worker.ListAllUsers())
	r.Empty(worker.ListUsers(referenceS3))
	r.ErrorIs(worker.HasUser(referenceS3, policyOwner), dom.ErrNotFound)
	_, err = worker.GetS3Credentials(ctx, referenceS3, policyOwner)
	r.ErrorIs(err, dom.ErrNotFound)
	_, err = worker.GetS3Credentials(ctx, referenceS3, dynamicAlias)
	r.ErrorIs(err, dom.ErrNotFound)

	raw, err := client.HGet(ctx, redisHashKey, aliasFieldWithColon).Result()
	r.NoError(err)
	if encrypted {
		r.NotContains(raw, pair.SecretAccessKey)
	} else {
		r.Contains(raw, pair.SecretAccessKey)
	}

	t.Log("Loading the effective Proxy identities on a fresh replica")
	proxyConfig := ProxyConfig{Config: *config}
	proxy, err := NewProxyCredsSvc(ctx, &proxyConfig, client, nil)
	r.NoError(err)
	r.Equal([]string{policyOwner}, proxy.ListUsers(referenceS3))
	r.NoError(proxy.HasUser(referenceS3, policyOwner))
	r.Len(proxy.ListCredentials(referenceS3), 1)

	original := proxy.Snapshot()
	name, found, err := original.FindS3Credentials(ctx, referenceS3, pair.AccessKeyID)
	r.NoError(err)
	r.Equal(caller, original.S3Identity(referenceS3, name))
	r.Equal(pair, found)
	got, err := original.GetS3Credentials(ctx, referenceS3, name)
	r.NoError(err)
	r.Equal(found, got)

	t.Log("Giving Worker a separate admin key for the same policy")
	r.NoError(worker.SetS3Credentials(ctx, referenceS3, policyOwner, ownerPair()))
	r.Equal([]string{policyOwner}, worker.ListAllUsers())
	r.NoError(proxy.sync(ctx))
	r.Len(proxy.ListCredentials(referenceS3), 2)

	t.Log("Replacing an alias updates its index without replacing the owner's key")
	rotated := pair
	rotated.AccessKeyID = rotatedAccessID
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, caller, rotated))
	r.NoError(proxy.sync(ctx))
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, pair.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
	name, found, err = proxy.FindS3Credentials(ctx, referenceS3, rotatedAccessID)
	r.NoError(err)
	r.Equal(dynamicAlias, name)
	r.Equal(rotated, found)

	old, err := original.GetS3Credentials(ctx, referenceS3, name)
	r.NoError(err)
	r.Equal(pair, old, "an in-flight request sees a single published revision")
	restarted, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	admin, err := restarted.GetS3Credentials(ctx, referenceS3, policyOwner)
	r.NoError(err)
	r.Equal(ownerPair(), admin)
	r.Equal([]string{policyOwner}, restarted.ListAllUsers())

	t.Log("A removed caller disappears even when the owner remains valid")
	r.NoError(client.HDel(ctx, redisHashKey, aliasFieldWithColon).Err())
	r.NoError(client.HIncrBy(ctx, redisHashKey, redisHFieldVersion, 1).Err())
	r.NoError(proxy.sync(ctx))
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, rotatedAccessID)
	r.ErrorIs(err, dom.ErrNotFound)
	r.Zero(proxy.Snapshot().S3Identity(referenceS3, dynamicAlias))
}

func TestProxyAcceptsLegacyCredentialName(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	worker, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	proxyConfig := ProxyConfig{Config: *config}
	proxy, err := NewProxyCredsSvc(ctx, &proxyConfig, client, nil)
	r.NoError(err)

	t.Log("A published per-user Redis entry remains a usable credential, including colons")
	caller := s3.Identity{
		User:       dynamicAlias,
		Credential: dynamicAlias,
	}
	r.NoError(worker.SetS3Credentials(ctx, referenceS3, dynamicAlias, ownerPair()))
	r.NoError(proxy.sync(ctx))
	r.Equal(caller, proxy.Snapshot().S3Identity(referenceS3, dynamicAlias))
	r.True(client.HExists(ctx, redisHashKey, userFieldWithColon).Val())

	name, pair, err := proxy.FindS3Credentials(ctx, referenceS3, ownerAccessID)
	r.NoError(err)
	r.Equal(dynamicAlias, name)
	r.Equal(ownerPair(), pair)
}

func TestProxyCredentialPrecedence(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	worker, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	proxyConfig := ProxyConfig{Config: *config}
	proxy, err := NewProxyCredsSvc(ctx, &proxyConfig, client, nil)
	r.NoError(err)

	caller := s3.Identity{
		User:       policyOwner,
		Credential: policyOwner,
	}
	r.NoError(worker.SetS3Credentials(ctx, referenceS3, policyOwner, ownerPair()))
	r.NoError(proxy.sync(ctx))
	r.Equal(caller, proxy.Snapshot().S3Identity(referenceS3, policyOwner))

	t.Log("A separate Proxy pair for the same identity supersedes the implicit key")
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, caller, redisTestPair()))
	r.NoError(proxy.sync(ctx))
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, ownerAccessID)
	r.ErrorIs(err, dom.ErrNotFound)
	active, err := proxy.Snapshot().GetS3Credentials(ctx, referenceS3, policyOwner)
	r.NoError(err)
	r.Equal(redisTestPair(), active)
	admin, err := worker.GetS3Credentials(ctx, referenceS3, policyOwner)
	r.NoError(err)
	r.Equal(ownerPair(), admin)

	t.Log("An inline key must replace both Redis keys for incoming and outgoing requests")
	inline := redisTestPair()
	inline.AccessKeyID = rotatedAccessID
	override := redisTestConfig(false)
	override.GetMain().S3.Credentials = map[string]s3.CredentialsV4{policyOwner: inline}
	overrideConfig := ProxyConfig{Config: *override}
	withInline, err := NewProxyCredsSvc(ctx, &overrideConfig, client, nil)
	r.NoError(err)
	_, _, err = withInline.FindS3Credentials(ctx, referenceS3, ownerAccessID)
	r.ErrorIs(err, dom.ErrNotFound)
	_, _, err = withInline.FindS3Credentials(ctx, referenceS3, redisTestID)
	r.ErrorIs(err, dom.ErrNotFound)
	name, active, err := withInline.FindS3Credentials(ctx, referenceS3, rotatedAccessID)
	r.NoError(err)
	r.Equal(policyOwner, name)
	r.Equal(inline, active)
	got, err := withInline.Snapshot().GetS3Credentials(ctx, referenceS3, name)
	r.NoError(err)
	r.Equal(inline, got)
}

func TestProxyRejectsConflictingOwners(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	config.Storages[otherStorage] = config.Storages[referenceS3]
	worker, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)

	t.Log("Rejecting attempts to reassign a caller or create a chain of owners")
	caller := s3.Identity{
		User:       policyOwner,
		Credential: referenceAlias,
	}
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, caller, redisTestPair()))
	before, err := client.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)

	conflict := caller
	conflict.User = secondOwner
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, conflict, ownerPair()), dom.ErrInvalidArg)
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, otherStorage, conflict, ownerPair()), dom.ErrInvalidArg)
	conflict.User = referenceAlias
	conflict.Credential = redisTestAlias
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, conflict, ownerPair()), dom.ErrInvalidArg)
	r.ErrorIs(worker.SetS3Credentials(ctx, referenceS3, referenceAlias, ownerPair()), dom.ErrInvalidArg)
	after, err := client.HGetAll(ctx, redisHashKey).Result()
	r.NoError(err)
	r.Equal(before, after)

	t.Log("A conflicting Proxy configuration hides only the affected identity")
	r.NoError(worker.SetS3Credentials(ctx, referenceS3, policyOwner, ownerPair()))
	proxyConfig := ProxyConfig{
		Config: *config,
		Owners: map[string]map[string]string{
			referenceS3: {referenceAlias: secondOwner},
		},
	}
	proxy, err := NewProxyCredsSvc(ctx, &proxyConfig, client, nil)
	r.NoError(err)
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, redisTestID)
	r.ErrorIs(err, dom.ErrNotFound)
	_, err = proxy.Snapshot().GetS3Credentials(ctx, referenceS3, referenceAlias)
	r.ErrorIs(err, dom.ErrNotFound)
	r.Equal([]string{policyOwner}, proxy.ListAllUsers())

	t.Log("Restoring a matching record makes the caller available on the next revision")
	key := redisCredential{
		kind:      dom.S3,
		storage:   referenceS3,
		alias:     referenceAlias,
		proxyOnly: true,
	}
	r.NoError(client.HDel(ctx, redisHashKey, key.field()).Err())
	caller.User = secondOwner
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, caller, redisTestPair()))
	r.NoError(proxy.sync(ctx))
	name, _, err := proxy.FindS3Credentials(ctx, referenceS3, redisTestID)
	r.NoError(err)
	r.Equal(secondOwner, proxy.Snapshot().S3Identity(referenceS3, name).User)
}

func TestProxyOwnerSurvivesStorageConfigChange(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	worker, err := NewCredsSvc(ctx, redisTestConfig(false), client)
	r.NoError(err)

	t.Log("Registering an ordinary user and a separate Proxy caller")
	caller := s3.Identity{
		User:       policyOwner,
		Credential: referenceAlias,
	}
	r.NoError(worker.SetS3Credentials(ctx, referenceS3, redisTestAlias, ownerPair()))
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, caller, redisTestPair()))

	t.Log("Changing the configured storage leaves both names reserved in Redis")
	config := redisTestConfig(false)
	config.Storages[otherStorage] = config.Storages[referenceS3]
	delete(config.Storages, referenceS3)
	config.Main = otherStorage
	restarted, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	r.Empty(restarted.ListAllUsers())
	r.Empty(restarted.ListCredentials(referenceS3))

	r.ErrorIs(restarted.SetS3Credentials(ctx, otherStorage, referenceAlias, ownerPair()), dom.ErrInvalidArg)
	conflict := caller
	conflict.Credential = redisTestAlias
	r.ErrorIs(restarted.SetS3AliasCredentials(ctx, otherStorage, conflict, redisTestPair()), dom.ErrInvalidArg)
	r.NoError(restarted.SetS3AliasCredentials(ctx, otherStorage, caller, redisTestPair()))
}

func TestProxyAliasWriteValidation(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	config := redisTestConfig(false)
	caller := s3.Identity{
		User:       policyOwner,
		Credential: dynamicAlias,
	}
	config.DynamicCredentials.Enabled = false
	disabled, err := NewCredsSvc(ctx, config, nil)
	r.NoError(err)
	r.ErrorIs(disabled.SetS3AliasCredentials(ctx, referenceS3, caller, redisTestPair()), dom.ErrInvalidArg)

	config.DynamicCredentials.Enabled = true
	config.Storages[referenceSwift] = referenceStorageConfig().Storages[referenceSwift]
	config.Storages[referenceSwift].Swift.Credentials = nil
	client := testutil.SetupRedis(t)
	worker, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceSwift, caller, redisTestPair()), dom.ErrInvalidArg)
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, "missing", caller, redisTestPair()), dom.ErrInvalidArg)
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, caller, s3.CredentialsV4{}), dom.ErrInvalidArg)

	unknown := redisTestPair()
	unknown.SecretAccessKey = referenceSecret
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, caller, unknown), dom.ErrInvalidArg)
	empty := caller
	empty.Credential = ""
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, empty, redisTestPair()), dom.ErrInvalidArg)
	empty = caller
	empty.User = ""
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, empty, redisTestPair()), dom.ErrInvalidArg)

	invalid := caller
	invalid.User = "tenant:owner"
	r.ErrorIs(worker.SetS3AliasCredentials(ctx, referenceS3, invalid, redisTestPair()), dom.ErrInvalidArg)
	size, err := client.HLen(ctx, redisHashKey).Result()
	r.NoError(err)
	r.Zero(size)

	t.Log("Worker validates Proxy records even though it cannot use their credentials")
	r.NoError(client.HSet(ctx, redisHashKey, aliasFieldWithColon, invalidRedisDocument).Err())
	err = worker.refresh(ctx)
	r.ErrorIs(err, dom.ErrInternal)
	r.NotContains(err.Error(), invalidRedisDocument)

	record, err := json.Marshal(s3AliasRecord{
		User:        invalid.User,
		Credentials: redisTestPair(),
	})
	r.NoError(err)
	r.NoError(client.HSet(ctx, redisHashKey, aliasFieldWithColon, record).Err())
	r.ErrorIs(worker.refresh(ctx), dom.ErrInternal)
}

func TestProxyOwnerConflictsAcrossSources(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := redisTestConfig(false)
	worker, err := NewCredsSvc(ctx, config, client)
	r.NoError(err)

	t.Log("The configured group may include credentials managed as ordinary Redis users")
	r.NoError(worker.SetS3Credentials(ctx, referenceS3, referenceAlias, ownerPair()))
	local := redisTestConfig(false)
	local.GetMain().S3.Credentials = map[string]s3.CredentialsV4{dynamicAlias: redisTestPair()}
	proxyConfig := ProxyConfig{
		Config: *local,
		Owners: map[string]map[string]string{
			referenceS3: {referenceAlias: policyOwner},
		},
	}
	proxy, err := NewProxyCredsSvc(ctx, &proxyConfig, client, nil)
	r.NoError(err)
	r.ElementsMatch([]string{
		policyOwner,
		dynamicAlias,
	}, proxy.ListUsers(referenceS3))
	r.Equal([]string{referenceAlias}, worker.ListUsers(referenceS3))
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, redisTestID)
	r.NoError(err)

	t.Log("A runtime group cannot turn a configured member into a policy owner")
	chain := s3.Identity{
		User:       referenceAlias,
		Credential: redisTestAlias,
	}
	child := redisTestPair()
	child.AccessKeyID = rotatedAccessID
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, chain, child))
	r.NoError(proxy.sync(ctx))
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, child.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)
	r.Zero(proxy.Snapshot().S3Identity(referenceS3, chain.Credential))

	t.Log("A separate assignment conflicts with the configured flat credential")
	conflict := s3.Identity{
		User:       secondOwner,
		Credential: dynamicAlias,
	}
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, conflict, redisTestPair()))
	r.NoError(proxy.sync(ctx))
	_, _, err = proxy.FindS3Credentials(ctx, referenceS3, redisTestID)
	r.ErrorIs(err, dom.ErrNotFound)

	t.Log("A runtime credential cannot turn a configured owner into a member")
	conflict.Credential = policyOwner
	r.NoError(worker.SetS3AliasCredentials(ctx, referenceS3, conflict, redisTestPair()))
	r.NoError(proxy.sync(ctx))
	r.Zero(proxy.Snapshot().S3Identity(referenceS3, policyOwner))
	r.Equal([]string{policyOwner}, proxy.ListAllUsers())

	t.Log("Restoring the configured pair after the conflicting alias is removed")
	r.NoError(client.HDel(ctx, redisHashKey, aliasFieldWithColon).Err())
	r.NoError(client.HIncrBy(ctx, redisHashKey, redisHFieldVersion, 1).Err())
	r.NoError(proxy.sync(ctx))

	name, _, err := proxy.FindS3Credentials(ctx, referenceS3, redisTestID)
	r.NoError(err)
	r.Equal(dynamicAlias, name)
	r.Equal(dynamicAlias, proxy.Snapshot().S3Identity(referenceS3, name).User)
}
