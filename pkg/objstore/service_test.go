package objstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	incompleteResponseLength = "200" // Leave the body shorter than advertised.
	clientProbeTimeout       = 200 * time.Millisecond
	disabledHTTPTimeout      = -time.Second
	fallbackMaxStale         = 400 * time.Millisecond
	clientCallerTimeout      = 2 * time.Second
	selectedStorageName      = providerStorage + ":archive"
	otherStorageAlias        = "archive:" + unitStaticAlias
)

const (
	probeRegion              = "us-east-1"
	probeBucket              = "probe-health-test"
	probeHTTPTimeout         = 30 * time.Second
	clientAcquisitionTimeout = 5 * time.Second
	probeAccessKey           = "dynamic-id"
	probeDateLayout          = "20060102T150405Z"
	probeResponseStart       = "<VersioningConfiguration>"
	probeOK                  = `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
)

var (
	probeInitial = s3.CredentialsV4{
		AccessKeyID:     probeAccessKey,
		SecretAccessKey: "synthetic-first",
	}
	probeRotated = s3.CredentialsV4{
		AccessKeyID:     probeAccessKey,
		SecretAccessKey: "synthetic-replacement",
	}
)

type probeCredentialChange string

const (
	probeRotation            probeCredentialChange = "rotation"
	probeRemoval             probeCredentialChange = "removal"
	probeExpiry              probeCredentialChange = "expiry"
	probeInconsistentVersion probeCredentialChange = "inconsistentVersion"
)

type listStub struct {
	CommonBase
	listed []CommonObjectInfo
	err    error
	prefix string
}

func (s *listStub) ListObjects(_ context.Context, _ string, opts ...func(o *commonListOptions)) iter.Seq2[CommonObjectInfo, error] {
	listOpts := &commonListOptions{}
	for _, opt := range opts {
		opt(listOpts)
	}
	s.prefix = listOpts.prefix
	return func(yield func(CommonObjectInfo, error) bool) {
		for _, object := range s.listed {
			if !yield(object, nil) {
				return
			}
		}
		if s.err != nil {
			yield(CommonObjectInfo{}, s.err)
		}
	}
}

func TestObjectVersions(t *testing.T) {
	r := require.New(t)
	stub := &listStub{
		listed: []CommonObjectInfo{
			{
				Key:       "a",
				VersionID: "a2",
			},
			{
				Key:       "a",
				VersionID: "a1",
			},
			{
				Key:       "a/b",
				VersionID: "a/b1",
			},
			{
				Key:       "ab",
				VersionID: "ab1",
			},
		},
		err: errors.New("list error"),
	}

	var versions []string
	var listErr error
	for object, err := range (commonClient{stub}).ObjectVersions(t.Context(), "bucket", "a") {
		if err != nil {
			listErr = err
			continue
		}
		versions = append(versions, object.VersionID)
	}
	r.Equal("a", stub.prefix)
	r.Equal([]string{
		"a2",
		"a1",
	}, versions)
	r.ErrorIs(listErr, stub.err)
}

type clientEvictionCase struct {
	name       string
	change     probeCredentialChange
	probeError string
	canRebuild bool
}

// A readiness check can finish after the pair it used has expired or been replaced.
func TestVaultClientEviction(t *testing.T) {
	for _, tt := range []clientEvictionCase{
		{
			name:       "rotationDuringBuild",
			change:     probeRotation,
			canRebuild: true,
		},
		{
			name:   "revocationDuringBuild",
			change: probeRemoval,
		},
		{
			name:   "expiryDuringBuild",
			change: probeExpiry,
		},
		{
			name:       "supersededBuildError",
			change:     probeRotation,
			probeError: "AuthorizationHeaderMalformed",
			canRebuild: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			vault := setupVaultClientTest(t)
			requestsBefore := vault.probe.count.Load()

			t.Log("hold the signed probe for the initial pair")
			gate := vault.probe.hold(t, tt.probeError)
			pending := acquireProbeClient(ctx, vault.registry)
			awaitSignal(t, gate.arrived)

			t.Logf("trigger credential %s while the first signed probe is in flight", tt.change)
			switch tt.change {
			case probeRotation:
				vault.publish(t, 2, probeRotated)
				vault.probe.pair.Store(&probeRotated)

			case probeRemoval:
				vault.publish(t, 2, s3.CredentialsV4{})

			case probeExpiry:
				vault.elapsed.Store(int64(vault.maxStale))
			}
			gate.unblock()

			t.Log("discard the obsolete result and try a fresh client lookup")
			result := awaitProbeClient(t, pending)
			r.ErrorIs(result.err, dom.ErrCredentialsUnavailable)
			r.NotContains(result.err.Error(), "synthetic-probe-message")
			r.Nil(result.client)
			r.Equal(requestsBefore+1, vault.probe.count.Load())

			client, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
			if !tt.canRebuild {
				r.ErrorIs(err, dom.ErrCredentialsUnavailable)
				r.Nil(client)
				r.Equal(requestsBefore+1, vault.probe.count.Load(), "revoked or expired credentials cannot trigger a new probe")
				return
			}

			r.NoError(err, "the current signed probe must succeed with the replacement secret")
			r.NotNil(client)
			r.Equal(requestsBefore+2, vault.probe.count.Load(), "the replacement pair requires its own signed probe")

			_, err = client.S3().GetBucketVersioning(ctx, probeBucket)
			r.NoError(err, "the returned client must sign with the replacement secret")
			r.Equal(requestsBefore+3, vault.probe.count.Load(), "two readiness probes and the caller's versioning request")
		})
	}
}

// A permanent error for an old pair must not cause the Worker to abandon a retry with a new pair.
func TestVaultClientLateBuildError(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	vault := setupVaultClientTest(t)
	view := vault.creds.views[providerStorage]

	t.Log("rotate the pair before the original probe returns a permanent error")
	failAfterRotation := func(probeCtx context.Context, pair credentialPair) (credentialClient, error) {
		r.True(pair.s3 == probeInitial, "the first probe must use the initial pair")
		vault.publish(t, 2, probeRotated)
		r.ErrorIs(probeCtx.Err(), context.Canceled)
		return credentialClient{}, dom.ErrInvalidStorageConfig
	}

	client, err := view.clientFor(ctx, unitVaultAlias, vault.maxStale, failAfterRotation)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotErrorIs(err, dom.ErrInvalidStorageConfig)
	r.Nil(client.s3)

	t.Log("acquire a client using the current pair")
	vault.probe.pair.Store(&probeRotated)

	current, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
	r.NoError(err)
	r.NotNil(current)
}

func TestVaultClientCancelsObsoleteProbe(t *testing.T) {
	for _, change := range []probeCredentialChange{
		probeRotation,
		probeRemoval,
		probeExpiry,
		probeInconsistentVersion,
	} {
		t.Run(string(change), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			vault := setupVaultClientTest(t)
			vault.creds.config.Storages[providerStorage].S3.HttpTimeout = probeHTTPTimeout

			t.Log("join a second caller to the pending signed probe")
			gate := vault.probe.hold(t, "")
			builder := acquireProbeClient(ctx, vault.registry)
			awaitSignal(t, gate.arrived)

			waiter := joinClientBuild(t, ctx, vault.registry)

			t.Log("invalidate the credentials while both callers await the probe")
			switch change {
			case probeRotation:
				vault.publish(t, 2, probeRotated)

			case probeRemoval:
				vault.publish(t, 2, s3.CredentialsV4{})

			case probeExpiry:
				vault.elapsed.Store(int64(vault.maxStale))
				_, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
				r.ErrorIs(err, dom.ErrCredentialsUnavailable)

			case probeInconsistentVersion:
				vault.update(1, probeRotated)
				r.ErrorIs(vault.reload(), dom.ErrCredentialsUnavailable)
			}

			t.Log("observe cancellation at S3 and verify that both callers can retry")
			awaitSignal(t, gate.canceled)

			for _, pending := range []<-chan probeClientResult{
				builder,
				waiter,
			} {
				result := awaitProbeClient(t, pending)
				r.ErrorIs(result.err, dom.ErrCredentialsUnavailable)
				r.Nil(result.client)
			}
		})
	}
}

func TestImplicitRedisClientRotation(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	redisClient := testutil.SetupRedis(t)
	r.NoError(redisClient.FlushDB(ctx).Err())

	t.Log("start the legacy overlay with only the configured alias")
	config := &Config{
		Main: providerStorage,
		DynamicCredentials: DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			PollInterval:      manualRedisPollInterval,
		},
		Storages: map[string]Storage{providerStorage: yamlTestStorage(unitStaticAlias)},
	}

	config.Storages[providerStorage].S3.HttpTimeout = probeHTTPTimeout
	probe := newClientProbe(t, config, providerStorage)

	creds, err := NewCredsSvc(ctx, config, redisClient)
	r.NoError(err)

	registry, err := NewRegistry(ctx, creds, metrics.NewS3Service(false))
	r.NoError(err)

	_, err = registry.AsS3(ctx, providerStorage, unitVaultAlias)
	r.ErrorIs(err, dom.ErrNotFound, "the dynamic alias has not been added yet")

	t.Log("add the dynamic pair and hold its first signed probe")
	r.NoError(creds.SetS3Credentials(ctx, providerStorage, unitVaultAlias, probeInitial))
	probe.pair.Store(&probeInitial)

	requestsBefore := probe.count.Load()
	gate := probe.hold(t, "")
	builder := acquireProbeClient(ctx, registry)
	awaitSignal(t, gate.arrived)

	waiter := joinClientBuild(t, ctx, registry)

	t.Log("rotate the Redis pair while two callers share the first signed probe")
	probe.pair.Store(&probeRotated)
	r.NoError(creds.SetS3Credentials(ctx, providerStorage, unitVaultAlias, probeRotated))
	awaitSignal(t, gate.canceled)

	requireRetry := func(caller string, pending <-chan probeClientResult) {
		t.Helper()
		result := awaitProbeClient(t, pending)
		r.Nil(result.client, caller)
		r.NotErrorIs(result.err, dom.ErrNotFound, "%s must not cause copy handlers to skip the object", caller)
		r.ErrorIs(result.err, dom.ErrCredentialsUnavailable, caller)
	}

	requireRetry("builder", builder)
	requireRetry("waiter", waiter)

	t.Log("retry with the replacement pair after both callers see the rotation")
	current, err := registry.AsS3(ctx, providerStorage, unitVaultAlias)
	r.NoError(err, "the retry must sign with the replacement pair")
	r.NotNil(current)
	r.Equal(requestsBefore+2, probe.count.Load(), "one canceled probe and one retry")
}

func TestVaultClientCache(t *testing.T) {
	t.Run("removedThenReadded", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		vault := setupVaultClientTest(t)
		requestsBefore := vault.probe.count.Load()

		built, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.NoError(err)

		t.Log("revoke the alias after acquiring a client for an ongoing operation")
		vault.publish(t, 2, s3.CredentialsV4{})

		_, err = vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.Equal(requestsBefore+1, vault.probe.count.Load())

		_, err = built.S3().GetBucketVersioning(ctx, probeBucket)
		r.NoError(err, "an operation may finish with a client acquired before revocation")

		t.Log("restore the same credentials at a new revision")
		vault.publish(t, 3, probeInitial)

		fresh, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.NoError(err)
		r.NotSame(built, fresh)
		r.Equal(requestsBefore+3, vault.probe.count.Load(), "initial probe, ongoing operation and a new probe after restoration")
	})

	t.Run("unchangedReusesClient", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		vault := setupVaultClientTest(t)
		requestsBefore := vault.probe.count.Load()

		built, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.NoError(err)

		t.Log("refresh the same pair at its original revision and a newer revision")
		vault.publish(t, 1, probeInitial)
		vault.publish(t, 2, probeInitial)

		reused, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.NoError(err)
		r.Same(built, reused)
		r.Equal(requestsBefore+1, vault.probe.count.Load())

		t.Log("reach the stale limit and reject reuse without another probe")
		vault.elapsed.Store(int64(vault.maxStale))

		_, err = vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.Equal(requestsBefore+1, vault.probe.count.Load())
	})
}

// Callers can share a readiness probe, but each caller owns its own cancellation.
func TestVaultClientCoalescesConcurrentBuild(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	vault := setupVaultClientTest(t)
	requestsBefore := vault.probe.count.Load()

	t.Log("share a single signed probe between two callers")
	firstGate := vault.probe.hold(t, "")
	builder := acquireProbeClient(ctx, vault.registry)
	awaitSignal(t, firstGate.arrived)

	sharedWaiter := joinClientBuild(t, ctx, vault.registry)

	t.Log("cancel one waiter while another still needs the client")
	waitCtx, cancelWait := context.WithCancel(ctx)
	t.Cleanup(cancelWait)

	canceledWaiter := joinClientBuild(t, waitCtx, vault.registry)
	cancelWait()

	r.ErrorIs(awaitProbeClient(t, canceledWaiter).err, context.Canceled)
	r.Equal(requestsBefore+1, vault.probe.count.Load(), "canceling a waiter leaves the initiating probe running")

	t.Log("renew the same pair halfway through its lifetime and reach its original expiry")
	vault.elapsed.Store(int64(vault.maxStale / 2))
	vault.publish(t, 2, probeInitial)
	vault.elapsed.Store(int64(vault.maxStale))
	firstGate.unblock()

	built := awaitProbeClient(t, builder)
	joined := awaitProbeClient(t, sharedWaiter)
	r.NoError(built.err)
	r.NoError(joined.err)
	r.Same(built.client, joined.client)
	r.Equal(requestsBefore+1, vault.probe.count.Load())

	t.Log("rotate the secret and cancel the builder while a waiter remains")
	vault.publish(t, 3, probeRotated)
	vault.probe.pair.Store(&probeRotated)

	secondGate := vault.probe.hold(t, "")
	buildCtx, cancelBuild := context.WithCancel(ctx)
	t.Cleanup(cancelBuild)

	canceledBuilder := acquireProbeClient(buildCtx, vault.registry)
	awaitSignal(t, secondGate.arrived)
	liveWaiter := joinClientBuild(t, ctx, vault.registry)

	cancelBuild()
	r.ErrorIs(awaitProbeClient(t, canceledBuilder).err, context.Canceled)

	fresh := awaitProbeClient(t, liveWaiter)
	r.NoError(fresh.err)
	r.NotSame(built.client, fresh.client)
	r.Equal(requestsBefore+3, vault.probe.count.Load(), "the live waiter starts one replacement probe")
}

type s3ProbeFailure struct {
	name string
	fail func(http.ResponseWriter) error
}

func TestVaultClientProbeRetry(t *testing.T) {
	t.Run("authRejectedBuildRecovers", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		vault := setupVaultClientTest(t)
		requestsBefore := vault.probe.count.Load()

		t.Log("make S3 reject a client signed with the previous secret")
		vault.probe.pair.Store(&probeRotated)

		client, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.EqualError(err, "CredentialsUnavailable")
		r.Nil(client)
		r.Equal(requestsBefore+1, vault.probe.count.Load())

		t.Log("refresh the rotated pair and retry the signed probe")
		vault.publish(t, 2, probeRotated)

		client, err = vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.NoError(err)
		r.NotNil(client)
		r.Equal(requestsBefore+2, vault.probe.count.Load())
	})

	for _, tt := range []s3ProbeFailure{
		{
			name: "temporaryGatewayFailureRecovers",
			fail: func(w http.ResponseWriter) error {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusBadGateway)
				_, err := io.WriteString(w, "<Error><Code>BadGateway</Code><Message>synthetic-gateway-failure</Message></Error>")
				return err
			},
		},
		{
			name: "temporaryServiceUnavailableRecovers",
			fail: func(w http.ResponseWriter) error {
				w.WriteHeader(http.StatusServiceUnavailable)
				return nil
			},
		},
		{
			name: "connectionClosedBeforeHeadersRecovers",
			fail: func(w http.ResponseWriter) error {
				return closeProbeConnection(w, false)
			},
		},
		{
			name: "connectionResetRecovers",
			fail: func(w http.ResponseWriter) error {
				return closeProbeConnection(w, true)
			},
		},
		{
			name: "incompleteProbeResponseRecovers",
			fail: func(w http.ResponseWriter) error {
				w.Header().Set("Content-Length", incompleteResponseLength)
				_, err := io.WriteString(w, probeResponseStart)
				return err
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			vault := setupVaultClientTest(t)

			var ready atomic.Bool
			var failures atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if ready.Load() {
					vault.probe.serveHTTP(w, req)
					return
				}

				if !vault.probe.matchesSignature(req, probeInitial) {
					vault.probe.reject(w, "SignatureDoesNotMatch")
					return
				}

				failures.Add(1)
				if err := tt.fail(w); err != nil {
					t.Errorf("unable to interrupt S3 readiness probe: %v", err)
				}
			}))
			t.Cleanup(server.Close)

			storage := vault.creds.config.Storages[providerStorage].S3
			storage.Address = server.URL
			storage.HttpTimeout = probeHTTPTimeout

			t.Log("interrupt a correctly signed readiness request")
			client, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
			r.Positive(failures.Load(), "the signed readiness request must reach S3")
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
			r.EqualError(err, "CredentialsUnavailable")
			r.Nil(client)

			t.Log("restore S3 and retry without a credential change")
			ready.Store(true)

			client, err = vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
			r.NoError(err, "unable to retry with the same Vault credentials after S3 recovers")
			r.NotNil(client)
		})
	}

	t.Run("temporaryConnectionFailureRecovers", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()

		vault := setupVaultClientTest(t)

		t.Log("direct the client to a closed S3 listener")
		offline := httptest.NewServer(http.NotFoundHandler())
		offline.Close()

		storage := vault.creds.config.Storages[providerStorage].S3
		healthyAddress := storage.Address
		storage.Address = offline.URL
		storage.HttpTimeout = probeHTTPTimeout

		client, err := vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.NotContains(err.Error(), offline.Listener.Addr().String())
		r.Nil(client)

		t.Log("restore the reachable endpoint and retry")
		storage.Address = healthyAddress

		client, err = vault.registry.AsS3(ctx, providerStorage, unitVaultAlias)
		r.NoError(err, "unable to retry with the same Vault credentials after S3 recovers")
		r.NotNil(client)
	})

	t.Run("incompatibleTLSProbeFailsPermanently", func(t *testing.T) {
		r := require.New(t)

		vault := setupVaultClientTest(t)

		t.Log("require TLS 1.1 at the peer and verify that negotiation failure is permanent")
		server := httptest.NewUnstartedServer(http.NotFoundHandler())
		server.TLS = &tls.Config{
			MinVersion: tls.VersionTLS11,
			MaxVersion: tls.VersionTLS11,
		}

		server.StartTLS()
		t.Cleanup(server.Close)

		storage := vault.creds.config.Storages[providerStorage].S3
		storage.Address = server.URL
		storage.IsSecure = true
		storage.HttpTimeout = probeHTTPTimeout

		client, err := vault.registry.AsS3(t.Context(), providerStorage, unitVaultAlias)
		r.Error(err)
		r.NotErrorIs(err, dom.ErrCredentialsUnavailable)
		r.ErrorContains(err, "protocol version")
		r.Nil(client)
	})
}

type readinessTimeoutCase struct {
	name        string
	httpTimeout time.Duration
	maxStale    time.Duration
	wantTimeout time.Duration
}

func TestVaultClientBoundsReadinessProbe(t *testing.T) {
	for _, tt := range []readinessTimeoutCase{
		{
			// If AsS3 drops the configured timeout, the caller expires before maxStale.
			name:        "configured",
			httpTimeout: clientProbeTimeout,
			maxStale:    unitCredentialAge,
			wantTimeout: clientProbeTimeout,
		},
		{
			name:        "legacyNoTimeout",
			httpTimeout: disabledHTTPTimeout,
			maxStale:    fallbackMaxStale,
			wantTimeout: fallbackMaxStale,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			vault := setupVaultClientTest(t)

			view := vault.creds.views[providerStorage]
			view.lock.Lock()
			view.maxStale = tt.maxStale
			view.lock.Unlock()

			// Measure the exact budget here. The real HTTP request below checks interruption.
			t.Log("measure the readiness timeout at the client builder with a controlled clock")
			synctest.Test(t, func(t *testing.T) {
				r := require.New(t)
				ctx, cancel := context.WithTimeout(t.Context(), clientCallerTimeout)
				defer cancel()

				waitForTimeout := func(probeCtx context.Context, _ credentialPair) (credentialClient, error) {
					<-probeCtx.Done()
					return credentialClient{}, probeCtx.Err()
				}

				start := time.Now()
				_, err := view.clientFor(ctx, unitVaultAlias, tt.httpTimeout, waitForTimeout)
				r.ErrorIs(err, dom.ErrCredentialsUnavailable)
				r.Equal(tt.wantTimeout, time.Since(start))
				r.NoError(ctx.Err())
			})

			t.Log("keep the S3 response open after the first bytes arrive")
			var started atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if _, err := io.WriteString(w, probeResponseStart); err != nil {
					t.Errorf("unable to start the S3 response: %v", err)
					return
				}

				if err := http.NewResponseController(w).Flush(); err != nil {
					t.Errorf("unable to flush the partial S3 response: %v", err)
					return
				}

				started.Store(true)
				<-req.Context().Done()
			}))
			t.Cleanup(server.Close)

			storage := vault.creds.config.Storages[providerStorage].S3
			storage.Address = server.URL
			storage.HttpTimeout = tt.httpTimeout

			t.Log("check that the probe times out before its caller")
			callerCtx, cancel := context.WithTimeout(t.Context(), clientCallerTimeout)
			defer cancel()

			client, err := vault.registry.AsS3(callerCtx, providerStorage, unitVaultAlias)
			r.True(started.Load(), "the S3 peer began sending a response")
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
			r.Nil(client)
			r.NoError(callerCtx.Err(), "the caller's deadline must outlive the readiness probe")
		})
	}
}

// An unavailable Vault must not prevent an unrelated inline storage from starting.
func TestVaultClientColdStaticStartup(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("deny Vault access and start with a configured destination")
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})

	config := vaultTestConfig(settings)
	config.Storage.Storages[providerDestination] = yamlTestStorage(unitStaticAlias)
	config.Storage.Main = providerDestination
	probe := newClientProbe(t, &config.Storage, providerDestination)

	creds, err := NewCredsSvcWithProviders(ctx, &config.Storage, config.CredentialProviders, nil)
	r.NoError(err)

	registry, err := NewRegistry(ctx, creds, metrics.NewS3Service(false))
	r.NoError(err)
	r.Equal(int32(1), probe.count.Load(), "startup prewarms the signed YAML client")

	t.Log("use the prewarmed client while the Vault source is unavailable")
	client, err := registry.AsS3(ctx, providerDestination, unitStaticAlias)
	r.NoError(err)

	_, err = client.S3().GetBucketVersioning(ctx, probeBucket)
	r.NoError(err)

	_, err = registry.AsS3(ctx, providerStorage, unitVaultAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.Equal(int32(2), probe.count.Load(), "the cold alias must issue no signed probe")
}

func closeProbeConnection(w http.ResponseWriter, reset bool) error {
	connection, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return err
	}

	if reset {
		// Close with an immediate TCP reset instead of sending a normal EOF.
		if err := connection.(*net.TCPConn).SetLinger(0); err != nil {
			return errors.Join(err, connection.Close())
		}
	}
	return connection.Close()
}

type swiftProbeStatus struct {
	status    int
	retryable bool
}

// A 401 can be caused by a rotating secret. A 403 indicates that Keystone denied access.
func TestSwiftCredentialProbeStatus(t *testing.T) {
	t.Log("check which wrapped Swift authentication failures allow a retry")
	for _, tt := range []swiftProbeStatus{
		{
			status:    http.StatusUnauthorized,
			retryable: true,
		},
		{
			status:    http.StatusForbidden,
			retryable: false,
		},
		{
			status:    http.StatusBadGateway,
			retryable: true,
		},
		{
			status:    http.StatusServiceUnavailable,
			retryable: true,
		},
		{
			status:    http.StatusGatewayTimeout,
			retryable: true,
		},
	} {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			r := require.New(t)

			var received atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method == http.MethodPost && req.URL.Path == "/v3/auth/tokens" {
					received.Store(true)
				}
				w.WriteHeader(tt.status)
			}))
			t.Cleanup(server.Close)

			authURL, err := url.JoinPath(server.URL, "v3")
			r.NoError(err)

			_, err = swift.NewClient(t.Context(), swift.StorageAddress{
				AuthURL:             authURL,
				StorageEndpointName: "swift",
			}, dynamicSwiftCredentials)
			r.Error(err)
			r.True(received.Load(), "the Swift client must attempt Keystone authentication")
			r.Equal(tt.retryable, retryableCredentialProbeError(err))
		})
	}
}

type proxyProbeFailure struct {
	name      string
	err       error
	retryable bool
}

func TestVaultProbeRetryThroughHTTPProxy(t *testing.T) {
	t.Log("classify failures from a proxied S3 readiness request")
	for _, tt := range []proxyProbeFailure{
		{
			name: "dialFailure",
			err: &net.OpError{
				Op:  "proxyconnect",
				Net: "tcp",
				Err: &net.OpError{
					Op:  "dial",
					Net: "tcp",
					Err: errors.New("connection refused"),
				},
			},
			retryable: true,
		},
		{
			name:      "gatewayFailure",
			err:       errors.New("Bad Gateway"),
			retryable: true,
		},
		{
			name:      "unclassifiedFailure",
			err:       errors.New("proxy upstream temporarily unavailable"),
			retryable: true,
		},
		{
			name:      "authenticationFailure",
			err:       errors.New("Proxy Authentication Required"),
			retryable: false,
		},
		{
			name: "tlsFailure",
			err: &net.OpError{
				Op:  "proxyconnect",
				Net: "tcp",
				Err: &net.OpError{
					Op:  "remote error",
					Net: "tcp",
					Err: errors.New("tls: protocol version not supported"),
				},
			},
			retryable: false,
		},
		{
			name: "certificateFailure",
			err: fmt.Errorf("unable to verify the TLS certificate: %w", &tls.CertificateVerificationError{
				Err: errors.New("untrusted certificate"),
			}),
			retryable: false,
		},
		{
			name:      "schemeMismatch",
			err:       http.ErrSchemeMismatch,
			retryable: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			err := &url.Error{
				Op:  http.MethodGet,
				URL: "http://s3.example.test",
				Err: tt.err,
			}

			// Match the error returned by s3client.NewClient when its readiness probe fails.
			probeErr := fmt.Errorf("s3 is offline: %w", err)
			r.Equal(tt.retryable, retryableCredentialProbeError(probeErr))
		})
	}

	t.Run("invalidEndpoint", func(t *testing.T) {
		r := require.New(t)

		t.Log("reject malformed endpoints before the proxy can receive a request")
		for _, endpoint := range []string{
			"://malformed",
			"https://s3.example.test:invalid",
		} {
			_, err := url.Parse(endpoint)
			r.Error(err, "expected %q to fail URL parsing", endpoint)
			r.False(retryableCredentialProbeError(err), "invalid endpoint %q", endpoint)
		}
	})
}

func TestConfigCredentialClientsAreStorageScoped(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	// Both storage/alias pairs would produce the same colon-delimited cache key.
	conf := &Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			selectedStorageName: yamlTestStorage(unitStaticAlias),
			providerStorage:     yamlTestStorage(otherStorageAlias),
		},
	}

	selectedProbe := newClientProbe(t, conf, selectedStorageName)
	unselectedProbe := newClientProbe(t, conf, providerStorage)

	t.Log("prewarm both storages whose names and aliases collide in a flat cache")
	svc, err := NewCredsSvc(ctx, conf, nil)
	r.NoError(err)

	var credentials CredsService = svc
	r.Equal([]string{unitStaticAlias}, credentials.ListUsers(selectedStorageName))
	r.Equal([]string{otherStorageAlias}, credentials.ListUsers(providerStorage))

	registry, err := NewRegistry(ctx, credentials, metrics.NewS3Service(false))
	r.NoError(err)
	r.Equal(int32(1), selectedProbe.count.Load(), "prewarm the selected storage")
	r.Equal(int32(1), unselectedProbe.count.Load(), "prewarm the unselected storage")

	t.Log("use each client and check that only its own endpoint receives the request")
	client, err := registry.AsS3(ctx, selectedStorageName, unitStaticAlias)
	r.NoError(err)

	_, err = client.S3().GetBucketVersioning(ctx, probeBucket)
	r.NoError(err)
	r.Equal(int32(2), selectedProbe.count.Load())
	r.Equal(int32(1), unselectedProbe.count.Load())

	client, err = registry.AsS3(ctx, providerStorage, otherStorageAlias)
	r.NoError(err)

	_, err = client.S3().GetBucketVersioning(ctx, probeBucket)
	r.NoError(err)
	r.Equal(int32(2), selectedProbe.count.Load())
	r.Equal(int32(2), unselectedProbe.count.Load())
}

// Expose only the original CredsService methods, as an external implementation would.
type aliasOnlyService struct {
	CredsService
}

func TestRegistryWithAliasOnlyService(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	conf := &Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			providerStorage: yamlTestStorage(unitStaticAlias),
		},
	}
	probe := newClientProbe(t, conf, providerStorage)
	svc, err := NewCredsSvc(ctx, conf, nil)
	r.NoError(err)
	creds := &aliasOnlyService{CredsService: svc}

	t.Log("resolve the public identity with the original credential service methods")
	users, err := ListUserIdentities(creds, providerStorage)
	r.NoError(err)
	r.Len(users, 1)
	r.Equal(unitStaticAlias, users[0].Alias)
	r.Equal(unitStaticPair.AccessKeyID, users[0].AccessKey)

	t.Log("initialize the registry without access to the provider's private cache")
	registry, err := NewRegistry(ctx, creds, metrics.NewS3Service(false))
	r.NoError(err)
	r.Equal(int32(1), probe.count.Load())

	client, err := registry.AsS3(ctx, providerStorage, unitStaticAlias)
	r.NoError(err)
	r.Equal(int32(1), probe.count.Load(), "unchanged credentials should reuse the prewarmed client")

	_, err = client.S3().GetBucketVersioning(ctx, probeBucket)
	r.NoError(err)

	t.Log("change the secret behind the original interface and check the signature on the next request")
	rotated := unitStaticPair
	rotated.SecretAccessKey = rotatedProviderSecret
	conf.Storages[providerStorage].S3.Credentials[unitStaticAlias] = rotated
	creds.CredsService, err = NewCredsSvc(ctx, conf, nil)
	r.NoError(err)
	probe.pair.Store(&rotated)

	client, err = registry.AsS3(ctx, providerStorage, unitStaticAlias)
	r.NoError(err)
	_, err = client.S3().GetBucketVersioning(ctx, probeBucket)
	r.NoError(err)

	_, err = registry.AsS3(ctx, providerStorage, "unknown")
	r.ErrorIs(err, dom.ErrNotFound)
}

type vaultProbeRevision struct {
	version  int64
	document s3CredentialDocument
}

type vaultClientTest struct {
	registry *clients
	creds    *credsSvc
	probe    *clientProbe
	update   func(int64, s3.CredentialsV4)
	reload   func() error
	elapsed  *atomic.Int64
	maxStale time.Duration
}

func setupVaultClientTest(t *testing.T) *vaultClientTest {
	t.Helper()
	r := require.New(t)

	var current atomic.Pointer[vaultProbeRevision]
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		revision := current.Load()
		if req.Method == unitVaultListMethod {
			writeVaultList(t, w, unitVaultAlias)
			return
		}

		if revision.document.AccessKeyID == "" {
			writeVaultMissing(t, w)
			return
		}

		writeVaultReply(t, w, revision.version, revision.document)
	})

	update := func(version int64, pair s3.CredentialsV4) {
		current.Store(&vaultProbeRevision{
			version:  version,
			document: s3CredentialDocument(pair),
		})
	}
	update(1, probeInitial)

	source, creds, elapsed := manualVaultService(t, settings, CredentialReadOnly)
	probe := newClientProbe(t, creds.config, providerStorage)

	reload := func() error {
		return source.refresh(t.Context())
	}
	r.NoError(reload())

	registry, err := NewRegistry(t.Context(), creds, metrics.NewS3Service(false))
	r.NoError(err)
	probe.pair.Store(&probeInitial)

	return &vaultClientTest{
		registry: registry,
		creds:    creds,
		probe:    probe,
		update:   update,
		reload:   reload,
		elapsed:  elapsed,
		maxStale: unitCredentialAge,
	}
}

func (v *vaultClientTest) publish(t *testing.T, version int64, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)

	v.update(version, pair)
	r.NoError(v.reload())
}

// Wait until AsS3 selects on the caller's context while another caller builds the client.
func joinClientBuild(t *testing.T, ctx context.Context, registry *clients) <-chan probeClientResult {
	t.Helper()

	waiter := &credentialWaitContext{
		Context: ctx,
		entered: make(chan struct{}),
	}

	pending := acquireProbeClient(waiter, registry)
	awaitSignal(t, waiter.entered)
	return pending
}

type credentialWaitContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *credentialWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

type probeClientResult struct {
	client s3client.Client
	err    error
}

func acquireProbeClient(ctx context.Context, registry *clients) <-chan probeClientResult {
	done := make(chan probeClientResult, 1)
	go func() {
		client, err := registry.AsS3(ctx, providerStorage, unitVaultAlias)
		done <- probeClientResult{
			client: client,
			err:    err,
		}
	}()
	return done
}

func awaitProbeClient(t *testing.T, done <-chan probeClientResult) probeClientResult {
	t.Helper()

	select {
	case result := <-done:
		return result
	case <-time.After(clientAcquisitionTimeout):
		t.Fatal("client acquisition did not finish")
		return probeClientResult{}
	}
}

type clientProbe struct {
	t     *testing.T
	count atomic.Int32
	pair  atomic.Pointer[s3.CredentialsV4]
	gate  atomic.Pointer[probeGate]
}

type probeGate struct {
	arrived  chan struct{}
	canceled chan struct{}
	release  <-chan struct{}
	unblock  func()
	code     string
}

func (p *clientProbe) hold(t *testing.T, code string) *probeGate {
	t.Helper()

	release := make(chan struct{})
	gate := &probeGate{
		arrived:  make(chan struct{}),
		canceled: make(chan struct{}),
		release:  release,
		unblock:  sync.OnceFunc(func() { close(release) }),
		code:     code,
	}

	p.gate.Store(gate)
	t.Cleanup(gate.unblock)
	return gate
}

func newClientProbe(t *testing.T, conf *Config, storageName string) *clientProbe {
	t.Helper()

	p := &clientProbe{t: t}
	server := httptest.NewServer(http.HandlerFunc(p.serveHTTP))
	t.Cleanup(server.Close)

	storage := conf.Storages[storageName].S3
	storage.Address = server.URL
	storage.DefaultRegion = probeRegion
	return p
}

func (p *clientProbe) serveHTTP(w http.ResponseWriter, req *http.Request) {
	p.count.Add(1)

	validBucket := strings.TrimSuffix(req.URL.Path, "/") == path.Join("/", probeBucket)
	if req.Method != http.MethodGet || !validBucket || !req.URL.Query().Has("versioning") {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	active := p.pair.Load()
	if active == nil {
		active = &unitStaticPair
	}

	if !p.matchesSignature(req, *active) {
		p.reject(w, "SignatureDoesNotMatch")
		return
	}

	if gate := p.gate.Swap(nil); gate != nil {
		close(gate.arrived)
		select {
		case <-req.Context().Done():
			close(gate.canceled)
			return
		case <-gate.release:
		}

		if gate.code != "" {
			p.reject(w, gate.code)
			return
		}
	}

	if _, err := io.WriteString(w, probeOK); err != nil {
		p.t.Errorf("unable to write S3 readiness response: %v", err)
	}
}

// Recompute the signature so a rotation with the same access key still tests the secret.
func (p *clientProbe) matchesSignature(req *http.Request, pair s3.CredentialsV4) bool {
	signingTime, err := time.Parse(probeDateLayout, req.Header.Get(s3.AmzDate))
	if err != nil {
		p.t.Error("invalid signing date on S3 readiness probe")
		return false
	}

	authorization := req.Header.Get(s3.Authorization)
	signature, err := s3.ParseSignV4(authorization)
	if err != nil {
		p.t.Error("unable to parse the S3 readiness probe signature")
		return false
	}

	// Ignore headers added by the transport after the client signed the request.
	expected := req.Clone(req.Context())
	expected.Header, err = s3.ExtractSignedHeaders(signature.SignedHeaders, req)
	if err != nil {
		p.t.Error("invalid signed headers on S3 readiness probe")
		return false
	}

	// MinIO's signer always uses the current time. Verification must use the
	// probe's original timestamp, even if the next second has already begun.
	credentials := aws.Credentials{
		AccessKeyID:     pair.AccessKeyID,
		SecretAccessKey: pair.SecretAccessKey,
	}

	payloadHash := req.Header.Get(s3.AmzContentSha256)
	err = v4.NewSigner().SignHTTP(req.Context(), credentials, expected, payloadHash, "s3", probeRegion, signingTime)
	if err != nil {
		p.t.Error("unable to sign the expected S3 readiness probe")
		return false
	}
	return expected.Header.Get(s3.Authorization) == authorization
}

func (p *clientProbe) reject(w http.ResponseWriter, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusForbidden)

	if _, err := fmt.Fprintf(w, "<Error><Code>%s</Code><Message>synthetic-probe-message</Message></Error>", code); err != nil {
		p.t.Errorf("unable to write S3 probe rejection: %v", err)
	}
}
