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

package credentials_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/proxy/auth"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/env"
)

const (
	newScopedAlias         = "new-user"
	seedObjectKey          = "seed.txt"
	coldStartPayload       = "vault cold start source contents"
	routedObjectPayload    = "routed destination contents"
	preRotationPayload     = "contents before rotation"
	rotationEventKey       = "after-rotation.txt"
	rotationEventPayload   = "new upload after same-ID rotation"
	queuedObjectKey        = "revoked-while-queued.txt"
	queuedObjectPayload    = "the original queued upload"
	mixedProviderObjectKey = "proof.txt"
	vaultObjectPayload     = "Vault storage object"
	redisObjectPayload     = "Redis storage object"
	inlineObjectPayload    = "YAML storage object"
	workerObjectPayload    = "written through the Worker credential API"
	restoredObjectKey      = "after-restore.txt"
	restoredObjectPayload  = "copied by the original replication after restoring its alias"
)

const (
	providerInstance = "provider"

	environmentStartupTimeout = 90 * time.Second
	httpRequestTimeout        = 5 * time.Second
	maxResponseBytes          = 1 << 20

	createOnly           = 0
	initialVersion       = 1
	rotatedVersion       = 2
	expectedListRequests = 2 // The initial LIST and the first scheduled poll.

	source          = "source"
	destination     = "destination"
	yamlSource      = "yaml-source"
	yamlDestination = "yaml-destination"
	staticAlias     = "static-user"
	dynamicAlias    = "vault-user"
	dormantAlias    = "dormant-user"
	redisS3Field    = "S3:%s:%s"
	routedAlias     = "routed-user"
	observerAlias   = "revision-observer"

	credentialPoll     = 100 * time.Millisecond
	startupPoll        = 20 * time.Millisecond
	pollQuietPeriod    = 10 * startupPoll
	credentialMaxStale = 5 * time.Second
	vaultTimeout       = 2 * time.Second
	scheduledExpiry    = time.Hour

	unavailableReason  = "CredentialsUnavailable"
	dynamicCredentials = "chorus:dynamic_creds"
	warmEventKey       = "warm-event.txt"
	warmEventPayload   = "initial event copy"

	readVaultProvider   = "readVault"
	writeVaultProvider  = "writeVault"
	redisMasterPassword = "synthetic-redis-master-password"
)

// The tests check the original response, including its exact HTTP status.
var testHTTPClient = &http.Client{
	Timeout: httpRequestTimeout,
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

type missingVaultPrefix struct {
	Errors []string `json:"errors"`
}

// An empty initial LIST starts the poller. A later bind failure must stop it
// while the caller's context is still active.
func TestVaultCredentialPollingStopsAfterFailedStart(t *testing.T) {
	for _, service := range []string{
		"worker",
		"proxy",
	} {
		t.Run(service, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			t.Log("Reserving the service port so startup fails after credential discovery")
			listener, err := net.Listen("tcp", ":0")
			r.NoError(err)
			t.Cleanup(func() { r.NoError(listener.Close()) })

			port := listener.Addr().(*net.TCPAddr).Port
			redisAddr := testutil.SetupRedisAddr(t)

			// A malformed 404 would start in the unavailable state and still keep polling.
			missing, err := json.Marshal(missingVaultPrefix{Errors: []string{}})
			r.NoError(err)
			r.JSONEq(`{"errors":[]}`, string(missing), "a missing prefix must be a healthy empty listing")

			var requests atomic.Int64
			pollStarted := make(chan struct{})
			pollCanceled := make(chan struct{})

			vault := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != vaultList {
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}

				if requests.Add(1) != expectedListRequests {
					w.WriteHeader(http.StatusNotFound)
					if _, err := w.Write(missing); err != nil {
						t.Errorf("unable to reply to Vault LIST: %v", err)
					}
					return
				}

				close(pollStarted)
				select {
				case <-req.Context().Done():
					close(pollCanceled)
				case <-ctx.Done():
				}
			}))
			t.Cleanup(vault.Close)

			// Hold the eager inline client probe until the initial LIST has
			// finished and the next poll is in flight.
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				select {
				case <-pollStarted:
					versioning := mclient.BucketVersioningConfiguration{Status: mclient.Enabled}
					if err := xml.NewEncoder(w).Encode(versioning); err != nil {
						t.Errorf("unable to reply to the versioning probe: %v", err)
					}
				case <-time.After(vaultTimeout):
					http.Error(w, "no Vault poll during startup", http.StatusBadRequest)
				case <-req.Context().Done():
				}
			}))
			t.Cleanup(backend.Close)

			settings := pollingServiceConfig(t, vault, backend.Listener.Addr().String())

			t.Log("Starting the service while the versioning probe waits for the scheduled poll")
			info := dom.AppInfo{
				App:     service,
				Version: "test",
			}

			if service == "worker" {
				cfg, err := worker.GetConfig(settings.yamlSource(t))
				r.NoError(err)

				cfg.Redis.Addresses = []string{redisAddr}
				cfg.Api.Enabled = true
				cfg.Api.GrpcPort = port

				r.ErrorIs(worker.Start(ctx, info, cfg), syscall.EADDRINUSE)
			} else {
				settings.Auth = &auth.Config{UseStorage: source}

				cfg, err := proxy.GetConfig(settings.yamlSource(t))
				r.NoError(err)

				cfg.Redis.Addresses = []string{redisAddr}
				cfg.Port = port

				r.ErrorIs(proxy.Start(ctx, info, cfg), syscall.EADDRINUSE)
			}

			t.Log("Checking the failed start canceled the active poll and stopped subsequent requests")
			r.Equal(int64(expectedListRequests), requests.Load(), "expected the initial LIST and the first scheduled poll")

			select {
			case <-pollCanceled:
			case <-time.After(vaultTimeout):
				r.FailNow("failed startup did not cancel the in-flight Vault poll")
			}

			r.Never(func() bool { return requests.Load() > expectedListRequests }, pollQuietPeriod, startupPoll,
				"no further LIST requests after startup failed")
			r.NoError(ctx.Err(), "the parent context is still active")
		})
	}
}

func pollingServiceConfig(t *testing.T, vault *httptest.Server, probeAddr string) serviceOverrides {
	t.Helper()
	r := require.New(t)

	dir := t.TempDir()
	ca := filepath.Join(dir, env.CVaultCAFile)
	token := filepath.Join(dir, "token")

	certificate := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: vault.Certificate().Raw,
	})

	r.NoError(os.WriteFile(ca, certificate, privateFileMode))
	r.NoError(os.WriteFile(token, []byte("synthetic-reader-token"), privateFileMode))

	provider := &objstore.VaultCredentialConfig{
		Address:               vault.URL,
		CAFile:                ca,
		TokenFile:             token,
		Mount:                 env.CVaultMount,
		RequestTimeout:        waitBudget,
		CredentialCacheConfig: objstore.CredentialCacheConfig{PollInterval: startupPoll},
	}

	inline := s3.CredentialsV4{
		AccessKeyID:     "test-id",
		SecretAccessKey: "test-value",
	}

	vaultS3Address := net.JoinHostPort("localhost", strconv.Itoa(env.CMinioS3Port))
	return serviceOverrides{
		Log: log.Config{Level: "error"},
		CredentialProviders: objstore.CredentialProviders{
			readVaultProvider: {
				Type:  objstore.CredentialProviderVault,
				Vault: provider,
			},
		},
		Storage: objstore.Config{
			Main: source,
			Storages: map[string]objstore.Storage{
				yamlSource: configuredYAMLStorage(probeAddr, inline),
				source:     providerStorage(readVaultProvider, minioStorageAddress(vaultS3Address)),
			},
		},
	}
}

type vaultServer struct {
	name      string
	component env.ComponentCreationConfig
}

// Each server runs the same scenarios against two real S3 endpoints.
// The Vault and OpenBao test certificates require a local Docker host.
// Isolate the credentials, policies and object names by scenario.
func TestVaultCredentials(t *testing.T) {
	quiet := []env.ComponentOption{
		env.WithDisabledSTDOutLog(),
		env.WithDisabledSTDErrLog(),
	}

	servers := []vaultServer{
		{
			name:      "Vault",
			component: env.AsVault(quiet...),
		},
		{
			name:      "OpenBao",
			component: env.AsOpenBao(quiet...),
		},
	}

	for _, vendor := range servers {
		t.Run(vendor.name, func(t *testing.T) {
			r := require.New(t)

			t.Logf("Starting %s and the source and destination MinIO servers", vendor.name)
			environmentCtx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
			t.Cleanup(cancel)

			minio := env.AsMinio(env.WithRegion(region), env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog())

			// The environment watches cancellation through teardown. Limit startup only.
			startup := time.AfterFunc(environmentStartupTimeout, cancel)
			components, err := env.NewTestEnvironment(environmentCtx, map[string]env.ComponentCreationConfig{
				providerInstance: vendor.component,
				source:           minio,
				destination:      minio,
			})

			startedInTime := startup.Stop()
			r.NoError(err, "unable to start the test environment within %s", environmentStartupTimeout)

			t.Cleanup(func() {
				t.Log("Stopping the credential provider and both S3 servers")
				r.NoError(components.Terminate(context.WithoutCancel(t.Context())))
			})
			r.True(startedInTime, "test environment startup exceeded %s", environmentStartupTimeout)

			cfg, err := components.GetVaultAccessConfig(providerInstance)
			r.NoError(err)

			admin, err := cfg.Client(cfg.RootToken)
			r.NoError(err)

			// Chorus loads the trust anchor from a file, independently of the setup client.
			caFile := filepath.Join(t.TempDir(), env.CVaultCAFile)
			r.NoError(os.WriteFile(caFile, cfg.CAPEM, privateFileMode))

			e := credentialEnvironment{
				vault:  cfg,
				caFile: caFile,
				admin:  admin,
				src:    minioEndpoint(t, components, source),
				dst:    minioEndpoint(t, components, destination),
			}

			t.Run("ScopedKVReads", e.scopedKVReads)
			t.Run("ColdStartAndSignedS3", e.coldStartAndSignedS3)
			t.Run("SameAccessKeyRotation", e.sameAccessKeyRotation)
			t.Run("AliasRevocationAndWorkerRetry", e.aliasRevocationAndWorkerRetry)
			t.Run("MixedRedisAndReadOnlyManagement", e.mixedRedisAndReadOnlyManagement)
			t.Run("WritableVaultManagement", e.writableVaultManagement)
		})
	}
}

// The same alias exists on multiple paths. Each token must be confined to its own type and storage.
func (e *credentialEnvironment) scopedKVReads(t *testing.T) {
	r := require.New(t)

	t.Log("Preparing distinct S3 accounts on the permitted and sibling paths")
	deployment := e.newVaultAccess(t, "scope", readVaultProvider, readVaultProvider)

	pair := deployment.pair("scope-user")
	deployment.publish(t, deployment.sourcePath, dynamicAlias, pair, createOnly)
	deployment.publish(t, deployment.siblingPath, dynamicAlias, deployment.pair("sibling-user"), createOnly)

	t.Log("Seed the same alias under Swift and verify the writer can read it")
	swiftPath := deployment.directory(dom.Swift, source)
	swiftKey := swiftPath.data(t, dynamicAlias)
	swiftPolicy := env.VaultPolicy{Name: deployment.prefix + "-swift-writer"}
	swiftPath.grantList(&swiftPolicy)
	swiftPolicy.Grant(swiftKey, "create", "read", "update")
	swiftWriter := e.issueToken(t, swiftPolicy)

	swiftPair := swiftKeys{
		Username:   "scope-swift-user",
		Password:   "synthetic-swift-password",
		DomainName: "scope-domain",
		TenantName: "scope-tenant",
	}
	swiftWriter.post(t, swiftKey, kvPayload(swiftPair, createOnly), http.StatusOK)
	swiftWriter.list(t, swiftPath.metadata(), http.StatusOK)

	swiftData := swiftWriter.read(t, swiftKey, http.StatusOK)
	var storedSwift kvResponse[kvRecord[swiftKeys]]
	r.NoError(json.Unmarshal(swiftData, &storedSwift))
	r.True(storedSwift.Data.Data == swiftPair, "the Swift reader must see its own credential pair")

	t.Log("Check the Worker and Proxy can only list and read authorized S3 credentials")
	sourceKey := deployment.sourcePath.data(t, dynamicAlias)
	newKey := deployment.sourcePath.data(t, newScopedAlias)
	siblingKey := deployment.siblingPath.data(t, dynamicAlias)

	for _, token := range []vaultIdentity{
		deployment.workerToken,
		deployment.proxyToken,
	} {
		raw := token.list(t, deployment.sourcePath.metadata(), http.StatusOK)
		var listed kvResponse[kvListing]
		r.NoError(json.Unmarshal(raw, &listed))
		r.Equal([]string{dynamicAlias}, listed.Data.Keys)

		record := token.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusOK)
		r.Equal(int64(initialVersion), record.Metadata.Version)
		requireKVPair(t, record.Data, pair)

		// The empty destination is authorized. Parent, child and sibling directories are forbidden.
		token.list(t, deployment.destPath.metadata(), http.StatusNotFound)
		token.list(t, deployment.siblingPath.metadata(), http.StatusForbidden)
		token.list(t, swiftPath.metadata(), http.StatusForbidden)
		token.list(t, path.Join(deployment.sourcePath.metadata(), dynamicAlias), http.StatusForbidden)
		token.list(t, path.Join(env.CVaultMount, vaultMetadata, deployment.pathPrefix), http.StatusForbidden)

		// The data grant matches one alias, never a directory, nested key, or another type.
		token.read(t, path.Join(env.CVaultMount, vaultData, deployment.sourcePath.String()), http.StatusForbidden)
		token.read(t, path.Join(sourceKey, "nested"), http.StatusForbidden)
		token.read(t, siblingKey, http.StatusForbidden)
		token.read(t, swiftKey, http.StatusForbidden)

		token.post(t, sourceKey, kvPayload(s3Keys(pair), initialVersion), http.StatusForbidden)
		token.post(t, newKey, kvPayload(s3Keys(pair), createOnly), http.StatusForbidden)
		token.delete(t, sourceKey, http.StatusForbidden)
	}

	t.Log("Check that the mount requires a version even when the writer can create the S3 alias")
	s3Policy := env.VaultPolicy{Name: deployment.prefix + "-s3-writer"}
	s3Policy.Grant(deployment.sourcePath.allAliases(), "create", "read", "update")
	s3Writer := e.issueToken(t, s3Policy)

	newPair := deployment.pair("s3-write")
	unversioned := kvWrite[s3Keys]{Data: s3Keys(newPair)}
	s3Writer.post(t, newKey, unversioned, http.StatusBadRequest)

	t.Log("Create the same alias with an explicit zero and read back its first version")
	s3Writer.post(t, newKey, kvPayload(s3Keys(newPair), createOnly), http.StatusOK)
	created := s3Writer.readS3(t, deployment.sourcePath, newScopedAlias, http.StatusOK)
	r.Equal(int64(initialVersion), created.Metadata.Version)
	requireKVPair(t, created.Data, newPair)

	t.Log("Check the S3 writer cannot update the Swift alias")
	s3Writer.post(t, swiftKey, kvPayload(swiftPair, initialVersion), http.StatusForbidden)

	// A denied write or delete must leave the original version available for replacement.
	deployment.publish(t, deployment.sourcePath, dynamicAlias, deployment.pair("replacement"), initialVersion)
}

// An unavailable provider and an empty mount have different effects on admission and S3 requests.
func (e *credentialEnvironment) coldStartAndSignedS3(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("Preparing separate keys for static, routed and Vault-backed users")
	deployment := e.newDeployment(t, "cold", readVaultProvider, readVaultProvider)

	static := deployment.pair("static-src")
	staticDst := deployment.pair("static-dst")
	custom := deployment.pair("custom")

	vaultSrc := deployment.pair("vault-src")
	vaultDst := deployment.pair("vault-dst")

	routeSrc := deployment.pair("route-src")
	routeDst := deployment.pair("route-dst")

	for _, pair := range []s3.CredentialsV4{
		static,
		routeSrc,
		vaultSrc,
	} {
		deployment.src.addUser(t, pair)
	}

	for _, pair := range []s3.CredentialsV4{
		staticDst,
		vaultDst,
		routeDst,
	} {
		deployment.dst.addUser(t, pair)
	}

	sourceBucket := "vault-cold-src"
	destBucket := "vault-cold-dst"
	staticBucket := "vault-cold-policy"
	staticTarget := "vault-cold-static-target"
	routeBucket := "vault-cold-routed"

	for _, bucket := range []string{
		sourceBucket,
		staticBucket,
	} {
		deployment.src.makeBucket(t, bucket)
	}
	deployment.dst.makeBucket(t, routeBucket)

	putObject(t, deployment.src.root, sourceBucket, seedObjectKey, coldStartPayload)
	putObject(t, deployment.src.root, staticBucket, seedObjectKey, coldStartPayload)
	putObject(t, deployment.dst.root, routeBucket, seedObjectKey, routedObjectPayload)

	t.Log("Start both services without the token files")
	tokenFiles := []string{
		deployment.workerToken.tokenFile(t),
		deployment.proxyToken.tokenFile(t),
	}
	for _, file := range tokenFiles {
		r.NoError(os.Rename(file, file+".withheld"))
	}

	deployment.start(t, map[string]s3.CredentialsV4{staticAlias: custom}, map[string]objstore.Storage{
		yamlSource:      configuredYAMLStorage(deployment.sourceRequests.address, static),
		yamlDestination: configuredYAMLStorage(deployment.destinationRequests.address, staticDst),
	})

	t.Log("Exercise inline credentials while Vault is unavailable")
	staticID := &pb.ReplicationID{
		User:        staticAlias,
		FromStorage: yamlSource,
		ToStorage:   yamlDestination,
		FromBucket:  &staticBucket,
		ToBucket:    &staticTarget,
	}

	_, err := deployment.chorus.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      staticAlias,
		Bucket:    &staticBucket,
		ToStorage: yamlSource,
	})
	r.NoError(err)

	deployment.replicate(t, staticID)
	expectDirectGet(t, deployment.dst, staticTarget, seedObjectKey, staticDst, coldStartPayload)

	_, err = deployment.chorus.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      staticAlias,
		Bucket:    &routeBucket,
		ToStorage: yamlDestination,
	})
	r.NoError(err)

	_, err = deployment.chorus.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      staticAlias,
		ToStorage: yamlDestination,
	})
	r.NoError(err)

	start := deployment.sourceRequests.count()
	deployment.waitProxy(t, staticBucket, seedObjectKey, custom, objectWithPayload(coldStartPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, staticBucket, seedObjectKey, static.AccessKeyID)

	t.Log("Check Proxy and management failures while Vault is unavailable")
	deployment.expectProxyDenied(t, sourceBucket, seedObjectKey, vaultSrc, credentialsUnavailable)

	_, err = deployment.chorus.ChorusClient.GetStorages(ctx, &emptypb.Empty{})
	r.Equal(codes.Unavailable, status.Code(err))

	storageURL, err := url.JoinPath(deployment.chorus.UrlHttpApi, "storage")
	r.NoError(err)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, storageURL, nil)
	r.NoError(err)

	resp, err := testHTTPClient.Do(req)
	r.NoError(err)
	readResponseBody(r, resp.Body)
	r.Equal(http.StatusServiceUnavailable, resp.StatusCode)

	_, err = deployment.chorus.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{})
	r.Equal(codes.Unavailable, status.Code(err))

	_, err = deployment.chorus.PolicyClient.ListRoutings(ctx, &pb.RoutingsRequest{})
	r.Equal(codes.Unavailable, status.Code(err))

	id := replicationID(sourceBucket, destBucket)
	_, err = deployment.chorus.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.Equal(codes.Unavailable, status.Code(err))

	t.Log("Explicit user filters still expose the existing static policies")
	user := staticAlias
	replications, err := deployment.chorus.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{
		Filter: &pb.ListReplicationsRequest_Filter{User: &user},
	})
	r.NoError(err)

	r.Len(replications.GetReplications(), 1)
	r.True(proto.Equal(staticID, replications.GetReplications()[0].GetId()), "the stored static replication must be returned")

	routings, err := deployment.chorus.PolicyClient.ListRoutings(ctx, &pb.RoutingsRequest{
		Filter: &pb.RoutingsRequest_Filter{User: &user},
	})
	r.NoError(err)

	bucketRoutings := []*pb.BucketRouting{
		{
			User:      user,
			Bucket:    staticBucket,
			ToStorage: yamlSource,
		},
		{
			User:      user,
			Bucket:    routeBucket,
			ToStorage: yamlDestination,
		},
		{
			User:      user,
			Bucket:    staticTarget,
			IsBlocked: true,
		},
	}

	r.Len(routings.GetBucketRoutings(), len(bucketRoutings))
	for _, want := range bucketRoutings {
		r.True(slices.ContainsFunc(routings.GetBucketRoutings(), func(got *pb.BucketRouting) bool {
			return proto.Equal(want, got)
		}), "missing bucket routing %v", want)
	}

	r.Len(routings.GetUserRoutings(), 1)
	r.True(proto.Equal(&pb.UserRouting{
		User:      user,
		ToStorage: yamlDestination,
	}, routings.GetUserRoutings()[0]))

	usersOnly, err := deployment.chorus.PolicyClient.ListRoutings(ctx, &pb.RoutingsRequest{HideBucketRoutings: true})
	r.NoError(err)

	r.Empty(usersOnly.GetBucketRoutings())
	r.Len(usersOnly.GetUserRoutings(), 1)
	r.True(proto.Equal(&pb.UserRouting{
		User:      user,
		ToStorage: yamlDestination,
	}, usersOnly.GetUserRoutings()[0]))

	t.Log("Restore access to the empty credential prefix")
	for _, file := range tokenFiles {
		r.NoError(os.Rename(file+".withheld", file))
	}

	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source:          {},
		destination:     {},
		yamlSource:      {staticAlias: static.AccessKeyID},
		yamlDestination: {staticAlias: staticDst.AccessKeyID},
	})

	deployment.waitProxy(t, sourceBucket, seedObjectKey, vaultSrc, invalidAccessKey)
	deployment.expectProxyDenied(t, sourceBucket, seedObjectKey, vaultSrc, invalidAccessKey)

	_, err = deployment.chorus.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.Equal(codes.NotFound, status.Code(err), "an empty Vault prefix is healthy and has no aliases")

	t.Log("Publish both aliases and check which keys sign each hop")
	deployment.publish(t, deployment.sourcePath, dynamicAlias, vaultSrc, createOnly)
	deployment.publish(t, deployment.sourcePath, routedAlias, routeSrc, createOnly)
	deployment.publish(t, deployment.destPath, dynamicAlias, vaultDst, createOnly)
	deployment.publish(t, deployment.destPath, routedAlias, routeDst, createOnly)

	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source: {
			routedAlias:  routeSrc.AccessKeyID,
			dynamicAlias: vaultSrc.AccessKeyID,
		},
		destination: {
			routedAlias:  routeDst.AccessKeyID,
			dynamicAlias: vaultDst.AccessKeyID,
		},
		yamlSource:      {staticAlias: static.AccessKeyID},
		yamlDestination: {staticAlias: staticDst.AccessKeyID},
	})

	start = deployment.sourceRequests.count()
	deployment.waitProxy(t, sourceBucket, seedObjectKey, vaultSrc, objectWithPayload(coldStartPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, sourceBucket, seedObjectKey, vaultSrc.AccessKeyID)

	deployment.expectProxyDenied(t, sourceBucket, seedObjectKey, deployment.pair("unknown"), invalidAccessKey)

	before := deployment.counters()
	deployment.replicate(t, id)

	deployment.sourceRequests.requireSigned(t, before.source, http.MethodGet, sourceBucket, seedObjectKey, vaultSrc.AccessKeyID)
	deployment.destinationRequests.requireSigned(t, before.destination, http.MethodPut, destBucket, seedObjectKey, vaultDst.AccessKeyID)
	expectDirectGet(t, deployment.dst, destBucket, seedObjectKey, vaultDst, coldStartPayload)

	_, err = deployment.chorus.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      routedAlias,
		Bucket:    &routeBucket,
		ToStorage: destination,
	})
	r.NoError(err)

	start = deployment.destinationRequests.count()
	deployment.waitProxy(t, routeBucket, seedObjectKey, routeSrc, objectWithPayload(routedObjectPayload))
	deployment.destinationRequests.requireSigned(t, start, http.MethodGet, routeBucket, seedObjectKey, routeDst.AccessKeyID)

	t.Log("Revoke only the routed destination")
	deployment.operator.delete(t, deployment.destPath.data(t, routedAlias), http.StatusNoContent)
	deployment.waitProxy(t, routeBucket, seedObjectKey, routeSrc, credentialsUnavailable)

	start = deployment.sourceRequests.count()
	// Revoking the destination alias must leave the source alias usable immediately.
	requireObjectGET(ctx, r, deployment.chorus.ProxyAddr, sourceBucket, seedObjectKey, routeSrc, objectWithPayload(coldStartPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, sourceBucket, seedObjectKey, routeSrc.AccessKeyID)

	deployment.expectProxyDenied(t, routeBucket, seedObjectKey, routeSrc, credentialsUnavailable)
}

// A cached client can keep signing with an old secret even when the access key ID stays the same.
func (e *credentialEnvironment) sameAccessKeyRotation(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("Replicating with the original secret to warm the Worker and Proxy clients")
	deployment := e.newDeployment(t, "rotate", readVaultProvider, readVaultProvider)

	old := deployment.pair("vault-src")
	dstPair := deployment.pair("vault-dst")
	observer := deployment.pair("observer-old")
	nextObserver := deployment.pair("observer-new")

	deployment.src.addUser(t, old)
	deployment.src.addUser(t, observer)
	deployment.src.addUser(t, nextObserver)
	deployment.dst.addUser(t, dstPair)

	srcBucket := "vault-rotate-src"
	dstBucket := "vault-rotate-dst"
	deployment.src.makeBucket(t, srcBucket)

	putObject(t, deployment.src.root, srcBucket, seedObjectKey, preRotationPayload)

	deployment.publish(t, deployment.sourcePath, dynamicAlias, old, createOnly)
	deployment.publish(t, deployment.sourcePath, observerAlias, observer, createOnly)
	deployment.publish(t, deployment.destPath, dynamicAlias, dstPair, createOnly)

	deployment.start(t, nil, nil)
	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source: {
			dynamicAlias:  old.AccessKeyID,
			observerAlias: observer.AccessKeyID,
		},
		destination: {dynamicAlias: dstPair.AccessKeyID},
	})

	deployment.waitProxy(t, srcBucket, seedObjectKey, old, objectWithPayload(preRotationPayload))

	id := replicationID(srcBucket, dstBucket)
	deployment.replicate(t, id)
	expectDirectGet(t, deployment.dst, dstBucket, seedObjectKey, dstPair, preRotationPayload)

	queue := deployment.warmEventQueue(t, id, old, dstPair)

	t.Log("Rotate the secret in MinIO first and verify the old signature fails there")
	fresh := s3.CredentialsV4{
		AccessKeyID:     old.AccessKeyID,
		SecretAccessKey: deployment.pair("replacement").SecretAccessKey,
	}
	deployment.src.setUserSecret(t, fresh)

	expectDirectGet(t, deployment.src, srcBucket, seedObjectKey, fresh, preRotationPayload)
	requireObjectGET(ctx, r, deployment.src.address, srcBucket, seedObjectKey, old, signatureMismatch)

	// Vault reads aliases concurrently. The observer shows refresh progress.
	// The completed copy below proves that the Worker used the new secret.
	t.Log("Publishing the new secret and waiting for the Worker to refresh")
	deployment.publish(t, deployment.sourcePath, dynamicAlias, fresh, initialVersion)
	deployment.publish(t, deployment.sourcePath, observerAlias, nextObserver, initialVersion)

	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source: {
			dynamicAlias:  fresh.AccessKeyID,
			observerAlias: nextObserver.AccessKeyID,
		},
		destination: {dynamicAlias: dstPair.AccessKeyID},
	})

	deployment.waitProxy(t, srcBucket, seedObjectKey, fresh, objectWithPayload(preRotationPayload))
	deployment.expectProxyDenied(t, srcBucket, seedObjectKey, old, signatureMismatch)

	t.Log("Pause delivery to distinguish the Proxy upload from the Worker copy")

	r.NoError(deployment.inspector.PauseQueue(queue))
	beforeUpload := deployment.sourceRequests.count()
	putObject(t, minioClient(t, deployment.chorus.ProxyAddr, fresh), srcBucket, rotationEventKey, rotationEventPayload)

	task, _ := deployment.pendingCopy(t, queue, id, rotationEventKey)
	deployment.sourceRequests.requireSigned(t, beforeUpload, http.MethodPut, srcBucket, rotationEventKey, fresh.AccessKeyID)
	deployment.sourceRequests.requireSigned(t, beforeUpload, http.MethodHead, srcBucket, rotationEventKey, fresh.AccessKeyID)

	t.Log("Resuming the queue and checking that the Worker copies the new upload")
	beforeWorker := deployment.counters()
	r.NoError(deployment.inspector.UnpauseQueue(queue))
	deployment.waitForCopy(t, queue, task.ID)

	deployment.sourceRequests.requireSigned(t, beforeWorker.source, http.MethodGet, srcBucket, rotationEventKey, fresh.AccessKeyID)
	deployment.destinationRequests.requireSigned(t, beforeWorker.destination, http.MethodPut, dstBucket, rotationEventKey, dstPair.AccessKeyID)
	expectDirectGet(t, deployment.dst, dstBucket, rotationEventKey, dstPair, rotationEventPayload)
}

// Removing an alias must prevent new work without losing a copy already in the queue.
func (e *credentialEnvironment) aliasRevocationAndWorkerRetry(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("Starting a replication and waiting for the initial event copy to finish")
	deployment := e.newDeployment(t, "revoke", readVaultProvider, readVaultProvider)

	srcPair := deployment.pair("vault-src")
	dstPair := deployment.pair("vault-dst")

	deployment.src.addUser(t, srcPair)
	deployment.dst.addUser(t, dstPair)

	srcBucket := "vault-revoke-src"
	dstBucket := "vault-revoke-dst"
	unadmittedSrc := "vault-revoke-new-src"
	unadmittedDst := "vault-revoke-new-dst"

	deployment.src.makeBucket(t, srcBucket)
	deployment.src.makeBucket(t, unadmittedSrc)

	deployment.publish(t, deployment.sourcePath, dynamicAlias, srcPair, createOnly)
	deployment.publish(t, deployment.destPath, dynamicAlias, dstPair, createOnly)

	deployment.start(t, nil, nil)
	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source:      {dynamicAlias: srcPair.AccessKeyID},
		destination: {dynamicAlias: dstPair.AccessKeyID},
	})

	id := replicationID(srcBucket, dstBucket)
	deployment.replicate(t, id)
	queue := deployment.warmEventQueue(t, id, srcPair, dstPair)

	t.Log("Capture the original pending task and its source version")

	r.NoError(deployment.inspector.PauseQueue(queue))
	putObject(t, minioClient(t, deployment.chorus.ProxyAddr, srcPair), srcBucket, queuedObjectKey, queuedObjectPayload)

	task, event := deployment.pendingCopy(t, queue, id, queuedObjectKey)

	rc := util.NewRedis(deployment.workerConf.Redis, deployment.workerConf.Redis.MetaDB)
	t.Cleanup(func() { r.NoError(rc.Close()) })

	versions := meta.NewVersionService(rc)
	beforeVersion, err := versions.GetObj(ctx, event.ID, event.Object)
	r.NoError(err)
	r.Positive(beforeVersion.From)
	r.Zero(beforeVersion.To)

	t.Log("Revoke the source while the original upload is queued")
	deployment.operator.delete(t, deployment.sourcePath.data(t, dynamicAlias), http.StatusNoContent)

	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source:      {},
		destination: {dynamicAlias: dstPair.AccessKeyID},
	})

	deployment.waitProxy(t, srcBucket, queuedObjectKey, srcPair, invalidAccessKey)

	retained, err := deployment.chorus.PolicyClient.GetReplication(ctx, id)
	r.NoError(err)
	r.True(proto.Equal(id, retained.GetId()), "revocation leaves the original replication policy")

	listed, err := deployment.chorus.PolicyClient.ListReplications(ctx, &pb.ListReplicationsRequest{
		Filter: &pb.ListReplicationsRequest_Filter{User: new(dynamicAlias)},
	})
	r.NoError(err)
	r.Len(listed.GetReplications(), 1)
	r.True(proto.Equal(id, listed.GetReplications()[0].GetId()), "the explicit user filter finds the retained policy")

	t.Log("Reject new replication without changing the route or creating a queue")
	queues, err := deployment.inspector.Queues()
	r.NoError(err)

	unadmitted := replicationID(unadmittedSrc, unadmittedDst)
	_, err = deployment.chorus.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: unadmitted})
	r.Equal(codes.NotFound, status.Code(err))

	_, err = deployment.chorus.PolicyClient.GetReplication(ctx, unadmitted)
	r.Equal(codes.NotFound, status.Code(err))

	view, err := deployment.chorus.PolicyClient.TestProxy(ctx, &pb.TestProxyRequest{
		User:   unadmitted.GetUser(),
		Bucket: unadmitted.GetFromBucket(),
	})
	r.NoError(err)

	r.False(view.GetIsBlocked())
	r.Equal(unadmitted.GetFromStorage(), view.GetRouteToStorage())
	r.Empty(view.GetReplications(), "rejected admission leaves no replication policy")

	afterQueues, err := deployment.inspector.Queues()
	r.NoError(err)
	r.ElementsMatch(queues, afterQueues, "rejected admission creates no queue")

	expectDirectGet(t, deployment.src, srcBucket, queuedObjectKey, srcPair, queuedObjectPayload)
	deployment.expectProxyDenied(t, srcBucket, queuedObjectKey, srcPair, invalidAccessKey)

	t.Log("Wait for the original task to enter retry without contacting S3")
	beforeWorker := deployment.counters()
	r.NoError(deployment.inspector.UnpauseQueue(queue))

	var retry *asynq.TaskInfo
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)
		info, err := deployment.inspector.GetTaskInfo(queue, task.ID)
		check.NoError(err)
		check.Equal(asynq.TaskStateRetry, info.State)
		check.Positive(info.Retried)
		retry = info
	}, waitBudget, poll)

	r.NoError(deployment.inspector.PauseQueue(queue))
	r.Equal(beforeWorker, deployment.counters(), "retryable revocation must fail before any S3 requests")

	r.Equal(task.ID, retry.ID)
	r.Equal(tasks.TypeObjectSync, retry.Type)
	r.Equal(task.Payload, retry.Payload, "the same key and generation remain attached to the original task")

	r.True(strings.Contains(retry.LastErr, unavailableReason), "retry error must include %q", unavailableReason)
	for _, sensitive := range []string{
		srcPair.SecretAccessKey,
		dstPair.SecretAccessKey,
		deployment.sourcePath.String(),
		deployment.workerToken.client.Token(),
	} {
		r.False(strings.Contains(retry.LastErr, sensitive), "retry error exposed sensitive provider data")
	}

	duringVersion, err := versions.GetObj(ctx, event.ID, event.Object)
	r.NoError(err)
	r.Equal(beforeVersion, duringVersion, "destination version must remain unchanged after the failed attempt")

	beforeRestore, err := deployment.inspector.GetQueueInfo(queue)
	r.NoError(err)
	r.Positive(beforeRestore.FailedTotal)

	// Retrying the same task must preserve its source generation. Re-enqueuing
	// the upload would hide a dropped retry.
	t.Log("Restore the alias and let the existing retry finish")
	deployment.publish(t, deployment.sourcePath, dynamicAlias, srcPair, initialVersion)

	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source:      {dynamicAlias: srcPair.AccessKeyID},
		destination: {dynamicAlias: dstPair.AccessKeyID},
	})

	r.NoError(deployment.inspector.UnpauseQueue(queue))
	after := deployment.waitForCopy(t, queue, task.ID)
	previousCopies := beforeRestore.ProcessedTotal - beforeRestore.FailedTotal
	r.Equal(previousCopies+1, after.ProcessedTotal-after.FailedTotal, "resuming the queue must complete exactly one copy")

	deployment.sourceRequests.requireSigned(t, beforeWorker.source, http.MethodGet, srcBucket, queuedObjectKey, srcPair.AccessKeyID)
	deployment.destinationRequests.requireSigned(t, beforeWorker.destination, http.MethodPut, dstBucket, queuedObjectKey, dstPair.AccessKeyID)
	expectDirectGet(t, deployment.dst, dstBucket, queuedObjectKey, dstPair, queuedObjectPayload)

	finalVersion, err := versions.GetObj(ctx, event.ID, event.Object)
	r.NoError(err)
	r.Equal(beforeVersion.From, finalVersion.From, "retry must preserve the original source version")
	r.Equal(beforeVersion.From, finalVersion.To, "retry must copy the original source version")
}

// Prove which provider serves each storage and distinguish a read-only binding from a denied Vault token.
func (e *credentialEnvironment) mixedRedisAndReadOnlyManagement(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("Preparing independent Vault, Redis and inline S3 identities")
	deployment := e.newDeployment(t, "mixed", readVaultProvider, redisProvider)

	yamlPair := deployment.pair("yaml")
	dormant := deployment.pair("dormant")
	custom := deployment.pair("custom")
	sibling := deployment.pair("sibling")
	visible := deployment.pair("live-vault")

	for _, pair := range []s3.CredentialsV4{
		yamlPair,
		dormant,
		visible,
	} {
		deployment.src.addUser(t, pair)
	}
	deployment.dst.addUser(t, sibling)

	srcBucket := "vault-mixed-src"
	dstBucket := "vault-mixed-sibling"
	yamlBucket := "vault-mixed-yaml"

	deployment.src.makeBucket(t, srcBucket)
	deployment.src.makeBucket(t, yamlBucket)
	deployment.dst.makeBucket(t, dstBucket)

	putObject(t, deployment.src.root, srcBucket, mixedProviderObjectKey, vaultObjectPayload)
	putObject(t, deployment.src.root, yamlBucket, mixedProviderObjectKey, inlineObjectPayload)
	putObject(t, deployment.dst.root, dstBucket, mixedProviderObjectKey, redisObjectPayload)

	deployment.publish(t, deployment.sourcePath, dynamicAlias, visible, createOnly)

	t.Log("Prove the Worker token can update the alias directly before using the read-only binding")
	workerPolicy := env.VaultPolicy{Name: deployment.prefix + "-write-capable-worker"}
	deployment.sourcePath.grantList(&workerPolicy)
	workerPolicy.Grant(deployment.sourcePath.allAliases(), "create", "read", "update")
	deployment.workerToken = e.issueToken(t, workerPolicy)

	overwrite := kvPayload(s3Keys(visible), initialVersion)
	deployment.workerToken.post(t, deployment.sourcePath.data(t, dynamicAlias), overwrite, http.StatusOK)

	deployment.start(t, map[string]s3.CredentialsV4{staticAlias: custom}, map[string]objstore.Storage{
		yamlSource: configuredYAMLStorage(deployment.sourceRequests.address, yamlPair),
	})

	t.Log("Seed a valid Redis credential for the Vault-bound source through the legacy service")
	rc := util.NewRedis(deployment.workerConf.Redis, deployment.workerConf.Redis.MetaDB)
	t.Cleanup(func() { r.NoError(rc.Close()) })

	legacyCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)

	old := deployment.workerConf.Storage
	old.DynamicCredentials = objstore.DynamicCredentialsConfig{
		Enabled:        true,
		MasterPassword: redisMasterPassword,
		PollInterval:   credentialPoll,
	}

	old.Storages = maps.Clone(old.Storages)
	sourceConfig := old.Storages[source]
	sourceConfig.CredentialProvider = ""
	old.Storages[source] = sourceConfig

	legacy, err := objstore.NewCredsSvcWithProviders(legacyCtx, &old, deployment.workerConf.CredentialProviders, rc)
	r.NoError(err)
	r.NoError(legacy.SetS3Credentials(ctx, source, dormantAlias, dormant))
	cancel()

	t.Log("Route the Vault user to the Redis-backed destination")
	err = setStorageUser(ctx, deployment.chorus.ChorusClient, destination, dynamicAlias, sibling)
	r.NoError(err)

	_, err = deployment.chorus.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      dynamicAlias,
		Bucket:    &dstBucket,
		ToStorage: destination,
	})
	r.NoError(err)

	start := deployment.destinationRequests.count()
	deployment.waitProxy(t, dstBucket, mixedProviderObjectKey, visible, objectWithPayload(redisObjectPayload))
	deployment.destinationRequests.requireSigned(t, start, http.MethodGet, dstBucket, mixedProviderObjectKey, sibling.AccessKeyID)

	waitForIdentities(t, deployment.chorus.ChorusClient, map[string]map[string]string{
		source:      {dynamicAlias: visible.AccessKeyID},
		destination: {dynamicAlias: sibling.AccessKeyID},
		yamlSource:  {staticAlias: yamlPair.AccessKeyID},
	})

	start = deployment.sourceRequests.count()
	deployment.waitProxy(t, srcBucket, mixedProviderObjectKey, visible, objectWithPayload(vaultObjectPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, srcBucket, mixedProviderObjectKey, visible.AccessKeyID)

	_, err = deployment.chorus.PolicyClient.AddRouting(ctx, &pb.AddRoutingRequest{
		User:      staticAlias,
		Bucket:    &yamlBucket,
		ToStorage: yamlSource,
	})
	r.NoError(err)

	start = deployment.sourceRequests.count()
	deployment.waitProxy(t, yamlBucket, mixedProviderObjectKey, custom, objectWithPayload(inlineObjectPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, yamlBucket, mixedProviderObjectKey, yamlPair.AccessKeyID)

	expectDirectGet(t, deployment.src, srcBucket, mixedProviderObjectKey, dormant, vaultObjectPayload)
	deployment.expectProxyDenied(t, srcBucket, mixedProviderObjectKey, dormant, invalidAccessKey)

	// The same alias exists in both backends. Even a failed write to the wrong one could change its version.
	t.Log("Snapshot Redis and Vault before the denied credential updates")
	before, err := rc.HGetAll(ctx, dynamicCredentials).Result()
	r.NoError(err)

	for _, field := range []string{
		"version",
		"salt",
		fmt.Sprintf(redisS3Field, source, dormantAlias),
		fmt.Sprintf(redisS3Field, destination, dynamicAlias),
	} {
		r.NotEmpty(before[field], "expected encrypted Redis field %q", field)
	}

	record := deployment.operator.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusOK)

	t.Log("Reject the update through gRPC")
	denied := deployment.pair("denied-write")
	request := setStorageUserRequest(source, dynamicAlias, denied)

	_, err = deployment.chorus.ChorusClient.SetUserCredentials(ctx, request)
	requireReadOnlyStatus(t, status.Convert(err).Proto(), denied)

	t.Log("Reject the same update through the REST gateway")
	raw, err := protojson.Marshal(request)
	r.NoError(err)

	credentialURL, err := url.JoinPath(deployment.chorus.UrlHttpApi, "credentials")
	r.NoError(err)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, credentialURL, bytes.NewReader(raw))
	r.NoError(err)
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := testHTTPClient.Do(httpReq)
	r.NoError(err)
	body := readResponseBody(r, resp.Body)
	r.Equal(http.StatusForbidden, resp.StatusCode)

	r.False(bytes.Contains(body, []byte(denied.SecretAccessKey)), "gateway error contains the submitted secret")
	r.False(bytes.Contains(body, []byte(denied.AccessKeyID)), "gateway error contains the submitted access key")

	gateway := new(statuspb.Status)
	r.True(protojson.Unmarshal(body, gateway) == nil, "invalid gateway error")
	requireReadOnlyStatus(t, gateway, denied)

	t.Log("Verify both stored records and their versions are unchanged")
	after, err := rc.HGetAll(ctx, dynamicCredentials).Result()
	r.NoError(err)
	r.True(maps.Equal(before, after), "raw credentials hash, version and salt must stay identical")

	gotRecord := deployment.operator.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusOK)
	r.Equal(record.Metadata.Version, gotRecord.Metadata.Version)
	r.True(record.Data.raw == gotRecord.Data.raw, "the selected KV alias record must stay identical")

	exported, err := deployment.chorus.ChorusClient.GetProxyCredentials(ctx, &emptypb.Empty{})
	r.NoError(err)
	// A failed length assertion on the list would print the credential contents.
	exportedCount := len(exported.GetCredentials())
	r.Equal(1, exportedCount, "only the custom Proxy identity can be exported")

	cred := exported.GetCredentials()[0]
	r.Equal(staticAlias, cred.GetAlias())
	r.True(cred.GetAccessKey() == custom.AccessKeyID && cred.GetSecretKey() == custom.SecretAccessKey, "unexpected exported identity")
}

// Only the Worker can write the source. Its updates must not affect other aliases or the destination.
func (e *credentialEnvironment) writableVaultManagement(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("Setting up a writable source and a read-only destination")
	deployment := e.newDeployment(t, "write", writeVaultProvider, readVaultProvider)

	initial := deployment.pair("initial")
	rotated := deployment.pair("rotated")
	independent := deployment.pair("independent")
	dstPair := deployment.pair("destination")

	for _, pair := range []s3.CredentialsV4{
		initial,
		rotated,
		independent,
	} {
		deployment.src.addUser(t, pair)
	}
	deployment.dst.addUser(t, dstPair)

	srcBucket := "vault-write-src"
	dstBucket := "vault-write-dst"
	deployment.src.makeBucket(t, srcBucket)

	putObject(t, deployment.src.root, srcBucket, seedObjectKey, workerObjectPayload)

	t.Log("Schedule deletion of the neighboring alias after the test window")
	schedule := kvDeletionSchedule{DeleteVersionAfter: scheduledExpiry.String()}

	deployment.operator.post(t, path.Join(deployment.sourcePath.metadata(), observerAlias), schedule, http.StatusNoContent)
	deployment.publish(t, deployment.sourcePath, observerAlias, independent, createOnly)

	scheduled := deployment.operator.readS3(t, deployment.sourcePath, observerAlias, http.StatusOK)
	deadline, err := time.Parse(time.RFC3339Nano, scheduled.Metadata.DeletionTime)
	r.NoError(err)
	r.Greater(time.Until(deadline), waitBudget, "the scheduled alias must still be live when Chorus lists it")

	deployment.publish(t, deployment.destPath, dynamicAlias, dstPair, createOnly)

	deployment.start(t, nil, nil)

	identities := map[string]map[string]string{
		source:      {observerAlias: independent.AccessKeyID},
		destination: {dynamicAlias: dstPair.AccessKeyID},
	}
	waitForIdentities(t, deployment.chorus.ChorusClient, identities)

	deployment.waitProxy(t, srcBucket, seedObjectKey, independent, objectWithPayload(workerObjectPayload))
	deployment.expectProxyDenied(t, srcBucket, seedObjectKey, initial, invalidAccessKey)

	t.Log("Create the source alias through the Worker and start a replication")
	r.NoError(setStorageUser(ctx, deployment.chorus.ChorusClient, source, dynamicAlias, initial))

	initialRecord := deployment.operator.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusOK)
	r.Equal(int64(initialVersion), initialRecord.Metadata.Version)
	requireKVPair(t, initialRecord.Data, initial)

	identities[source][dynamicAlias] = initial.AccessKeyID
	waitForIdentities(t, deployment.chorus.ChorusClient, identities)

	start := deployment.sourceRequests.count()
	deployment.waitProxy(t, srcBucket, seedObjectKey, initial, objectWithPayload(workerObjectPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, srcBucket, seedObjectKey, initial.AccessKeyID)

	id := replicationID(srcBucket, dstBucket)
	deployment.replicate(t, id)
	expectDirectGet(t, deployment.dst, dstBucket, seedObjectKey, dstPair, workerObjectPayload)

	t.Log("Check the provider ACLs and the destination binding separately")
	rotation := kvPayload(s3Keys(rotated), initialVersion)
	deployment.proxyToken.post(t, deployment.sourcePath.data(t, dynamicAlias), rotation, http.StatusForbidden)
	deployment.workerToken.post(t, deployment.destPath.data(t, dynamicAlias), rotation, http.StatusForbidden)

	err = setStorageUser(ctx, deployment.chorus.ChorusClient, destination, dynamicAlias, rotated)
	requireReadOnlyStatus(t, status.Convert(err).Proto(), rotated)

	t.Log("Rotate just the source alias")
	r.NoError(setStorageUser(ctx, deployment.chorus.ChorusClient, source, dynamicAlias, rotated))

	rotatedRecord := deployment.operator.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusOK)
	r.Equal(int64(rotatedVersion), rotatedRecord.Metadata.Version)
	requireKVPair(t, rotatedRecord.Data, rotated)

	independentRecord := deployment.operator.readS3(t, deployment.sourcePath, observerAlias, http.StatusOK)
	r.Equal(int64(initialVersion), independentRecord.Metadata.Version, "the write must leave other aliases at their original version")
	requireKVPair(t, independentRecord.Data, independent)

	destRecord := deployment.operator.readS3(t, deployment.destPath, dynamicAlias, http.StatusOK)
	r.Equal(int64(initialVersion), destRecord.Metadata.Version, "the write must leave the same alias at other storages at its original version")
	requireKVPair(t, destRecord.Data, dstPair)

	identities[source][dynamicAlias] = rotated.AccessKeyID
	waitForIdentities(t, deployment.chorus.ChorusClient, identities)

	start = deployment.sourceRequests.count()
	deployment.waitProxy(t, srcBucket, seedObjectKey, rotated, objectWithPayload(workerObjectPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, srcBucket, seedObjectKey, rotated.AccessKeyID)

	expectDirectGet(t, deployment.src, srcBucket, seedObjectKey, initial, workerObjectPayload)
	deployment.expectProxyDenied(t, srcBucket, seedObjectKey, initial, invalidAccessKey)

	before := deployment.counters()
	queue := deployment.warmEventQueue(t, id, rotated, dstPair)
	deployment.sourceRequests.requireSigned(t, before.source, http.MethodGet, srcBucket, warmEventKey, rotated.AccessKeyID)
	deployment.destinationRequests.requireSigned(t, before.destination, http.MethodPut, dstBucket, warmEventKey, dstPair.AccessKeyID)

	t.Log("Soft-delete the source and verify the independent alias still works")
	deployment.operator.delete(t, deployment.sourcePath.data(t, dynamicAlias), http.StatusNoContent)
	tombstone := deployment.operator.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusNotFound)
	r.Equal(rotatedRecord.Metadata.Version, tombstone.Metadata.Version)

	delete(identities[source], dynamicAlias)
	waitForIdentities(t, deployment.chorus.ChorusClient, identities)
	deployment.waitProxy(t, srcBucket, seedObjectKey, rotated, invalidAccessKey)

	expectDirectGet(t, deployment.src, srcBucket, seedObjectKey, rotated, workerObjectPayload)
	deployment.expectProxyDenied(t, srcBucket, seedObjectKey, rotated, invalidAccessKey)
	deployment.waitProxy(t, srcBucket, seedObjectKey, independent, objectWithPayload(workerObjectPayload))

	_, err = deployment.chorus.PolicyClient.AvailableBuckets(ctx, &pb.AvailableBucketsRequest{
		User:        dynamicAlias,
		FromStorage: source,
		ToStorage:   destination,
	})
	r.Equal(codes.NotFound, status.Code(err), "the healthy provider has no live pair for this alias")

	t.Log("Restore using the tombstone version and reuse the original replication")
	restored := deployment.pair("restored")
	deployment.src.addUser(t, restored)
	r.NoError(setStorageUser(ctx, deployment.chorus.ChorusClient, source, dynamicAlias, restored))

	restoredRecord := deployment.operator.readS3(t, deployment.sourcePath, dynamicAlias, http.StatusOK)
	r.Equal(tombstone.Metadata.Version+1, restoredRecord.Metadata.Version, "the write must use the soft-deleted KV version")
	requireKVPair(t, restoredRecord.Data, restored)

	identities[source][dynamicAlias] = restored.AccessKeyID
	waitForIdentities(t, deployment.chorus.ChorusClient, identities)

	start = deployment.sourceRequests.count()
	deployment.waitProxy(t, srcBucket, seedObjectKey, restored, objectWithPayload(workerObjectPayload))
	deployment.sourceRequests.requireSigned(t, start, http.MethodGet, srcBucket, seedObjectKey, restored.AccessKeyID)
	deployment.expectProxyDenied(t, srcBucket, seedObjectKey, rotated, invalidAccessKey)

	r.NoError(deployment.inspector.PauseQueue(queue))
	putObject(t, minioClient(t, deployment.chorus.ProxyAddr, restored), srcBucket, restoredObjectKey, restoredObjectPayload)
	task, _ := deployment.pendingCopy(t, queue, id, restoredObjectKey)

	before = deployment.counters()
	r.NoError(deployment.inspector.UnpauseQueue(queue))

	t.Log("Checking that the existing replication used the restored key")
	deployment.waitForCopy(t, queue, task.ID)
	deployment.sourceRequests.requireSigned(t, before.source, http.MethodGet, srcBucket, restoredObjectKey, restored.AccessKeyID)
	deployment.destinationRequests.requireSigned(t, before.destination, http.MethodPut, dstBucket, restoredObjectKey, dstPair.AccessKeyID)
	expectDirectGet(t, deployment.dst, dstBucket, restoredObjectKey, dstPair, restoredObjectPayload)
}
