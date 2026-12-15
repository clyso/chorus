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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/vault"
)

const (
	verifiedVaultVersion = 5
	sharedAccessKey      = "shared-id"
	sourceMaxStale       = time.Minute
	destinationMaxStale  = 2 * time.Minute
	vaultS3ListPath      = "/v1/chorus-kv/metadata/S3/source/"
	vaultS3ReadPath      = "/v1/chorus-kv/data/S3/source/vault-user"
	vaultSwiftListPath   = "/v1/chorus-kv/metadata/SWIFT/source/"
	vaultSwiftReadPath   = "/v1/chorus-kv/data/SWIFT/source/vault-user"
	vaultSiblingAlias    = "sibling"
	vaultDamagedAlias    = "damaged"
	vaultPeerAlias       = "healthy-peer"
	vaultUnreadableAlias = "unreadable"
	writePreflightRead   = 2
	knownVaultRevision   = 4
	competingAlias       = "other-user"
	initialVaultVersion  = 1
	writtenVaultVersion  = 2
	winningVaultVersion  = 3
)

// The simulated Vault starts with the original revision (the zero value).
const (
	vaultOriginal int32 = iota
	vaultDuplicateKey
	vaultRemoved
	vaultRestored
	vaultPartialScan
	vaultReplayed
	vaultWriting
	vaultDeleted
	vaultMalformed
)

const (
	unitStaticAlias         = "yaml-user"
	unitVaultAlias          = "vault-user"
	unitVaultProviderName   = "vault"
	unitVaultMount          = "chorus-kv"
	unitVaultPrefix         = "credentials"
	unitVaultFileMode       = 0o600
	unitCredentialAge       = 15 * time.Second
	unitVaultPollInterval   = unitCredentialAge / 2
	unitVaultRequestTimeout = 5 * time.Second
	unitSignalTimeout       = 3 * time.Second
	unitVaultTargetKey      = "target-id"
	unitVaultSecret         = "test-value"
	unitVaultRotatedSecret  = "test-rotation"
	unitVaultTombstoneTime  = "2000-01-01T00:00:00Z"
	unitVaultListMethod     = "LIST"
	unitVaultResponseLimit  = 1 << 20
)

var unitStaticPair = s3.CredentialsV4{
	AccessKeyID:     "yaml-id",
	SecretAccessKey: "synthetic-yaml-key",
}

// This type describes the expected wire names independently of the production encoder.
type vaultSwiftReply struct {
	Username   string `json:"username"`
	Password   string `json:"password"`
	DomainName string `json:"domainName"`
	TenantName string `json:"tenantName"`
}

func TestVaultCredentialDocument(t *testing.T) {
	r := require.New(t)

	// The malformed JSON and duplicate field names must reach the decoder verbatim.
	t.Log("reject incomplete, misspelled and ambiguous S3 documents")
	for i, invalid := range []string{
		`{}`,
		`null`,
		`{"accessKeyID":"id"}`,
		`{"accessKeyID":"","secretAccessKey":"value"}`,
		`{"AccessKeyID":"id","secretAccessKey":"value"}`,
		`{"accessKeyID":"id","secretAccessKey":"value","other":"synthetic-extra"}`,
		`{"accessKeyID":"id","accessKeyID":"duplicate","secretAccessKey":"value"}`,
		`{"accessKeyID":"id","secretAccessKey":"\uD800"}`,
		`{"accessKeyID":"id","secretAccessKey":"value"}{}`,
	} {
		_, err := decodeCredentialDocument(dom.S3, []byte(invalid))
		r.Error(err, "invalid S3 document %d", i)
		r.False(strings.Contains(err.Error(), "synthetic-extra"), "the invalid field value leaked into the error")
		r.ErrorIs(err, dom.ErrCredentialsUnavailable, "invalid S3 document %d", i)
	}

	t.Log("round trip the four required Swift fields under their exact wire names")
	swiftPair := credentialPair{
		swift: swift.Credentials{
			Username:   "test-user",
			Password:   unitVaultSecret,
			DomainName: "test-domain",
			TenantName: "test-tenant",
		},
	}

	encoded, err := encodeCredentialDocument(dom.Swift, swiftPair)
	r.NoError(err)

	var wire vaultSwiftReply
	r.True(json.Unmarshal(encoded, &wire, json.RejectUnknownMembers(true)) == nil, "invalid Swift wire format")
	r.True(swift.Credentials(wire) == swiftPair.swift, "Swift fields changed on the wire")

	got, err := decodeCredentialDocument(dom.Swift, encoded)
	r.NoError(err)
	r.True(swiftPair == got, "Swift credential pair changed during decoding")

	t.Log("reject aliases that could change the requested location or select multiple records")
	storage := VaultStoragePath{
		Prefix:      unitVaultPrefix,
		StorageType: dom.S3,
		StorageName: providerStorage,
	}

	for _, alias := range []string{
		"",
		".",
		"..",
		"a/b",
		"a:b",
		"a*b",
		"a?b",
		"a[b",
		"a]b",
		"a\\b",
		"a\x7fb",
		"a\nb",
	} {
		_, err := storage.Credential(alias)
		r.ErrorIs(err, dom.ErrInvalidArg, "invalid alias %q", alias)
	}
}

type vaultPathCase struct {
	name    string
	path    string
	storage VaultStoragePath
	alias   string
}

func TestVaultCredentialPath(t *testing.T) {
	// The expected strings are the operator-facing layout, independent of the path builder.
	for _, tt := range []vaultPathCase{
		{
			name: "withoutPrefix",
			path: "S3/source/vault-user",
			storage: VaultStoragePath{
				StorageType: dom.S3,
				StorageName: providerStorage,
			},
			alias: unitVaultAlias,
		},
		{
			name: "nestedPrefix",
			path: "team/credentials/SWIFT/source/vault-user",
			storage: VaultStoragePath{
				Prefix:      "team/credentials",
				StorageType: dom.Swift,
				StorageName: providerStorage,
			},
			alias: unitVaultAlias,
		},
		{
			name: "typeNameInsidePrefix",
			path: "archive/S3/backups/S3/source/team 1",
			storage: VaultStoragePath{
				Prefix:      "archive/S3/backups",
				StorageType: dom.S3,
				StorageName: providerStorage,
			},
			alias: "team 1",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			key, err := tt.storage.Credential(tt.alias)
			r.NoError(err)
			r.Equal(tt.path, key.String())

			parsed, err := ParseVaultCredentialPath(tt.path)
			r.NoError(err)
			r.Equal(key, parsed)
			r.Equal(tt.storage, parsed.VaultStoragePath)
			r.Equal(tt.alias, parsed.CredentialName)
		})
	}

	t.Run("rejectAmbiguousPaths", func(t *testing.T) {
		r := require.New(t)
		t.Log("Reject missing fields, relative paths and selectors before joining any segments")
		for _, raw := range []string{
			"",
			"S3/source",
			"/S3/source/user",
			"credentials//S3/source/user",
			"credentials/../S3/source/user",
			"credentials/s3/source/user",
			"credentials/S3/./user",
			"credentials/S3//user",
			"credentials/S3/source/",
			"credentials/S3/source/..",
			"credentials/S3/source/user:other",
			"credentials/S3/source/*",
			"credentials/S3/source/%2f",
		} {
			_, err := ParseVaultCredentialPath(raw)
			r.ErrorIs(err, dom.ErrInvalidArg, "path %q", raw)
		}
	})
}

type vaultSnapshotLookup struct {
	name string
	call func(*credsSvc) error
}

// Every way to look up an alias must respect the same freshness limit after a failed refresh.
func TestVaultSnapshotLifecycle(t *testing.T) {
	verified := s3CredentialDocument{
		AccessKeyID:     "verified-id",
		SecretAccessKey: "synthetic-v1",
	}
	changed := s3CredentialDocument{
		AccessKeyID:     "changed-id",
		SecretAccessKey: "synthetic-v2",
	}

	for _, check := range []vaultSnapshotLookup{
		{
			name: "FindS3Credentials",
			call: func(svc *credsSvc) error {
				_, _, err := svc.FindS3Credentials(providerStorage, verified.AccessKeyID)
				return err
			},
		},
		{
			name: "GetS3Credentials",
			call: func(svc *credsSvc) error {
				_, err := svc.GetS3Credentials(providerStorage, unitVaultAlias)
				return err
			},
		},
		{
			name: "HasUser",
			call: func(svc *credsSvc) error { return svc.HasUser(providerStorage, unitVaultAlias) },
		},
		{
			name: "ListUserIdentities",
			call: func(svc *credsSvc) error {
				_, err := svc.ListUserIdentities(providerStorage)
				return err
			},
		},
	} {
		t.Run(check.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			var reply atomic.Pointer[http.HandlerFunc]
			setReply := func(handler http.HandlerFunc) { reply.Store(&handler) }
			settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
				reply.Load().ServeHTTP(w, req)
			})

			source, svc, elapsed := manualVaultService(t, settings, CredentialReadOnly)

			t.Log("start with no snapshot and publish a verified pair")
			r.ErrorIs(check.call(svc), dom.ErrCredentialsUnavailable, "the first refresh is still pending")

			setReply(singleVaultAlias(t, verifiedVaultVersion, verified))
			r.NoError(source.refresh(ctx))

			t.Log("renew the snapshot at the same revision with the JSON fields in reverse order")
			elapsed.Store(int64(unitVaultPollInterval))
			reordered := jsontext.Value(`{"secretAccessKey":"synthetic-v1","accessKeyID":"verified-id"}`)
			setReply(singleVaultAlias(t, verifiedVaultVersion, reordered))
			r.NoError(source.refresh(ctx), "unchanged same-version reads renew age, including reordered fields")

			t.Log("keep using the renewed snapshot through a temporary failure")
			setReply(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
			r.ErrorIs(source.refresh(ctx), errCredentialTemporary)
			r.NoError(check.call(svc))

			t.Log("hold a second failed refresh across the expiry of the renewed snapshot")
			started := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })

			setReply(func(w http.ResponseWriter, req *http.Request) {
				close(started)
				select {
				case <-req.Context().Done():
				case <-release:
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			})

			var refresh sync.WaitGroup
			var refreshErr error
			refresh.Go(func() { refreshErr = source.refresh(ctx) })
			t.Cleanup(func() {
				unblock()
				refresh.Wait()
			})

			awaitSignal(t, started)

			elapsed.Store(int64(unitVaultPollInterval + unitCredentialAge - time.Nanosecond))
			r.NoError(check.call(svc), "one nanosecond before expiry")

			elapsed.Add(int64(time.Nanosecond))
			r.ErrorIs(check.call(svc), dom.ErrCredentialsUnavailable, "at the expiry boundary")

			unblock()
			refresh.Wait()
			r.ErrorIs(refreshErr, errCredentialTemporary)

			t.Log("reject an older revision and a changed pair at the same revision")
			setReply(singleVaultAlias(t, verifiedVaultVersion-1, verified))
			r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable, "expiration keeps the alias revision")

			setReply(singleVaultAlias(t, verifiedVaultVersion, changed))
			r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable, "a revision cannot identify different pairs")

			setReply(singleVaultAlias(t, verifiedVaultVersion, verified))
			r.NoError(source.refresh(ctx))
			r.NoError(check.call(svc))

			t.Log("a contradictory LIST response cannot establish revocation")
			setReply(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNotFound)
				writeVaultJSON(t, w, vaultTestEnvelope[vaultTestKeys]{
					Errors: []string{},
					Data:   vaultTestKeys{Keys: []string{unitVaultAlias}},
				})
			})

			r.Error(source.refresh(ctx))
			r.ErrorIs(check.call(svc), dom.ErrCredentialsUnavailable)

			setReply(singleVaultAlias(t, verifiedVaultVersion, verified))
			r.NoError(source.refresh(ctx), "the previous revision can still be verified")
			r.NoError(check.call(svc))

			t.Log("revoke access while the snapshot is still fresh")
			setReply(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })

			denied := source.refresh(ctx)
			r.ErrorIs(denied, vault.ErrDenied)
			r.ErrorContains(denied, "unable to list Vault credentials")
			r.ErrorContains(denied, "HTTP 403")
			r.ErrorIs(check.call(svc), dom.ErrCredentialsUnavailable, "a definitive failure retires a fresh view")

			t.Log("restore access with a newer revision")
			setReply(singleVaultAlias(t, verifiedVaultVersion+1, changed))
			r.NoError(source.refresh(ctx))

			_, _, err := svc.FindS3Credentials(providerStorage, changed.AccessKeyID)
			r.NoError(err)

			_, _, err = svc.FindS3Credentials(providerStorage, verified.AccessKeyID)
			r.ErrorIs(err, dom.ErrNotFound)
		})
	}
}

func singleVaultAlias[T vaultTestDocument](t *testing.T, version int64, document T) http.HandlerFunc {
	t.Helper()

	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method == unitVaultListMethod {
			writeVaultList(t, w, unitVaultAlias)
			return
		}

		writeVaultReply(t, w, version, document)
	}
}

func TestCredentialProviderDiscovery(t *testing.T) {
	r := require.New(t)

	var phase atomic.Int32
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/v1/chorus-kv/metadata/credentials/S3/source/":
			if phase.Load() == vaultDuplicateKey {
				writeVaultList(t, w, unitVaultAlias, "collision")
				return
			}
			writeVaultList(t, w, unitVaultAlias, "directory/")
		case "/v1/chorus-kv/metadata/credentials/S3/destination/":
			writeVaultList(t, w, unitVaultAlias)

		case "/v1/chorus-kv/data/credentials/S3/source/vault-user":
			if phase.Load() == vaultRemoved {
				writeVaultMissing(t, w)
				return
			}

			version := int64(1)
			if phase.Load() == vaultRestored {
				version = 2
			}

			writeVaultReply(t, w, version, s3CredentialDocument{
				AccessKeyID:     sharedAccessKey,
				SecretAccessKey: "test-source",
			})
		case "/v1/chorus-kv/data/credentials/S3/source/collision":
			writeVaultReply(t, w, 1, s3CredentialDocument{
				AccessKeyID:     sharedAccessKey,
				SecretAccessKey: "test-duplicate",
			})

		case "/v1/chorus-kv/data/credentials/S3/destination/vault-user":
			writeVaultReply(t, w, 1, s3CredentialDocument{
				AccessKeyID:     sharedAccessKey,
				SecretAccessKey: "test-destination",
			})
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	})

	conf := vaultTestConfig(settings)
	conf.Storage.Storages[providerDestination] = vaultTestStorage()

	svc, err := NewCredsSvcWithProviders(t.Context(), &conf.Storage, conf.CredentialProviders, nil)
	r.NoError(err)

	t.Log("discover the same access key independently in each storage")
	for _, store := range []string{
		providerStorage,
		providerDestination,
	} {
		r.NoError(svc.views[store].source.refresh(t.Context()))
		requireIdentities(t, svc, store, UserIdentity{
			Alias:     unitVaultAlias,
			AccessKey: sharedAccessKey,
		})

		alias, pair, err := svc.FindS3Credentials(store, sharedAccessKey)
		r.NoError(err)
		r.Equal(unitVaultAlias, alias)
		r.True(pair.SecretAccessKey == "test-"+store, "the secret came from another storage")
	}

	t.Log("introduce an ambiguous key only on the source")
	phase.Store(vaultDuplicateKey)
	r.NoError(svc.views[providerStorage].source.refresh(t.Context()))

	_, _, err = svc.FindS3Credentials(providerStorage, sharedAccessKey)
	r.ErrorIs(err, dom.ErrNotFound, "the ambiguous key cannot identify an alias")
	r.NoError(svc.HasUser(providerStorage, unitVaultAlias), "targeted lookup must still allow repair")

	_, _, err = svc.FindS3Credentials(providerDestination, sharedAccessKey)
	r.NoError(err)

	t.Log("remove the source alias")
	phase.Store(vaultRemoved)
	r.NoError(svc.views[providerStorage].source.refresh(t.Context()))
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrNotFound)

	_, _, err = svc.FindS3Credentials(providerStorage, sharedAccessKey)
	r.ErrorIs(err, dom.ErrNotFound)

	t.Log("replay the removed revision")
	phase.Store(vaultOriginal)
	r.ErrorIs(svc.views[providerStorage].source.refresh(t.Context()), dom.ErrCredentialsUnavailable)

	_, _, err = svc.FindS3Credentials(providerStorage, sharedAccessKey)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable, "a stale read must not reinstate a revoked version")

	t.Log("restore the source alias at a new revision")
	phase.Store(vaultRestored)
	r.NoError(svc.views[providerStorage].source.refresh(t.Context()))

	_, _, err = svc.FindS3Credentials(providerStorage, sharedAccessKey)
	r.NoError(err, "a new version can restore the alias")
}

type vaultProviderConnection struct {
	storage  string
	prefix   string
	maxStale time.Duration
	listPath string
	readPath string
}

func TestNamedVaultProvidersUseTheirOwnConnection(t *testing.T) {
	r := require.New(t)

	var writes atomic.Int32
	provider := func(connection vaultProviderConnection) *VaultCredentialConfig {
		t.Helper()

		token := "synthetic-token-" + connection.storage
		settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost {
				writes.Add(1)
			}
			if req.Header.Get("X-Vault-Token") != token {
				w.WriteHeader(http.StatusForbidden)
				return
			}

			switch {
			case req.Method == unitVaultListMethod && req.URL.Path == connection.listPath:
				writeVaultList(t, w, unitVaultAlias)
			case req.Method == http.MethodGet && req.URL.Path == connection.readPath:
				writeVaultReply(t, w, 1, s3CredentialDocument{
					AccessKeyID:     "test-" + connection.storage,
					SecretAccessKey: unitVaultSecret,
				})
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		})

		r.NoError(os.WriteFile(settings.TokenFile, []byte(token), unitVaultFileMode))
		settings.PathPrefix = connection.prefix
		settings.MaxStale = connection.maxStale

		return settings
	}

	t.Log("connect two read-only providers with separate tokens, prefixes and staleness limits")
	sourceConnection := vaultProviderConnection{
		storage:  providerStorage,
		prefix:   "first",
		maxStale: sourceMaxStale,
		listPath: "/v1/chorus-kv/metadata/first/S3/source/",
		readPath: "/v1/chorus-kv/data/first/S3/source/vault-user",
	}
	destinationConnection := vaultProviderConnection{
		storage:  providerDestination,
		prefix:   "second",
		maxStale: destinationMaxStale,
		listPath: "/v1/chorus-kv/metadata/second/S3/destination/",
		readPath: "/v1/chorus-kv/data/second/S3/destination/vault-user",
	}

	conf := vaultTestConfig(provider(sourceConnection))
	conf.CredentialProviders["partner"] = CredentialProviderConfig{
		Type:  CredentialProviderVault,
		Vault: provider(destinationConnection),
	}

	destination := vaultTestStorage()
	destination.CredentialProvider = "partner"
	conf.Storage.Storages[providerDestination] = destination

	svc, err := NewCredsSvcWithProviders(t.Context(), &conf.Storage, conf.CredentialProviders, nil)
	r.NoError(err)
	r.Equal(sourceConnection.maxStale, svc.views[providerStorage].maxStale)
	r.Equal(destinationConnection.maxStale, svc.views[providerDestination].maxStale)

	t.Log("refresh each storage and verify writes stop before reaching either provider")
	for _, store := range []string{
		providerStorage,
		providerDestination,
	} {
		r.NoError(svc.views[store].source.refresh(t.Context()))
		requireIdentities(t, svc, store, UserIdentity{
			Alias:     unitVaultAlias,
			AccessKey: "test-" + store,
		})

		r.ErrorIs(svc.SetS3Credentials(t.Context(), store, unitVaultAlias, unitStaticPair), dom.ErrCredentialsReadOnly)
	}

	r.Zero(writes.Load(), "neither read-only provider may receive a write")
}

type vaultRequestRoute struct {
	method string
	path   string
}

type vaultRestartCase struct {
	name        string
	storageType dom.StorageType
	wantKey     string
	s3Exists    bool
	listPath    string
	readPath    string
}

func TestVaultCredentialsSelectStorageTypeOnRestart(t *testing.T) {
	for _, tt := range []vaultRestartCase{
		{
			name:        "swift",
			storageType: dom.Swift,
			wantKey:     "test-swift",
			listPath:    vaultSwiftListPath,
			readPath:    vaultSwiftReadPath,
		},
		{
			name:        "s3WithoutCredentials",
			storageType: dom.S3,
			listPath:    vaultS3ListPath,
		},
		{
			name:        "s3WithBothTypesProvisioned",
			storageType: dom.S3,
			wantKey:     "test-s3",
			s3Exists:    true,
			listPath:    vaultS3ListPath,
			readPath:    vaultS3ReadPath,
		},
		{
			name:        "swiftWithBothTypesProvisioned",
			storageType: dom.Swift,
			wantKey:     "test-swift",
			s3Exists:    true,
			listPath:    vaultSwiftListPath,
			readPath:    vaultSwiftReadPath,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			// The initial poll and the explicit refresh may each visit these routes.
			// Check every distinct request after the case's server has closed.
			var requestsMutex sync.Mutex
			seen := make(map[vaultRequestRoute]bool)
			t.Cleanup(func() {
				want := map[vaultRequestRoute]bool{
					{
						method: unitVaultListMethod,
						path:   tt.listPath,
					}: true,
				}
				if tt.readPath != "" {
					want[vaultRequestRoute{
						method: http.MethodGet,
						path:   tt.readPath,
					}] = true
				}

				requestsMutex.Lock()
				defer requestsMutex.Unlock()

				r.Equal(want, seen, "restart must use only the active storage type")
			})

			settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
				requestsMutex.Lock()
				seen[vaultRequestRoute{
					method: req.Method,
					path:   req.URL.RequestURI(),
				}] = true
				requestsMutex.Unlock()

				switch req.URL.Path {
				case vaultS3ListPath:
					if tt.s3Exists {
						writeVaultList(t, w, unitVaultAlias)
						return
					}
					writeVaultMissing(t, w)
				case vaultS3ReadPath:
					writeVaultReply(t, w, 1, s3CredentialDocument{
						AccessKeyID:     "test-s3",
						SecretAccessKey: unitVaultSecret,
					})

				case vaultSwiftListPath:
					writeVaultList(t, w, unitVaultAlias)
				case vaultSwiftReadPath:
					writeVaultReply(t, w, 1, vaultSwiftReply{
						Username:   "test-swift",
						Password:   unitVaultSecret,
						DomainName: "test-domain",
						TenantName: "test-tenant",
					})

				case "/v1/chorus-kv/metadata/source/":
					writeVaultList(t, w, unitVaultAlias)
				case "/v1/chorus-kv/data/source/vault-user":
					writeVaultReply(t, w, 1, s3CredentialDocument{
						AccessKeyID:     "old-untyped-key",
						SecretAccessKey: unitVaultSecret,
					})
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			})
			settings.PathPrefix = ""

			conf := vaultTestConfig(settings)
			if tt.storageType == dom.Swift {
				conf.Storage.Storages[providerStorage] = Storage{
					CommonConfig: CommonConfig{
						Type:               dom.Swift,
						CredentialProvider: unitVaultProviderName,
					},
					Swift: &swift.Storage{StorageAddress: validSwift.StorageAddress},
				}
			}

			t.Log("start the service against typed and older untyped Vault locations")
			svc, err := NewCredsSvcWithProviders(t.Context(), &conf.Storage, conf.CredentialProviders, nil)
			r.NoError(err)
			r.NoError(svc.views[providerStorage].source.refresh(t.Context()))

			t.Log("check that only the configured storage type can resolve the alias")
			s3Pair, s3Err := svc.GetS3Credentials(providerStorage, unitVaultAlias)
			swiftPair, swiftErr := svc.GetSwiftCredentials(providerStorage, unitVaultAlias)

			if tt.wantKey == "" {
				r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrNotFound)
				r.ErrorIs(s3Err, dom.ErrNotFound)
				r.ErrorIs(swiftErr, dom.ErrNotFound)
				requireIdentities(t, svc, providerStorage)
				return
			}

			requireIdentities(t, svc, providerStorage, UserIdentity{
				Alias:     unitVaultAlias,
				AccessKey: tt.wantKey,
			})

			if tt.storageType == dom.S3 {
				r.NoError(s3Err)
				r.ErrorIs(swiftErr, dom.ErrNotFound)
				r.Equal(tt.wantKey, s3Pair.AccessKeyID)
				r.True(s3Pair.SecretAccessKey == unitVaultSecret, "S3 secret changed on restart")
				return
			}

			r.NoError(swiftErr)
			r.ErrorIs(s3Err, dom.ErrNotFound)
			r.Equal(tt.wantKey, swiftPair.Username)
			r.True(swiftPair.Password == unitVaultSecret, "Swift password changed on restart")
			r.Equal("test-domain", swiftPair.DomainName)
			r.Equal("test-tenant", swiftPair.TenantName)
		})
	}
}

// A targeted read can verify one alias. Only a complete listing can rule out duplicate access keys.
func TestVaultPartialScanKeepsVerifiedAliases(t *testing.T) {
	r := require.New(t)

	rotation := s3.CredentialsV4{
		AccessKeyID:     "sibling-id",
		SecretAccessKey: unitVaultRotatedSecret,
	}

	var phase atomic.Int32
	var writes atomic.Int32
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		stage := phase.Load()
		switch req.Method {
		case unitVaultListMethod:
			if stage == vaultPartialScan {
				writeVaultList(t, w, vaultSiblingAlias, vaultDamagedAlias)
				return
			}
			// Skipping a directory must not shift a later record onto the wrong alias.
			writeVaultList(t, w, unitVaultAlias, "directory/", vaultSiblingAlias)

		case http.MethodPost:
			writes.Add(1)

			var request vaultTestWrite
			if req.URL.Path != "/v1/chorus-kv/data/credentials/S3/source/sibling" ||
				json.UnmarshalRead(req.Body, &request, json.RejectUnknownMembers(true)) != nil ||
				request.Options.CAS != 1 || request.Data != s3CredentialDocument(rotation) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			writeVaultData(t, w, vaultTestMetadata{Version: 2})

		default:
			switch path.Base(req.URL.Path) {
			case unitVaultAlias:
				version := int64(1)
				if stage == vaultRestored {
					version++
				}

				writeVaultReply(t, w, version, s3CredentialDocument{
					AccessKeyID:     unitVaultTargetKey,
					SecretAccessKey: unitVaultSecret,
				})
			case vaultSiblingAlias:
				if writes.Load() > 0 {
					writeVaultReply(t, w, 2, s3CredentialDocument(rotation))
					return
				}

				writeVaultReply(t, w, 1, s3CredentialDocument{
					AccessKeyID:     rotation.AccessKeyID,
					SecretAccessKey: unitVaultSecret,
				})
			default:
				writeVaultReply(t, w, 1, jsontext.Value(`{"accessKeyID":"malformed"}`))
			}
		}
	})

	source, svc, _ := manualVaultService(t, settings, CredentialReadWrite)
	wantIdentities := []UserIdentity{
		{
			Alias:     unitVaultAlias,
			AccessKey: unitVaultTargetKey,
		},
		{
			Alias:     vaultSiblingAlias,
			AccessKey: rotation.AccessKeyID,
		},
	}

	t.Log("verify both aliases around the directory entry before the partial scan")
	r.NoError(source.refresh(t.Context()))
	requireIdentities(t, svc, providerStorage, wantIdentities...)

	t.Log("remove one alias while adding a malformed record")
	phase.Store(vaultPartialScan)
	r.ErrorIs(source.refresh(t.Context()), errCredentialPartial)
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrNotFound)
	r.ErrorIs(svc.HasUser(providerStorage, vaultDamagedAlias), dom.ErrCredentialsUnavailable)

	_, err := svc.ListUserIdentities(providerStorage)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	_, _, err = svc.FindS3Credentials(providerStorage, rotation.AccessKeyID)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable, "a complete access-key index requires all aliases")

	t.Log("rotate the verified sibling without changing its access key")
	r.NoError(svc.SetS3Credentials(t.Context(), providerStorage, vaultSiblingAlias, rotation))

	got, err := svc.GetS3Credentials(providerStorage, vaultSiblingAlias)
	r.NoError(err)
	r.True(rotation == got, "the verified sibling must expose the rotated pair")

	t.Log("reject a new access key even for a known alias while the index is incomplete")
	unverified := s3.CredentialsV4{
		AccessKeyID:     "unverified-key",
		SecretAccessKey: unitVaultRotatedSecret,
	}
	r.ErrorIs(svc.SetS3Credentials(t.Context(), providerStorage, vaultSiblingAlias, unverified), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.SetS3Credentials(t.Context(), providerStorage, "new-alias", rotation), dom.ErrInvalidArg)
	r.ErrorIs(svc.SetS3Credentials(t.Context(), providerStorage, "new-alias", unverified), dom.ErrCredentialsUnavailable)
	r.Equal(int32(1), writes.Load(), "only the same-key rotation may reach Vault")

	got, err = svc.GetS3Credentials(providerStorage, vaultSiblingAlias)
	r.NoError(err)
	r.True(got == rotation, "failed writes must preserve the verified rotation")

	t.Log("replay the removed alias at its original revision")
	phase.Store(vaultReplayed)
	r.ErrorIs(source.refresh(t.Context()), errCredentialPartial)
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable, "the failed scan observed removal")
	r.NoError(svc.HasUser(providerStorage, vaultSiblingAlias), "an unrelated rollback leaves a verified alias usable")

	t.Log("restore the alias at a new revision")
	phase.Store(vaultRestored)
	r.NoError(source.refresh(t.Context()))

	r.NoError(svc.HasUser(providerStorage, unitVaultAlias))
	requireIdentities(t, svc, providerStorage, wantIdentities...)
}

type vaultTargetChange struct {
	name     string
	deleted  bool
	replayed int64
	want     error
}

func TestVaultPartialWriteRecordsTargetObservation(t *testing.T) {
	for _, tt := range []vaultTargetChange{
		{
			name:     "deleted",
			deleted:  true,
			replayed: 2,
			want:     dom.ErrCredentialsUnavailable,
		},
		{
			name:     "rotated",
			deleted:  false,
			replayed: 1,
			want:     dom.ErrCredentialsConflict,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			var phase atomic.Int32
			var targetReads atomic.Int32
			var writes atomic.Int32

			settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
				stage := phase.Load()
				if req.Method == unitVaultListMethod {
					if stage == vaultWriting {
						writeVaultList(t, w, unitVaultAlias, vaultPeerAlias, vaultUnreadableAlias)
					} else {
						writeVaultList(t, w, unitVaultAlias, vaultPeerAlias)
					}
					return
				}

				if req.Method == http.MethodPost {
					writes.Add(1)
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				switch path.Base(req.URL.Path) {
				case vaultPeerAlias:
					writeVaultReply(t, w, 1, s3CredentialDocument{
						AccessKeyID:     vaultPeerAlias,
						SecretAccessKey: unitVaultSecret,
					})
					return
				case vaultUnreadableAlias:
					w.WriteHeader(http.StatusForbidden)
					return
				}

				// The first GET is part of the scan. The next verifies the target before writing.
				version := int64(1)
				switch {
				case stage == vaultWriting && targetReads.Add(1) > 1:
					if tt.deleted {
						writeVaultTombstone(t, w, 2)
						return
					}
					version = 2
				case stage == vaultReplayed:
					version = tt.replayed
				case stage == vaultRestored:
					version = 3
				}

				writeVaultReply(t, w, version, s3CredentialDocument{
					AccessKeyID:     unitVaultTargetKey,
					SecretAccessKey: unitVaultSecret,
				})
			})

			source, svc, _ := manualVaultService(t, settings, CredentialReadWrite)
			r.NoError(source.refresh(t.Context()))

			t.Log("change the target between the incomplete scan and the targeted read")
			phase.Store(vaultWriting)
			pair := s3.CredentialsV4{
				AccessKeyID:     unitVaultTargetKey,
				SecretAccessKey: unitVaultRotatedSecret,
			}

			r.ErrorIs(svc.SetS3Credentials(t.Context(), providerStorage, unitVaultAlias, pair), tt.want)
			r.Zero(writes.Load())
			r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable)

			t.Log("keep a verified peer available by alias while the index is incomplete")
			healthy, err := svc.GetS3Credentials(providerStorage, vaultPeerAlias)
			r.NoError(err)
			r.True(healthy.AccessKeyID == vaultPeerAlias && healthy.SecretAccessKey == unitVaultSecret)

			_, _, err = svc.FindS3Credentials(providerStorage, vaultPeerAlias)
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)

			t.Log("replay a superseded revision")
			phase.Store(vaultReplayed)
			r.ErrorIs(source.refresh(t.Context()), errCredentialPartial)
			r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable)

			t.Log("recover with a newer revision")
			phase.Store(vaultRestored)
			r.NoError(source.refresh(t.Context()))
			r.NoError(svc.HasUser(providerStorage, unitVaultAlias))
		})
	}
}

func TestVaultCanceledWriteBehindRefresh(t *testing.T) {
	r := require.New(t)

	var scans atomic.Int32
	var writes atomic.Int32
	scanning := make(chan struct{})
	release := make(chan struct{})

	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		switch req.Method {
		case unitVaultListMethod:
			if scans.Add(1) == 2 {
				close(scanning)
				select {
				case <-release:
				case <-req.Context().Done():
					return
				}
			}
			writeVaultList(t, w, unitVaultAlias)
		case http.MethodGet:
			writeVaultReply(t, w, 1, s3CredentialDocument{
				AccessKeyID:     unitVaultTargetKey,
				SecretAccessKey: unitVaultSecret,
			})
		case http.MethodPost:
			writes.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	source, worker, _ := manualVaultService(t, settings, CredentialReadWrite)
	r.NoError(source.refresh(t.Context()))

	t.Log("hold the next refresh while a setter waits for the same source")
	refreshed := make(chan error, 1)
	go func() {
		refreshed <- source.refresh(t.Context())
	}()
	defer func() {
		close(release)
		r.NoError(<-refreshed)
	}()
	awaitSignal(t, scanning)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiter := &credentialWaitContext{
		Context: ctx,
		entered: make(chan struct{}),
	}

	done := make(chan error, 1)
	go func() {
		done <- worker.SetS3Credentials(waiter, providerStorage, unitVaultAlias, s3.CredentialsV4{
			AccessKeyID:     unitVaultTargetKey,
			SecretAccessKey: unitVaultRotatedSecret,
		})
	}()
	awaitSignal(t, waiter.entered)

	t.Log("cancel the queued setter without releasing the refresh")
	cancel()
	select {
	case err := <-done:
		r.ErrorIs(err, context.Canceled)
	case <-time.After(unitSignalTimeout):
		t.Fatal("canceled setter waited for an unrelated refresh")
	}

	r.Zero(writes.Load())
	pair, err := worker.GetS3Credentials(providerStorage, unitVaultAlias)
	r.NoError(err)
	r.True(pair.AccessKeyID == unitVaultTargetKey && pair.SecretAccessKey == unitVaultSecret)
}

type vaultPreflightCancellation struct {
	name         string
	targetedRead bool
}

func TestVaultCanceledWritePreflightKeepsVerifiedCredentials(t *testing.T) {
	for _, tt := range []vaultPreflightCancellation{
		{name: "prefixScan"},
		{
			name:         "targetedRead",
			targetedRead: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)

			var preflight atomic.Bool
			var targetReads atomic.Int32
			var writes atomic.Int32
			reading := make(chan struct{})

			settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
				switch req.Method {
				case unitVaultListMethod:
					if tt.targetedRead && preflight.Load() {
						writeVaultList(t, w, unitVaultAlias, vaultUnreadableAlias)
						return
					}
					writeVaultList(t, w, unitVaultAlias)

				case http.MethodGet:
					if path.Base(req.URL.Path) == vaultUnreadableAlias {
						w.WriteHeader(http.StatusForbidden)
						return
					}

					// A partial scan triggers a second GET for the target alias.
					if preflight.Load() && (!tt.targetedRead || targetReads.Add(1) == writePreflightRead) {
						close(reading)
						<-req.Context().Done()
						return
					}

					writeVaultReply(t, w, 1, s3CredentialDocument{
						AccessKeyID:     unitVaultTargetKey,
						SecretAccessKey: unitVaultSecret,
					})

				case http.MethodPost:
					writes.Add(1)
					w.WriteHeader(http.StatusInternalServerError)
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			})

			source, worker, _ := manualVaultService(t, settings, CredentialReadWrite)
			r.NoError(source.refresh(t.Context()))

			writeCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			t.Log("cancel during the preflight read before Vault receives a write")
			preflight.Store(true)

			done := make(chan error, 1)
			go func() {
				pair := s3.CredentialsV4{
					AccessKeyID:     unitVaultTargetKey,
					SecretAccessKey: unitVaultRotatedSecret,
				}
				done <- worker.SetS3Credentials(writeCtx, providerStorage, unitVaultAlias, pair)
			}()

			select {
			case <-reading:
			case err := <-done:
				r.FailNow("setter returned before the preflight read", "unexpected error type %T", err)
			case <-time.After(unitVaultRequestTimeout):
				r.FailNow("preflight read did not reach Vault")
			}

			cancel()
			err := <-done
			r.ErrorIs(err, context.Canceled)
			r.Zero(writes.Load(), "canceling preflight must not dispatch the POST")

			t.Log("check that cancellation left the last verified pair usable")
			pair, lookupErr := worker.GetS3Credentials(providerStorage, unitVaultAlias)
			r.NoError(lookupErr, "the canceled setter must leave the verified alias usable")
			r.True(pair.AccessKeyID == unitVaultTargetKey && pair.SecretAccessKey == unitVaultSecret,
				"canceling preflight must preserve the previous credential pair")

			if !tt.targetedRead {
				alias, _, lookupErr := worker.FindS3Credentials(providerStorage, pair.AccessKeyID)
				r.NoError(lookupErr)
				r.Equal(unitVaultAlias, alias)
			}
		})
	}
}

// After a metadata reset, revision one can refer to an entirely different credential.
func TestVaultMetadataResetBlocksWrite(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	var version atomic.Int64
	var writes atomic.Int64
	version.Store(knownVaultRevision)

	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		current := version.Load()
		switch req.Method {
		case unitVaultListMethod:
			if current == 0 {
				writeVaultMissing(t, w)
				return
			}
			writeVaultList(t, w, unitVaultAlias)

		case http.MethodGet:
			if current == 0 {
				writeVaultMissing(t, w)
				return
			}

			document := s3CredentialDocument{
				AccessKeyID:     unitVaultTargetKey,
				SecretAccessKey: unitVaultSecret,
			}
			if current != knownVaultRevision {
				document.SecretAccessKey = unitVaultRotatedSecret
			}

			writeVaultReply(t, w, current, document)

		case http.MethodPost:
			writes.Add(1)

			var request vaultTestWrite
			if json.UnmarshalRead(req.Body, &request, json.RejectUnknownMembers(true)) != nil || request.Options.CAS != current {
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			version.Store(current + 1)
			writeVaultData(t, w, vaultTestVersion{Version: current + 1})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	t.Log("verify the same revision in the worker and proxy before resetting metadata")
	writer, worker, _ := manualVaultService(t, settings, CredentialReadWrite)
	reader, proxy, _ := manualVaultService(t, settings, CredentialReadOnly)

	r.NoError(writer.refresh(ctx))
	r.NoError(reader.refresh(ctx))

	r.NoError(worker.HasUser(providerStorage, unitVaultAlias))
	r.NoError(proxy.HasUser(providerStorage, unitVaultAlias))

	t.Log("reset Vault metadata and try to overwrite the previously seen alias")
	version.Store(0)

	pair := s3.CredentialsV4{
		AccessKeyID:     unitVaultTargetKey,
		SecretAccessKey: unitVaultRotatedSecret,
	}

	r.ErrorIs(worker.SetS3Credentials(ctx, providerStorage, unitVaultAlias, pair), dom.ErrCredentialsUnavailable)
	r.Zero(writes.Load())

	r.NoError(reader.refresh(ctx))
	r.ErrorIs(worker.HasUser(providerStorage, unitVaultAlias), dom.ErrNotFound)
	r.ErrorIs(proxy.HasUser(providerStorage, unitVaultAlias), dom.ErrNotFound)

	t.Log("recreate the alias below the last observed revision")
	version.Store(1)

	for _, source := range []*credentialSource{
		writer,
		reader,
	} {
		r.ErrorIs(source.refresh(ctx), errCredentialPartial)
	}

	r.ErrorIs(worker.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable)
	r.ErrorIs(proxy.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable)

	t.Log("restore a revision newer than the one observed by both instances")
	version.Store(knownVaultRevision + 1)
	r.NoError(writer.refresh(ctx))
	r.NoError(reader.refresh(ctx))

	for _, svc := range []*credsSvc{
		worker,
		proxy,
	} {
		got, err := svc.GetS3Credentials(providerStorage, unitVaultAlias)
		r.NoError(err)
		r.True(pair == got, "the cached pair must match the verified Vault revision")
	}
}

// A delayed response for a deleted revision must never restore access.
func TestVaultRemembersDeletedRevision(t *testing.T) {
	r := require.New(t)

	var phase atomic.Int32
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method == unitVaultListMethod {
			writeVaultList(t, w, unitVaultAlias)
			return
		}

		version := int64(1)
		switch phase.Load() {
		case vaultDeleted:
			writeVaultTombstone(t, w, 2)
			return
		case vaultReplayed:
			version = 2
		case vaultRestored:
			version = 4
		}

		writeVaultReply(t, w, version, s3CredentialDocument{
			AccessKeyID:     unitVaultTargetKey,
			SecretAccessKey: unitVaultSecret,
		})
	})

	source, svc, _ := manualVaultService(t, settings, CredentialReadOnly)
	r.NoError(source.refresh(t.Context()))

	t.Log("soft-delete revision two")
	phase.Store(vaultDeleted)
	r.NoError(source.refresh(t.Context()))
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrNotFound)

	t.Log("replay revision two as live")
	phase.Store(vaultReplayed)
	r.ErrorIs(source.refresh(t.Context()), errCredentialPartial)
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable, "revision two was revoked")

	t.Log("restore the alias at revision four")
	phase.Store(vaultRestored)
	r.NoError(source.refresh(t.Context()))
	r.NoError(svc.HasUser(providerStorage, unitVaultAlias))
}

// An invalid new document still rules out older versions of that alias.
func TestVaultRemembersMalformedRevision(t *testing.T) {
	r := require.New(t)

	var phase atomic.Int32
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method == unitVaultListMethod {
			writeVaultList(t, w, unitVaultAlias)
			return
		}

		switch phase.Load() {
		case vaultMalformed:
			writeVaultReply(t, w, 2, jsontext.Value(`{"accessKeyID":"target-id"}`))
		case vaultRestored:
			writeVaultReply(t, w, 3, s3CredentialDocument{
				AccessKeyID:     unitVaultTargetKey,
				SecretAccessKey: unitVaultRotatedSecret,
			})
		default:
			writeVaultReply(t, w, 1, s3CredentialDocument{
				AccessKeyID:     unitVaultTargetKey,
				SecretAccessKey: unitVaultSecret,
			})
		}
	})

	source, svc, _ := manualVaultService(t, settings, CredentialReadOnly)
	r.NoError(source.refresh(t.Context()))

	t.Log("publish a malformed revision two")
	phase.Store(vaultMalformed)
	refreshErr := source.refresh(t.Context())
	r.ErrorIs(refreshErr, errCredentialPartial)
	r.ErrorIs(refreshErr, dom.ErrCredentialsUnavailable)
	r.ErrorContains(refreshErr, "unable to read Vault credentials")
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable)

	t.Log("replay revision one")
	phase.Store(vaultReplayed)
	r.ErrorIs(source.refresh(t.Context()), errCredentialPartial, "a malformed revision supersedes older ones")
	r.ErrorIs(svc.HasUser(providerStorage, unitVaultAlias), dom.ErrCredentialsUnavailable)

	t.Log("publish a valid revision three")
	phase.Store(vaultRestored)
	r.NoError(source.refresh(t.Context()))
	r.NoError(svc.HasUser(providerStorage, unitVaultAlias))
}

type vaultWriteOutcome struct {
	name                string
	postStatus          int
	confirmedVersion    int64
	cancelConfirmation  bool
	duplicateOnReadback bool
	wantErr             error
	unavailable         bool
}

func TestVaultOversizedWritePreservesCurrentPair(t *testing.T) {
	r := require.New(t)

	current := s3CredentialDocument{
		AccessKeyID:     unitVaultTargetKey,
		SecretAccessKey: unitVaultSecret,
	}

	var writes atomic.Int32
	settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
		switch req.Method {
		case unitVaultListMethod:
			writeVaultList(t, w, unitVaultAlias)
		case http.MethodGet:
			writeVaultReply(t, w, 1, current)
		case http.MethodPost:
			writes.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	t.Log("load a working pair before attempting a replacement too large to read back")
	source, svc, _ := manualVaultService(t, settings, CredentialReadWrite)
	r.NoError(source.refresh(t.Context()))

	// A compact write can fit the HTTP limit even though the same data
	// plus the version metadata in the following GET cannot fit.
	baseline := vaultTestWrite{
		Data:    current,
		Options: vaultTestWriteOptions{CAS: initialVaultVersion},
	}
	encoded, err := json.Marshal(baseline)
	r.NoError(err)

	for _, extra := range []int{
		unitVaultResponseLimit,
		unitVaultResponseLimit - len(encoded),
	} {
		oversized := s3.CredentialsV4(current)
		oversized.SecretAccessKey += strings.Repeat("x", extra)

		err = svc.SetS3Credentials(t.Context(), providerStorage, unitVaultAlias, oversized)
		r.Zero(writes.Load(), "an unreadable replacement must never reach Vault")
		r.ErrorIs(err, dom.ErrInvalidArg)

		got, err := svc.GetS3Credentials(providerStorage, unitVaultAlias)
		r.NoError(err)
		r.True(got == s3.CredentialsV4(current), "the previous pair must remain usable")
	}
}

// A POST can commit even if the caller loses its reply. Check both the write result and the next lookup.
func TestCredentialProviderWritePropagation(t *testing.T) {
	wirePair := s3CredentialDocument{
		AccessKeyID:     unitVaultTargetKey,
		SecretAccessKey: unitVaultSecret,
	}
	winningPair := s3CredentialDocument{
		AccessKeyID:     unitVaultTargetKey,
		SecretAccessKey: "test-replacement",
	}

	for _, tt := range []vaultWriteOutcome{
		{
			name:             "verified",
			postStatus:       http.StatusOK,
			confirmedVersion: writtenVaultVersion,
		},
		{
			name:                "duplicateOnReadback",
			postStatus:          http.StatusOK,
			confirmedVersion:    writtenVaultVersion,
			duplicateOnReadback: true,
			wantErr:             dom.ErrCredentialsConflict,
		},
		{
			name:               "canceledConfirmation",
			postStatus:         http.StatusOK,
			confirmedVersion:   writtenVaultVersion,
			cancelConfirmation: true,
			wantErr:            dom.ErrCredentialsUnavailable,
			unavailable:        true,
		},
		{
			name:             "overtaken",
			postStatus:       http.StatusOK,
			confirmedVersion: winningVaultVersion,
			wantErr:          dom.ErrCredentialsConflict,
		},
		{
			name:        "staleSamePair",
			postStatus:  http.StatusOK,
			wantErr:     dom.ErrCredentialsUnavailable,
			unavailable: true,
		},
		{
			name:        "interrupted",
			postStatus:  http.StatusServiceUnavailable,
			wantErr:     dom.ErrCredentialsUnavailable,
			unavailable: true,
		},
		{
			name:        "conflicted",
			postStatus:  http.StatusBadRequest,
			wantErr:     dom.ErrCredentialsConflict,
			unavailable: true,
		},
		{
			name:       "denied",
			postStatus: http.StatusForbidden,
			wantErr:    dom.ErrCredentialsWriteDenied,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			writeCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var version atomic.Int64
			var expectedCAS atomic.Int64
			var writes atomic.Int32
			version.Store(initialVaultVersion)

			settings := vaultHTTPConfig(t, func(w http.ResponseWriter, req *http.Request) {
				if req.Method == unitVaultListMethod {
					if tt.duplicateOnReadback && writes.Load() > 0 {
						writeVaultList(t, w, unitVaultAlias, competingAlias)
						return
					}
					writeVaultList(t, w, unitVaultAlias)
					return
				}

				if req.Method == http.MethodGet {
					if tt.cancelConfirmation && version.Load() == writtenVaultVersion && writeCtx.Err() == nil {
						cancel()
						<-req.Context().Done()
						return
					}

					current := version.Load()
					if current == winningVaultVersion || path.Base(req.URL.Path) == competingAlias {
						writeVaultReply(t, w, current, winningPair)
						return
					}
					writeVaultReply(t, w, current, wirePair)
					return
				}

				if req.Method != http.MethodPost {
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}

				writes.Add(1)

				var request vaultTestWrite
				if err := json.UnmarshalRead(req.Body, &request, json.RejectUnknownMembers(true)); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if request.Data != wirePair {
					t.Error("Vault received a different credential pair")
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				expectedCAS.Store(request.Options.CAS)
				if tt.confirmedVersion > 0 {
					version.Store(tt.confirmedVersion)
				}

				w.WriteHeader(tt.postStatus)
				switch tt.postStatus {
				case http.StatusOK:
					writeVaultData(t, w, vaultTestMetadata{Version: writtenVaultVersion})
				case http.StatusBadRequest:
					writeVaultJSON(t, w, vaultTestErrors{
						Errors: []string{"check-and-set parameter did not match the current version"},
					})
				}
			})

			source, svc, _ := manualVaultService(t, settings, CredentialReadWrite)
			r.NoError(source.refresh(t.Context()))

			t.Log("submit the same pair with the current revision")
			pair := s3.CredentialsV4{
				AccessKeyID:     unitVaultTargetKey,
				SecretAccessKey: unitVaultSecret,
			}

			err := svc.SetS3Credentials(writeCtx, providerStorage, unitVaultAlias, pair)
			r.ErrorIs(err, tt.wantErr)
			r.Equal(int32(1), writes.Load())
			r.Equal(int64(initialVaultVersion), expectedCAS.Load(), "the write uses the preflight revision")

			if tt.cancelConfirmation {
				r.ErrorIs(writeCtx.Err(), context.Canceled, "the confirming GET must start after Vault accepts the write")
			}

			t.Log("check which revision the confirming read made available")
			got, err := svc.GetS3Credentials(providerStorage, unitVaultAlias)
			if tt.unavailable {
				r.ErrorIs(err, dom.ErrCredentialsUnavailable)

				if tt.cancelConfirmation || tt.postStatus == http.StatusBadRequest {
					t.Log("reject a replay of the revision preceding the uncertain write")
					version.Store(initialVaultVersion)
					r.ErrorIs(source.refresh(t.Context()), errCredentialPartial, "a replay cannot renew the previous revision")

					_, _, err = svc.FindS3Credentials(providerStorage, pair.AccessKeyID)
					r.ErrorIs(err, dom.ErrCredentialsUnavailable)
				}

				t.Log("refresh after Vault reports the new revision")
				version.Store(writtenVaultVersion)
				r.NoError(source.refresh(t.Context()))

				got, err = svc.GetS3Credentials(providerStorage, unitVaultAlias)
			}

			r.NoError(err)

			if tt.confirmedVersion == winningVaultVersion {
				pair.SecretAccessKey = winningPair.SecretAccessKey
			}
			r.True(pair == got, "the cached pair must match the verified Vault revision")

			if tt.duplicateOnReadback {
				t.Log("keep both aliases readable and reject their ambiguous access key")
				other, err := svc.GetS3Credentials(providerStorage, competingAlias)
				r.NoError(err)
				r.True(other.AccessKeyID == pair.AccessKeyID && other.SecretAccessKey == winningPair.SecretAccessKey)

				_, _, err = svc.FindS3Credentials(providerStorage, pair.AccessKeyID)
				r.ErrorIs(err, dom.ErrNotFound)
			}
		})
	}
}

func vaultHTTPConfig(t *testing.T, handler http.HandlerFunc) *VaultCredentialConfig {
	t.Helper()
	r := require.New(t)

	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)

	dir := t.TempDir()
	settings := &VaultCredentialConfig{
		CredentialCacheConfig: CredentialCacheConfig{
			PollInterval: unitVaultPollInterval,
			MaxStale:     unitCredentialAge,
		},
		Address:        server.URL,
		CAFile:         filepath.Join(dir, "ca.pem"),
		TokenFile:      filepath.Join(dir, "token"),
		RequestTimeout: unitVaultRequestTimeout,
		Mount:          unitVaultMount,
		PathPrefix:     "credentials",
	}

	certificate := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: server.Certificate().Raw,
	})
	r.NoError(os.WriteFile(settings.CAFile, certificate, unitVaultFileMode))
	r.NoError(os.WriteFile(settings.TokenFile, []byte("synthetic-vault-reader"), unitVaultFileMode))

	return settings
}

type vaultTestWrite struct {
	Data    s3CredentialDocument  `json:"data"`
	Options vaultTestWriteOptions `json:"options"`
}

type vaultTestWriteOptions struct {
	CAS int64 `json:"cas"`
}

type vaultTestEnvelope[T any] struct {
	Errors []string `json:"errors,omitzero"`
	Data   T        `json:"data"`
}

type vaultTestErrors struct {
	Errors []string `json:"errors"`
}

type vaultTestVersion struct {
	Version int64 `json:"version"`
}

type vaultTestMetadata struct {
	Version      int64  `json:"version"`
	DeletionTime string `json:"deletion_time"`
	Destroyed    bool   `json:"destroyed"`
}

type vaultTestKeys struct {
	Keys []string `json:"keys"`
}

// Only malformed documents and field-order checks need raw JSON.
type vaultTestDocument interface {
	s3CredentialDocument | vaultSwiftReply | jsontext.Value
}

type vaultTestRecord[T vaultTestDocument] struct {
	Data     *T                `json:"data"`
	Metadata vaultTestMetadata `json:"metadata"`
}

func writeVaultJSON[T any](t *testing.T, w http.ResponseWriter, reply T) {
	t.Helper()

	if err := json.MarshalWrite(w, reply); err != nil {
		t.Errorf("unable to write Vault response %T: %T", reply, err)
	}
}

func writeVaultData[T any](t *testing.T, w http.ResponseWriter, data T) {
	t.Helper()

	writeVaultJSON(t, w, vaultTestEnvelope[T]{Data: data})
}

func writeVaultReply[T vaultTestDocument](t *testing.T, w http.ResponseWriter, version int64, document T) {
	t.Helper()

	writeVaultData(t, w, vaultTestRecord[T]{
		Data:     &document,
		Metadata: vaultTestMetadata{Version: version},
	})
}

func writeVaultTombstone(t *testing.T, w http.ResponseWriter, version int64) {
	t.Helper()

	w.WriteHeader(http.StatusNotFound)
	writeVaultData(t, w, vaultTestRecord[s3CredentialDocument]{
		Metadata: vaultTestMetadata{
			Version:      version,
			DeletionTime: unitVaultTombstoneTime,
		},
	})
}

func writeVaultList(t *testing.T, w http.ResponseWriter, aliases ...string) {
	t.Helper()

	writeVaultData(t, w, vaultTestKeys{Keys: aliases})
}

func writeVaultMissing(t *testing.T, w http.ResponseWriter) {
	t.Helper()

	w.WriteHeader(http.StatusNotFound)
	writeVaultJSON(t, w, vaultTestErrors{Errors: []string{}})
}

func vaultTestConfig(settings *VaultCredentialConfig) providerTestConfig {
	return providerTestConfig{
		Storage: Config{
			Main:     providerStorage,
			Storages: map[string]Storage{providerStorage: vaultTestStorage()},
		},
		CredentialProviders: CredentialProviders{
			unitVaultProviderName: {
				Type:  CredentialProviderVault,
				Vault: settings,
			},
		},
	}
}

func vaultTestStorage() Storage {
	return Storage{
		CommonConfig: CommonConfig{
			Type:               dom.S3,
			CredentialProvider: unitVaultProviderName,
		},
		S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
	}
}

func yamlTestStorage(alias string) Storage {
	return Storage{
		CommonConfig: CommonConfig{Type: dom.S3},
		S3: &s3.Storage{
			StorageAddress: validS3.StorageAddress,
			Credentials:    map[string]s3.CredentialsV4{alias: unitStaticPair},
		},
	}
}

// Use the configured Vault source without a background poller. Tests advance time and refresh explicitly.
func manualVaultService(
	t *testing.T,
	settings *VaultCredentialConfig,
	mode CredentialProviderMode,
) (*credentialSource, *credsSvc, *atomic.Int64) {
	t.Helper()
	r := require.New(t)

	conf := vaultTestConfig(settings)
	conf.CredentialProviders[unitVaultProviderName] = CredentialProviderConfig{
		Type:  CredentialProviderVault,
		Mode:  mode,
		Vault: settings,
	}

	bindings, err := conf.Storage.resolveCredentialProviders(conf.CredentialProviders)
	r.NoError(err)

	clients := make(map[string]*vault.KVClient)
	source, err := newVaultSource(clients, bindings[providerStorage])
	r.NoError(err)

	var elapsed atomic.Int64
	start := time.Unix(0, 0)
	source.views[providerStorage] = &credentialView{
		kind:            dom.S3,
		mode:            mode,
		source:          source,
		managed:         true,
		discoverRecords: true,
		maxStale:        unitCredentialAge,
		now:             func() time.Time { return start.Add(time.Duration(elapsed.Load())) },
	}

	svc := &credsSvc{
		config: &conf.Storage,
		types:  conf.Storage.Types(),
		views:  source.views,
	}

	return source, svc, &elapsed
}

func awaitSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()

	select {
	case <-signal:
	case <-time.After(unitSignalTimeout):
		t.Fatal("timed out waiting for the expected operation")
	}
}
