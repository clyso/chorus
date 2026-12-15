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
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/vault"
)

// Bound concurrent GETs per storage while verifying aliases returned by LIST.
const vaultReadConcurrency = 8

type vaultCredentialProvider struct {
	client         *vault.KVClient
	mount          string
	path           VaultStoragePath
	refreshTimeout time.Duration
}

func newVaultSource(
	clients map[string]*vault.KVClient,
	binding resolvedCredentialProvider,
) (*credentialSource, error) {
	settings := binding.config.Vault
	client := clients[binding.name]
	if client == nil {
		var err error
		client, err = vault.NewKVClient(
			settings.Address,
			settings.CAFile,
			settings.TokenFile,
			settings.RequestTimeout,
		)
		if err != nil {
			return nil, fmt.Errorf("unable to create Vault KV client: %w", err)
		}

		clients[binding.name] = client
	}

	provider := vaultCredentialProvider{
		client:         client,
		mount:          settings.Mount,
		path:           binding.path,
		refreshTimeout: settings.MaxStale,
	}

	return newCredentialSource(provider, provider), nil
}

func (v vaultCredentialProvider) readPair(ctx context.Context, storage, alias string) (credentialRecord, error) {
	if storage != v.path.StorageName {
		return credentialRecord{}, dom.ErrNotFound
	}

	key, err := v.path.Credential(alias)
	if err != nil {
		return credentialRecord{}, err
	}

	version, raw, err := v.client.Read(ctx, v.mount, key.String())
	if errors.Is(err, vault.ErrMissing) {
		// A deleted alias still has a revision that a later write must match.
		return credentialRecord{
			revision: credentialRevision{
				version: version,
				revoked: version > 0,
			},
		}, dom.ErrNotFound
	}
	if err != nil {
		return credentialRecord{}, err
	}

	pair, err := decodeCredentialDocument(v.path.StorageType, raw)
	if err != nil {
		return credentialRecord{
			revision: credentialRevision{
				version: version,
				revoked: true,
			},
		}, err
	}

	// Hash the validated pair so JSON field order cannot change a revision's identity.
	canonical, err := encodeCredentialDocument(v.path.StorageType, pair)
	if err != nil {
		return credentialRecord{}, dom.ErrCredentialsUnavailable
	}

	return credentialRecord{
		pair: pair,
		revision: credentialRevision{
			version: version,
			digest:  sha256.Sum256(canonical),
		},
	}, nil
}

type vaultAliasRead struct {
	record   credentialRecord
	verified bool
}

func (v vaultCredentialProvider) load(ctx context.Context) (map[string]*credentialLoad, error) {
	refreshCtx, cancel := context.WithTimeout(ctx, v.refreshTimeout)
	defer cancel()

	aliases, err := v.client.List(refreshCtx, v.mount, v.path.String())
	switch {
	case errors.Is(err, vault.ErrMissing):
		return map[string]*credentialLoad{v.path.StorageName: {}}, nil
	case errors.Is(err, vault.ErrTemporary):
		return nil, fmt.Errorf("unable to list Vault credentials: %w", errCredentialTemporary)
	case err != nil:
		return nil, fmt.Errorf("unable to list Vault credentials: %w", err)
	}

	// Use the same alias indexes for dispatch and collection, even when LIST includes directories.
	aliases = slices.DeleteFunc(aliases, func(key string) bool {
		return strings.HasSuffix(key, "/")
	})
	reads := make([]vaultAliasRead, len(aliases))

	var group errgroup.Group
	group.SetLimit(vaultReadConcurrency)

	for index, alias := range aliases {
		if refreshCtx.Err() != nil {
			break
		}

		group.Go(func() error {
			// The scan may have expired while group.Go waited for a free slot.
			if err := refreshCtx.Err(); err != nil {
				return err
			}

			record, err := v.readPair(refreshCtx, v.path.StorageName, alias)

			// A malformed record still supersedes older revisions of this alias.
			reads[index].record = record
			if err != nil && !errors.Is(err, dom.ErrNotFound) {
				return err
			}

			reads[index].verified = true
			return nil
		})
	}

	readErr := group.Wait()
	if err := refreshCtx.Err(); err != nil {
		readErr = err
	}

	load := &credentialLoad{records: make(map[string]credentialRecord, len(aliases))}
	if readErr != nil {
		load.err = fmt.Errorf("unable to read Vault credentials: %w", readErr)
	}

	for index, read := range reads {
		alias := aliases[index]
		if !read.verified {
			if load.unreadable == nil {
				load.unreadable = make(map[string]struct{})
			}
			load.unreadable[alias] = struct{}{}
		}

		if read.record.revision.version > 0 {
			load.records[alias] = read.record
		}
	}

	return map[string]*credentialLoad{v.path.StorageName: load}, nil
}

func (v vaultCredentialProvider) writePair(
	ctx context.Context,
	storage, alias string,
	pair credentialPair,
	expectedVersion int64,
) (credentialRevision, error) {
	if storage != v.path.StorageName {
		return credentialRevision{}, dom.ErrNotFound
	}

	key, err := v.path.Credential(alias)
	if err != nil {
		return credentialRevision{}, err
	}

	raw, err := encodeCredentialDocument(v.path.StorageType, pair)
	if err != nil {
		return credentialRevision{}, fmt.Errorf("%w: unable to encode Vault credential pair", dom.ErrInvalidArg)
	}

	version, err := v.client.Write(ctx, v.mount, key.String(), raw, expectedVersion)
	if err == nil {
		return credentialRevision{
			version: version,
			digest:  sha256.Sum256(raw),
		}, nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return credentialRevision{}, err
	}

	switch {
	case errors.Is(err, vault.ErrInvalidWrite):
		return credentialRevision{}, fmt.Errorf("%w: invalid or oversized Vault credential", dom.ErrInvalidArg)
	case errors.Is(err, vault.ErrConflict):
		return credentialRevision{}, dom.ErrCredentialsConflict
	case errors.Is(err, vault.ErrDenied):
		return credentialRevision{}, dom.ErrCredentialsWriteDenied
	default:
		return credentialRevision{}, dom.ErrCredentialsUnavailable
	}
}
