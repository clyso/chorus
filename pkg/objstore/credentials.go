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
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/vault"
)

type CredsService interface {
	FindS3Credentials(storage, accessKey string) (user string, cred s3.CredentialsV4, err error)
	MainStorage() string
	Storages() map[string]dom.StorageType
	GetS3Address(storage string) (s3.StorageAddress, error)
	GetSwiftAddress(storage string) (swift.StorageAddress, error)
	ValidateReplicationID(id entity.UniversalReplicationID) error
	HasUser(storage, user string) error
	ListUsers(storage string) []string
	ListAllUsers() []string

	GetSwiftCredentials(storage, user string) (swift.Credentials, error)
	GetS3Credentials(storage, user string) (s3.CredentialsV4, error)

	SetSwiftCredentials(ctx context.Context, storage, user string, cred swift.Credentials) error
	SetS3Credentials(ctx context.Context, storage, user string, cred s3.CredentialsV4) error
}

type UserIdentity struct {
	Alias     string
	AccessKey string
}

type userIdentityLister interface {
	ListUserIdentities(storage string) ([]UserIdentity, error)
}

type DynamicCredentialsConfig struct {
	MasterPassword    string        `yaml:"masterPassword"`
	PollInterval      time.Duration `yaml:"pollInterval"`
	Enabled           bool          `yaml:"enabled"`
	DisableEncryption bool          `yaml:"disableEncryption"`
}

func (c *DynamicCredentialsConfig) Validate() error {
	if !c.Enabled {
		return nil
	}

	if err := c.validateEncryption(); err != nil {
		return err
	}

	if c.PollInterval <= 0 {
		return fmt.Errorf("%w: poll interval must be greater than zero", dom.ErrInvalidArg)
	}
	return nil
}

var _ CredsService = (*credsSvc)(nil)

type credsSvc struct {
	config *Config
	types  map[string]dom.StorageType
	views  map[string]*credentialView
}

func NewCredsSvc(ctx context.Context, conf *Config, redisClient redis.UniversalClient) (*credsSvc, error) {
	return NewCredsSvcWithProviders(ctx, conf, nil, redisClient)
}

// NewCredsSvcWithProviders binds storage selectors to the service's root provider registry.
func NewCredsSvcWithProviders(
	ctx context.Context,
	conf *Config,
	providers CredentialProviders,
	redisClient redis.UniversalClient,
) (*credsSvc, error) {
	bindings, err := conf.resolveCredentialProviders(providers)
	if err != nil {
		return nil, fmt.Errorf("unable to resolve credential providers: %w", err)
	}

	svc := &credsSvc{
		config: conf,
		types:  conf.Types(),
		views:  make(map[string]*credentialView, len(bindings)),
	}

	inlineProvider := make(configCredentialProvider)
	inlineSource := newCredentialSource(inlineProvider, nil)

	// All Redis bindings share one hash and a single refresh loop.
	redisProvider := &redisCredentialProvider{
		client: redisClient,
		scopes: make(map[string]redisCredentialScope),
	}
	redisSource := newCredentialSource(redisProvider, redisProvider)

	// Vault and filesystem storages refresh their own directories. Vault
	// storages using the same profile also share a client.
	pollIntervals := make(map[*credentialSource]time.Duration)
	vaultClients := make(map[string]*vault.KVClient)
	for name, binding := range bindings {
		storage := conf.Storages[name]
		view := &credentialView{
			kind:            storage.Type,
			mode:            binding.config.Mode,
			managed:         binding.name != "",
			discoverRecords: true,
			now:             time.Now,
		}

		switch binding.config.Type {
		case credentialProviderInline:
			inlineProvider[name] = &credentialLoad{records: configuredCredentials(storage)}
			view.source = inlineSource

		case CredentialProviderRedis:
			redisProvider.bind(name, storage, view, *binding.config.Redis)
			view.source = redisSource

		case CredentialProviderFilesystem:
			settings := binding.config.Filesystem
			provider := filesystemCredentialProvider{
				directory:         settings.Directory,
				kind:              storage.Type,
				storage:           name,
				writable:          view.mode == CredentialReadWrite,
				unixGroupReadable: settings.UnixGroupReadable,
			}

			view.source = newCredentialSource(provider, provider.writer())
			view.maxStale = settings.MaxStale
			pollIntervals[view.source] = settings.PollInterval

		case CredentialProviderVault:
			source, err := newVaultSource(vaultClients, binding)
			if err != nil {
				return nil, fmt.Errorf("unable to initialize credential provider %q for storage %q: %w", binding.name, name, err)
			}

			view.source = source
			view.maxStale = binding.config.Vault.MaxStale
			pollIntervals[source] = binding.config.Vault.PollInterval

		default:
			return nil, fmt.Errorf("%w: unsupported credential provider %q for storage %q", dom.ErrInvalidStorageConfig, binding.config.Type, name)
		}

		view.source.views[name] = view
		svc.views[name] = view
	}

	// Inline and implicit Redis credentials must be available at startup.
	// Start pollers only after all fallible setup has succeeded.
	if err := inlineSource.refresh(ctx); err != nil {
		return nil, fmt.Errorf("unable to load inline credentials: %w", err)
	}

	if err := redisProvider.start(ctx, redisSource); err != nil {
		return nil, fmt.Errorf("unable to start the Redis credential provider: %w", err)
	}

	for source, interval := range pollIntervals {
		go source.poll(ctx, interval, true)
	}

	return svc, nil
}

func configuredCredentials(storage Storage) map[string]credentialRecord {
	records := make(map[string]credentialRecord)

	switch storage.Type {
	case dom.S3:
		for alias, pair := range storage.S3.Credentials {
			records[alias] = credentialRecord{
				pair: credentialPair{s3: pair},
			}
		}

	case dom.Swift:
		for alias, pair := range storage.Swift.Credentials {
			records[alias] = credentialRecord{
				pair: credentialPair{swift: pair},
			}
		}
	}

	return records
}

func (s *credsSvc) FindS3Credentials(storage, accessKey string) (string, s3.CredentialsV4, error) {
	view := s.views[storage]
	if view == nil || view.kind != dom.S3 {
		return "", s3.CredentialsV4{}, dom.ErrNotFound
	}

	return view.find(accessKey)
}

// ListUsers keeps the original alias-only API. Use ListUserIdentities when the
// caller needs to distinguish an empty storage from an unavailable provider.
func (s *credsSvc) ListUsers(storage string) []string {
	identities, err := s.ListUserIdentities(storage)
	if err != nil {
		return nil
	}

	aliases := make([]string, len(identities))
	for i, identity := range identities {
		aliases[i] = identity.Alias
	}
	return aliases
}

func (s *credsSvc) ListAllUsers() []string {
	users := map[string]struct{}{}
	for storage := range s.config.Storages {
		for _, user := range s.ListUsers(storage) {
			users[user] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(users))
}

// ListUserIdentities reads aliases and their public identifiers from one
// snapshot when the service supports it. Older implementations of CredsService
// expose only aliases and individual credential lookups.
func ListUserIdentities(service CredsService, storage string) ([]UserIdentity, error) {
	if lister, ok := service.(userIdentityLister); ok {
		return lister.ListUserIdentities(storage)
	}

	kind, ok := service.Storages()[storage]
	if !ok {
		return nil, dom.ErrNotFound
	}

	var identities []UserIdentity
	for _, alias := range service.ListUsers(storage) {
		pair, err := lookupCredentialPair(service, kind, storage, alias)
		if err != nil {
			return nil, fmt.Errorf("unable to read the identity for storage %q user %q: %w", storage, alias, err)
		}
		identities = append(identities, UserIdentity{
			Alias:     alias,
			AccessKey: pair.accessKey(kind),
		})
	}
	return identities, nil
}

func lookupCredentialPair(service CredsService, kind dom.StorageType, storage, alias string) (credentialPair, error) {
	switch kind {
	case dom.S3:
		pair, err := service.GetS3Credentials(storage, alias)
		return credentialPair{s3: pair}, err
	case dom.Swift:
		pair, err := service.GetSwiftCredentials(storage, alias)
		return credentialPair{swift: pair}, err
	default:
		return credentialPair{}, fmt.Errorf("%w: unsupported storage type %q", dom.ErrInvalidStorageConfig, kind)
	}
}

func (s *credsSvc) ListUserIdentities(storage string) ([]UserIdentity, error) {
	view := s.views[storage]
	if view == nil {
		return nil, dom.ErrNotFound
	}

	return view.identities()
}

func (s *credsSvc) Storages() map[string]dom.StorageType {
	return s.types
}

func (s *credsSvc) StorageType(storage string) (dom.StorageType, error) {
	kind, ok := s.types[storage]
	if !ok {
		return "", fmt.Errorf("%w: storage %q not found", dom.ErrNotFound, storage)
	}
	return kind, nil
}

func (s *credsSvc) GetS3Address(storage string) (s3.StorageAddress, error) {
	config, ok := s.config.Storages[storage]
	if !ok || config.S3 == nil {
		return s3.StorageAddress{}, dom.ErrNotFound
	}

	return config.S3.StorageAddress, nil
}

func (s *credsSvc) GetSwiftAddress(storage string) (swift.StorageAddress, error) {
	config, ok := s.config.Storages[storage]
	if !ok || config.Swift == nil {
		return swift.StorageAddress{}, dom.ErrNotFound
	}

	return config.Swift.StorageAddress, nil
}

func (s *credsSvc) MainStorage() string {
	return s.config.Main
}

func (s *credsSvc) ValidateReplicationID(id entity.UniversalReplicationID) error {
	fromStorage := id.FromStorage()
	toStorage := id.ToStorage()
	if err := s.config.sameStorType(fromStorage, toStorage); err != nil {
		return err
	}

	user := id.User()
	if err := s.HasUser(fromStorage, user); err != nil {
		return fmt.Errorf("unable to verify user %q on source storage %q: %w", user, fromStorage, err)
	}

	if err := s.HasUser(toStorage, user); err != nil {
		return fmt.Errorf("unable to verify user %q on destination storage %q: %w", user, toStorage, err)
	}

	return id.Validate()
}

func (s *credsSvc) HasUser(storage, user string) error {
	view := s.views[storage]
	if view == nil {
		if !s.config.DynamicCredentials.Enabled {
			return s.config.Exists(storage, user)
		}
		return dom.ErrNotFound
	}

	// Preserve the config validation error for an unknown inline user.
	_, err := view.get(user)
	if errors.Is(err, dom.ErrNotFound) && !view.managed && view.source.writer == nil {
		return s.config.Exists(storage, user)
	}
	return err
}

func (s *credsSvc) GetS3Credentials(storage, user string) (s3.CredentialsV4, error) {
	view := s.views[storage]
	if view == nil || view.kind != dom.S3 {
		return s3.CredentialsV4{}, dom.ErrNotFound
	}

	pair, err := view.get(user)
	return pair.s3, err
}

func (s *credsSvc) GetSwiftCredentials(storage, user string) (swift.Credentials, error) {
	view := s.views[storage]
	if view == nil || view.kind != dom.Swift {
		return swift.Credentials{}, dom.ErrNotFound
	}

	pair, err := view.get(user)
	return pair.swift, err
}

func (s *credsSvc) SetS3Credentials(ctx context.Context, storage, user string, cred s3.CredentialsV4) error {
	if err := cred.Validate(); err != nil {
		return fmt.Errorf("%w: invalid S3 credentials: %w", dom.ErrInvalidArg, err)
	}

	return s.storeCred(ctx, storage, user, dom.S3, credentialPair{s3: cred})
}

func (s *credsSvc) SetSwiftCredentials(ctx context.Context, storage, user string, cred swift.Credentials) error {
	if err := cred.Validate(); err != nil {
		return fmt.Errorf("%w: invalid Swift credentials: %w", dom.ErrInvalidArg, err)
	}

	return s.storeCred(ctx, storage, user, dom.Swift, credentialPair{swift: cred})
}

func (s *credsSvc) storeCred(ctx context.Context, storage, alias string, kind dom.StorageType, pair credentialPair) error {
	view := s.views[storage]
	if view == nil || view.kind != kind {
		return fmt.Errorf("%w: storage %q not found for type %q", dom.ErrInvalidArg, storage, kind)
	}

	if view.mode != CredentialReadWrite {
		if !view.managed {
			return fmt.Errorf("%w: dynamic credentials are disabled", dom.ErrInvalidArg)
		}
		return fmt.Errorf("cannot write credentials for storage %q: %w", storage, dom.ErrCredentialsReadOnly)
	}

	if _, configured := view.configured[alias]; configured {
		return fmt.Errorf("%w: cannot overwrite existing user %q in config for storage %q", dom.ErrInvalidArg, alias, storage)
	}

	if err := view.source.store(ctx, storage, alias, pair); err != nil {
		return fmt.Errorf("unable to save credentials for storage %q: %w", storage, err)
	}
	return nil
}
