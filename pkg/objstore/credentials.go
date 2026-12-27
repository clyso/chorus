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
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/semaphore"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

const minPasswordLength = 12

// CredentialReader lists aliases without fetching provider values and
// resolves an individual pair when the caller needs it.
type CredentialReader interface {
	ListCredentials(storage string) []CredentialInfo
	GetSwiftCredentials(ctx context.Context, storage, user string) (swift.Credentials, error)
	GetS3Credentials(ctx context.Context, storage, user string) (s3.CredentialsV4, error)
}

// CredentialSnapshot keeps the access key lookup and its owner in one revision.
type CredentialSnapshot interface {
	CredentialReader
	FindS3Credentials(ctx context.Context, storage, accessKey string) (string, s3.CredentialsV4, error)
	S3Identity(storage, credential string) s3.Identity
}

type CredsService interface {
	CredentialReader
	Snapshot() CredentialSnapshot
	FindS3Credentials(ctx context.Context, storage, accessKey string) (user string, cred s3.CredentialsV4, err error)
	IndexS3Credentials(pairs map[string]s3.CredentialsV4) *S3CredentialIndex
	MainStorage() string
	Storages() map[string]dom.StorageType
	GetS3Address(storage string) (s3.StorageAddress, error)
	GetSwiftAddress(storage string) (swift.StorageAddress, error)
	ValidateReplicationID(id entity.UniversalReplicationID) error
	HasUser(storage, user string) error
	ListUsers(storage string) []string
	ListAllUsers() []string

	SetSwiftCredentials(ctx context.Context, storage, user string, cred swift.Credentials) error
	SetS3Credentials(ctx context.Context, storage, user string, cred s3.CredentialsV4) error
	SetS3AliasCredentials(ctx context.Context, storage string, caller s3.Identity, pair s3.CredentialsV4) error
}

// CredentialInfo is safe to list without reading a provider. AccessKey is empty
// when the S3 access ID or Swift username is itself a reference.
type CredentialInfo struct {
	Alias        string
	AccessKey    string
	UsesProvider bool
}

type DynamicCredentialsConfig struct {
	MasterPassword    string        `yaml:"masterPassword"`
	PollInterval      time.Duration `yaml:"pollInterval"`
	Enabled           bool          `yaml:"enabled"`
	DisableEncryption bool          `yaml:"disableEncryption"`
	Notifications     bool          `yaml:"notifications"`
}

func (c *DynamicCredentialsConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if !c.DisableEncryption {
		if err := c.ValidateMasterPassword(); err != nil {
			return err
		}
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("%w: poll interval must be greater than zero", dom.ErrInvalidArg)
	}
	return nil
}

func (c *DynamicCredentialsConfig) ValidateMasterPassword() error {
	if c.MasterPassword == "" {
		return fmt.Errorf("%w: master password is required", dom.ErrInvalidArg)
	}
	if len(c.MasterPassword) < minPasswordLength {
		return fmt.Errorf("%w: master password must be at least %d bytes long", dom.ErrInvalidArg, minPasswordLength)
	}
	return nil
}

var _ CredsService = (*credsSvc)(nil)

type credsSvc struct {
	lifetime    context.Context
	client      redis.UniversalClient
	types       map[string]dom.StorageType
	proxyOwners map[string]map[string]string
	providers   credentials.Providers
	resolver    *credentials.Resolver

	current atomic.Pointer[credentialSnapshot]
	writer  *semaphore.Weighted
	config  Config
	reload  bool
}

// A snapshot contains raw configuration and decrypted Redis records. A refresh
// publishes the aliases and their access indexes together. A reader never waits
// on Redis, a different alias, or a provider while holding a snapshot lock.
type credentialSnapshot struct {
	s3         map[string]map[string]s3.CredentialsV4
	swift      map[string]map[string]swift.Credentials
	indexes    map[string]*S3CredentialIndex
	owners     map[string]map[string]string
	aliases    map[redisCredential]s3AliasRecord
	resolver   *credentials.Resolver
	encryption credentialEncryption
	version    int64
}

func NewCredsSvc(ctx context.Context, conf *Config, rc redis.UniversalClient) (*credsSvc, error) {
	return NewCredsSvcWithProviders(ctx, conf, rc, nil)
}

func NewCredsSvcWithProviders(ctx context.Context, conf *Config, client redis.UniversalClient, providers credentials.Providers) (*credsSvc, error) {
	return newCredsSvc(ctx, conf, client, providers, nil)
}

func newCredsSvc(ctx context.Context, conf *Config, client redis.UniversalClient, providers credentials.Providers, proxyOwners map[string]map[string]string) (*credsSvc, error) {
	if err := conf.DynamicCredentials.Validate(); err != nil {
		return nil, err
	}
	if err := ValidateReferences(conf, providers); err != nil {
		return nil, err
	}
	resolver, err := credentials.NewResolver(ctx, providers)
	if err != nil {
		return nil, err
	}

	service := &credsSvc{
		lifetime:    ctx,
		config:      *conf,
		types:       conf.Types(),
		proxyOwners: proxyOwners,
		providers:   providers,
		resolver:    resolver,
		client:      client,
		writer:      semaphore.NewWeighted(1),
	}
	if !conf.DynamicCredentials.Enabled {
		service.publish(service.configuredCredentials())
		return service, nil
	}
	if client == nil {
		return nil, fmt.Errorf("%w: dynamic credentials require a Redis client", dom.ErrInvalidArg)
	}

	if err := service.refresh(ctx); err != nil {
		return nil, fmt.Errorf("unable to load dynamic credentials: %w", err)
	}

	go service.watch(ctx)
	return service, nil
}

func (s *credsSvc) configuredCredentials() *credentialSnapshot {
	snapshot := &credentialSnapshot{
		s3:       make(map[string]map[string]s3.CredentialsV4),
		swift:    make(map[string]map[string]swift.Credentials),
		indexes:  make(map[string]*S3CredentialIndex),
		resolver: s.resolver,
		aliases:  make(map[redisCredential]s3AliasRecord),
	}
	for name, storage := range s.config.Storages {
		switch storage.Type {
		case dom.S3:
			users := make(map[string]s3.CredentialsV4, len(storage.S3.Credentials))
			maps.Copy(users, storage.S3.Credentials)
			snapshot.s3[name] = users
		case dom.Swift:
			users := make(map[string]swift.Credentials, len(storage.Swift.Credentials))
			maps.Copy(users, storage.Swift.Credentials)
			snapshot.swift[name] = users
		}
	}
	return snapshot
}

func (s *credsSvc) publish(snapshot *credentialSnapshot) {
	for storage := range snapshot.s3 {
		if s.types[storage] != dom.S3 {
			delete(snapshot.s3, storage)
		}
	}

	if s.proxyOwners != nil {
		s.applyProxyAliases(snapshot)
	}
	snapshot.aliases = nil

	for name, pairs := range snapshot.s3 {
		snapshot.indexes[name] = s.IndexS3Credentials(pairs)
	}
	s.current.Store(snapshot)
}

func (s *credsSvc) MainStorage() string {
	return s.config.Main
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
	config := s.config.Storages[storage].S3
	if config == nil {
		return s3.StorageAddress{}, dom.ErrNotFound
	}
	return config.StorageAddress, nil
}

func (s *credsSvc) GetSwiftAddress(storage string) (swift.StorageAddress, error) {
	config := s.config.Storages[storage].Swift
	if config == nil {
		return swift.StorageAddress{}, dom.ErrNotFound
	}
	return config.StorageAddress, nil
}

func (s *credsSvc) ListUsers(storage string) []string {
	current := s.current.Load()
	if _, ok := current.s3[storage]; ok {
		users := make(map[string]struct{})
		current.collectS3Users(storage, users)
		return slices.Sorted(maps.Keys(users))
	}
	return slices.Sorted(maps.Keys(current.swift[storage]))
}

func (s *credsSvc) ListAllUsers() []string {
	current := s.current.Load()
	users := make(map[string]struct{})
	for storage := range current.s3 {
		current.collectS3Users(storage, users)
	}
	for _, pairs := range current.swift {
		for user := range pairs {
			users[user] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(users))
}

// CredentialLookup shares the provider clients and document cache with
// storage credentials. Each task gets its own consistent view of a document.
func (s *credsSvc) CredentialLookup() *credentials.Lookup {
	return s.resolver.Lookup()
}

// Snapshot pins the aliases and raw fields of one Redis revision. Provider
// values remain on demand and follow their own cache lifetime.
func (s *credsSvc) Snapshot() CredentialSnapshot {
	return s.current.Load()
}

func (s *credsSvc) ListCredentials(storage string) []CredentialInfo {
	return s.current.Load().ListCredentials(storage)
}

func (snapshot *credentialSnapshot) ListCredentials(storage string) []CredentialInfo {
	users := make([]CredentialInfo, 0, len(snapshot.s3[storage])+len(snapshot.swift[storage]))
	for user, pair := range snapshot.s3[storage] {
		users = append(users, credentialInfo(user, pair.AccessKeyID, pair.SecretAccessKey))
	}
	for user, pair := range snapshot.swift[storage] {
		users = append(users, credentialInfo(user, pair.Username, pair.Password, pair.DomainName, pair.TenantName))
	}
	return users
}

func credentialInfo(alias, id string, fields ...string) CredentialInfo {
	literal, ok := credentials.Literal(id)
	info := CredentialInfo{
		Alias:        alias,
		AccessKey:    literal,
		UsesProvider: !ok,
	}
	for _, field := range fields {
		if _, ok := credentials.Literal(field); !ok {
			info.UsesProvider = true
			break
		}
	}
	return info
}

func (s *credsSvc) ValidateReplicationID(id entity.UniversalReplicationID) error {
	from := id.FromStorage()
	to := id.ToStorage()
	if err := s.config.sameStorType(from, to); err != nil {
		return err
	}

	current := s.current.Load()
	user := id.User()
	if err := s.validateUser(current, from, user); err != nil {
		return fmt.Errorf("unable to validate user %q on source storage %q: %w", user, from, err)
	}
	if err := s.validateUser(current, to, user); err != nil {
		return fmt.Errorf("unable to validate user %q on destination storage %q: %w", user, to, err)
	}
	return id.Validate()
}

func (s *credsSvc) HasUser(storage, user string) error {
	return s.validateUser(s.current.Load(), storage, user)
}

func (s *credsSvc) validateUser(snapshot *credentialSnapshot, storage, user string) error {
	if s.proxyOwners != nil {
		for credential := range snapshot.s3[storage] {
			if snapshot.S3Identity(storage, credential).User == user {
				return nil
			}
		}
		return dom.ErrNotFound
	}

	// Management clients distinguish invalid static configuration from an
	// alias that may still arrive via dynamic credential distribution.
	if !s.config.DynamicCredentials.Enabled {
		return s.config.Exists(storage, user)
	}

	if _, ok := snapshot.s3[storage][user]; ok {
		return nil
	}
	if _, ok := snapshot.swift[storage][user]; ok {
		return nil
	}
	if _, ok := s.types[storage]; !ok {
		return fmt.Errorf("%w: unknown storage %q", dom.ErrNotFound, storage)
	}
	return fmt.Errorf("%w: unknown user %q for storage %q", dom.ErrNotFound, user, storage)
}

func (s *credsSvc) GetS3Credentials(ctx context.Context, storage, user string) (s3.CredentialsV4, error) {
	if s.proxyOwners != nil {
		return s3.CredentialsV4{}, fmt.Errorf("%w: Proxy requires a caller credential and policy owner", dom.ErrInvalidArg)
	}
	return s.current.Load().GetS3Credentials(ctx, storage, user)
}

func (snapshot *credentialSnapshot) GetS3Credentials(ctx context.Context, storage, user string) (s3.CredentialsV4, error) {
	raw, ok := snapshot.s3[storage][user]
	if !ok {
		return s3.CredentialsV4{}, dom.ErrNotFound
	}

	return resolveS3(ctx, snapshot.resolver.Lookup(), raw)
}

func (s *credsSvc) GetSwiftCredentials(ctx context.Context, storage, user string) (swift.Credentials, error) {
	return s.current.Load().GetSwiftCredentials(ctx, storage, user)
}

func (snapshot *credentialSnapshot) GetSwiftCredentials(ctx context.Context, storage, user string) (swift.Credentials, error) {
	raw, ok := snapshot.swift[storage][user]
	if !ok {
		return swift.Credentials{}, dom.ErrNotFound
	}

	return resolveSwift(ctx, snapshot.resolver.Lookup(), raw)
}

func (s *credsSvc) FindS3Credentials(ctx context.Context, storage, accessKey string) (string, s3.CredentialsV4, error) {
	return s.current.Load().FindS3Credentials(ctx, storage, accessKey)
}

func (snapshot *credentialSnapshot) FindS3Credentials(ctx context.Context, storage, accessKey string) (string, s3.CredentialsV4, error) {
	index := snapshot.indexes[storage]
	if index == nil {
		return "", s3.CredentialsV4{}, dom.ErrNotFound
	}
	return index.Find(ctx, accessKey)
}

func (s *credsSvc) validateS3Pair(pair s3.CredentialsV4) error {
	if err := pair.Validate(); err != nil {
		return fmt.Errorf("%w: invalid S3 credentials: %w", dom.ErrInvalidArg, err)
	}
	return s.providers.ValidateFields(pair.AccessKeyID, pair.SecretAccessKey)
}

func (s *credsSvc) SetS3Credentials(ctx context.Context, storage, user string, pair s3.CredentialsV4) error {
	if err := s.validateS3Pair(pair); err != nil {
		return err
	}

	key := redisCredential{
		kind:    dom.S3,
		storage: storage,
		alias:   user,
	}
	return storeCredentials(ctx, s, key, pair)
}

func (s *credsSvc) SetSwiftCredentials(ctx context.Context, storage, user string, pair swift.Credentials) error {
	if err := pair.Validate(); err != nil {
		return fmt.Errorf("%w: invalid Swift credentials: %w", dom.ErrInvalidArg, err)
	}
	if err := validateSwiftFields(s.providers, pair); err != nil {
		return err
	}

	key := redisCredential{
		kind:    dom.Swift,
		storage: storage,
		alias:   user,
	}
	return storeCredentials(ctx, s, key, pair)
}
