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

// Proxy needs two names for an S3 request. The policy owner determines
// where the request goes, and the credential name selects the caller's
// keys there. This file combines configured groups and Redis registrations
// into one lookup and checks ownership when a caller's keys change.

package objstore

import (
	"context"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
)

// ProxyConfig maps credential names to policy users on each storage.
// A credential outside a group represents its own user.
type ProxyConfig struct {
	Owners map[string]map[string]string
	Config
}

// ValidProxyOwner checks explicit group names. Replication IDs use colons
// to separate the policy user from storage and bucket names.
func ValidProxyOwner(name string) bool {
	return strings.TrimSpace(name) != "" && !strings.Contains(name, ":")
}

func NewProxyCredsSvc(ctx context.Context, conf *ProxyConfig, client redis.UniversalClient, providers credentials.Providers) (*credsSvc, error) {
	owners := conf.Owners
	if owners == nil {
		owners = make(map[string]map[string]string)
	}

	return newCredsSvc(ctx, &conf.Config, client, providers, owners)
}

func (snapshot *credentialSnapshot) S3Identity(storage, credential string) s3.Identity {
	if _, ok := snapshot.s3[storage][credential]; !ok {
		return s3.Identity{}
	}

	user := snapshot.owners[storage][credential]
	if user == "" {
		user = credential
	}
	return s3.Identity{
		User:       user,
		Credential: credential,
	}
}

func (snapshot *credentialSnapshot) collectS3Users(storage string, users map[string]struct{}) {
	for name := range snapshot.s3[storage] {
		caller := snapshot.S3Identity(storage, name)
		users[caller.User] = struct{}{}
	}
}

// The owner belongs to the encrypted record. The field key identifies the
// credential that can be rotated independently of the Worker's credentials.
type s3AliasRecord struct {
	User        string
	Credentials s3.CredentialsV4
}

func (s *credsSvc) SetS3AliasCredentials(ctx context.Context, storage string, caller s3.Identity, pair s3.CredentialsV4) error {
	if !ValidProxyOwner(caller.User) {
		return fmt.Errorf("%w: Proxy user must be nonempty and cannot contain a colon", dom.ErrInvalidArg)
	}
	if strings.TrimSpace(caller.Credential) == "" {
		return fmt.Errorf("%w: Proxy alias is required", dom.ErrInvalidArg)
	}
	if err := s.validateS3Pair(pair); err != nil {
		return err
	}

	key := redisCredential{
		kind:      dom.S3,
		storage:   storage,
		alias:     caller.Credential,
		proxyOnly: true,
	}
	record := s3AliasRecord{
		User:        caller.User,
		Credentials: pair,
	}
	return storeCredentials(ctx, s, key, record)
}

// Check the revision read under WATCH. A concurrent update can claim the
// same credential on another storage between validation and the write.
func (snapshot *credentialSnapshot) validateOwnerChange(key redisCredential) error {
	owner := key.alias
	if key.proxyOnly {
		owner = snapshot.aliases[key].User
	}

	if owner != key.alias {
		for _, users := range snapshot.s3 {
			if _, found := users[key.alias]; found {
				return fmt.Errorf("%w: a Worker user cannot be assigned to another owner", dom.ErrInvalidArg)
			}
		}
	}

	for other, record := range snapshot.aliases {
		if other.alias == key.alias && record.User != owner {
			return fmt.Errorf("%w: credential belongs to a different owner", dom.ErrInvalidArg)
		}
		if other.alias == owner && record.User != owner {
			return fmt.Errorf("%w: a group member cannot own another group", dom.ErrInvalidArg)
		}
		if record.User == key.alias && key.alias != owner {
			return fmt.Errorf("%w: a policy owner cannot join another group", dom.ErrInvalidArg)
		}
	}
	return nil
}

// Combine the three sources before indexing access IDs. Redis iteration
// order must not decide whether a shadowed ID can still sign requests.
func (s *credsSvc) applyProxyAliases(snapshot *credentialSnapshot) {
	snapshot.owners = make(map[string]map[string]string, len(snapshot.s3))
	for storage := range snapshot.s3 {
		owners := make(map[string]string, len(s.proxyOwners[storage]))
		for name, user := range s.proxyOwners[storage] {
			owners[name] = user
			owners[user] = user
		}
		snapshot.owners[storage] = owners
	}

	for key, record := range snapshot.aliases {
		pairs, ok := snapshot.s3[key.storage]
		if !ok {
			continue
		}

		// Worker cannot see Proxy's groups. Conflicting assignments must
		// disable the name even if a configured pair would otherwise win.
		if user := s.proxyOwners[key.storage][record.User]; user != "" && user != record.User {
			delete(pairs, key.alias)
			continue
		}

		owners := snapshot.owners[key.storage]
		owner := owners[key.alias]
		if _, exists := pairs[key.alias]; exists && owner == "" {
			owner = key.alias
		}
		if owner != "" && owner != record.User {
			delete(pairs, key.alias)
			continue
		}
		if s.config.Storages[key.storage].S3.HasUser(key.alias) {
			continue
		}

		owners[key.alias] = record.User
		pairs[key.alias] = record.Credentials
	}
}
