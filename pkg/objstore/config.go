// Copyright 2025 Clyso GmbH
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
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/ratelimit"
)

type CommonConfig struct {
	CredentialProvider string              `yaml:"credentialProvider,omitempty"`
	Type               dom.StorageType     `yaml:"type"`
	RateLimit          ratelimit.RateLimit `yaml:"rateLimit"`
}

type StorageConfig interface {
	Validate() error
	UserList() []string
	HasUser(user string) bool
	comparable
}

type StoragesConfig[
	S3Config StorageConfig,
	SwiftConfig StorageConfig,
] struct {
	Storages           map[string]GenericStorage[S3Config, SwiftConfig] `yaml:"storages"`
	Main               string                                           `yaml:"main"`
	DynamicCredentials DynamicCredentialsConfig                         `yaml:"dynamicCredentials"`
	DisableProxy       bool                                             `yaml:"disableProxy"`
}

// Keep each entry's name available when reporting errors in its settings.
type storagesYAML struct {
	Storages            map[string]yaml.Node     `yaml:"storages"`
	CredentialProviders yaml.Node                `yaml:"credentialProviders"`
	Main                string                   `yaml:"main"`
	DynamicCredentials  DynamicCredentialsConfig `yaml:"dynamicCredentials"`
	Vault               yaml.Node                `yaml:"vault"`
	CredentialCache     yaml.Node                `yaml:"credentialCache"`
	DisableProxy        bool                     `yaml:"disableProxy"`
}

func (s *StoragesConfig[S3Config, SwiftConfig]) UnmarshalYAML(node *yaml.Node) error {
	raw := storagesYAML{
		Main:               s.Main,
		DynamicCredentials: s.DynamicCredentials,
		DisableProxy:       s.DisableProxy,
	}
	// yaml.v3 leaves an omitted field untouched and resets a null map to nil.
	if s.Storages != nil {
		raw.Storages = make(map[string]yaml.Node)
	}

	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("%w: invalid storage settings at line %d", dom.ErrInvalidStorageConfig, node.Line)
	}
	if !raw.Vault.IsZero() || !raw.CredentialCache.IsZero() {
		return fmt.Errorf("%w: storage.vault and storage.credentialCache are unsupported, use named credentialProviders entries",
			dom.ErrInvalidStorageConfig)
	}

	if !raw.CredentialProviders.IsZero() {
		return fmt.Errorf("%w: credentialProviders belongs at the root, alongside storage", dom.ErrInvalidStorageConfig)
	}

	// Keep omitted settings and replace the receiver only after every entry decodes.
	decoded := StoragesConfig[S3Config, SwiftConfig]{
		Main:               raw.Main,
		DynamicCredentials: raw.DynamicCredentials,
		DisableProxy:       raw.DisableProxy,
	}
	if raw.Storages != nil {
		decoded.Storages = make(map[string]GenericStorage[S3Config, SwiftConfig], len(raw.Storages))
		maps.Copy(decoded.Storages, s.Storages)
	}

	for name, entry := range raw.Storages {
		// yaml.v3 leaves an existing non-pointer entry intact for a null value.
		storage := decoded.Storages[name]
		if err := entry.Decode(&storage); err != nil {
			return fmt.Errorf("unable to decode storage.storages.%s: %w", name, err)
		}
		decoded.Storages[name] = storage
	}

	*s = decoded
	return nil
}

type GenericStorage[
	S3Config StorageConfig,
	SwiftConfig StorageConfig,
] struct {
	S3    S3Config
	Swift SwiftConfig
	CommonConfig
}

func (s StoragesConfig[_, _]) Validate() error {
	return s.ValidateWithProviders(nil)
}

// ValidateWithProviders checks every storage and the bindings the service consumes.
// With no types specified, it checks every credential binding.
func (s StoragesConfig[_, _]) ValidateWithProviders(providers CredentialProviders, types ...dom.StorageType) error {
	if len(s.Storages) == 0 {
		return fmt.Errorf("%w: storages config is empty", dom.ErrInvalidStorageConfig)
	}
	if !s.DisableProxy {
		if s.Main == "" {
			return fmt.Errorf("%w: main storage is not set", dom.ErrInvalidStorageConfig)
		}
		if _, ok := s.Storages[s.Main]; !ok {
			return fmt.Errorf("%w: main storage %q is not found in storages list", dom.ErrInvalidStorageConfig, s.Main)
		}
	}

	for name, storConf := range s.Storages {
		if err := storConf.Validate(); err != nil {
			return fmt.Errorf("invalid settings for storage %q: %w", name, err)
		}
	}

	_, err := s.resolveCredentialProviders(providers, types...)
	return err
}

func (s GenericStorage[S3Config, SwiftConfig]) hasInlineCredentials() bool {
	var s3Zero S3Config
	var swiftZero SwiftConfig

	switch s.Type {
	case dom.S3:
		return s.S3 != s3Zero && len(s.S3.UserList()) != 0
	case dom.Swift:
		return s.Swift != swiftZero && len(s.Swift.UserList()) != 0
	default:
		return false
	}
}

func (s GenericStorage[S3Config, SwiftConfig]) Validate() error {
	var s3Zero S3Config
	var swiftZero SwiftConfig
	switch s.Type {
	case dom.S3:
		if s.S3 == s3Zero {
			return fmt.Errorf("%w: storage type is S3 but S3 config is missing", dom.ErrInvalidStorageConfig)
		}
		if s.Swift != swiftZero {
			return fmt.Errorf("%w: storage type is S3 but SWIFT config is set", dom.ErrInvalidStorageConfig)
		}
		return s.S3.Validate()
	case dom.Swift:
		if s.Swift == swiftZero {
			return fmt.Errorf("%w: storage type is SWIFT but SWIFT config is missing", dom.ErrInvalidStorageConfig)
		}
		if s.S3 != s3Zero {
			return fmt.Errorf("%w: storage type is SWIFT but S3 config is set", dom.ErrInvalidStorageConfig)
		}
		return s.Swift.Validate()
	default:
		return fmt.Errorf("%w: unsupported storage type %q", dom.ErrInvalidStorageConfig, s.Type)
	}
}

func (s StoragesConfig[S3Config, SwiftConfig]) Exists(stor, user string) error {
	got, ok := s.Storages[stor]
	if !ok {
		return fmt.Errorf("%w: unknown storage %s", dom.ErrInvalidArg, stor)
	}
	switch got.Type {
	case dom.S3:
		if ok := got.S3.HasUser(user); !ok {
			return fmt.Errorf("%w: unknown user %s for storage %s", dom.ErrInvalidArg, user, stor)
		}
		return nil
	case dom.Swift:
		if ok := got.Swift.HasUser(user); !ok {
			return fmt.Errorf("%w: unknown user %s for storage %s", dom.ErrInvalidArg, user, stor)
		}
		return nil
	default:
		return fmt.Errorf("%w: cannot get user: unsupported storage type %q", dom.ErrInvalidStorageConfig, got.Type)
	}
}

func (s StoragesConfig[S3Config, SwiftConfig]) Types() map[string]dom.StorageType {
	res := make(map[string]dom.StorageType, len(s.Storages))
	for name, conf := range s.Storages {
		res[name] = conf.Type
	}
	return res
}

func (s StoragesConfig[S3Config, SwiftConfig]) sameStorType(fromStorName, toStorName string) error {
	fs, ok := s.Storages[fromStorName]
	if !ok {
		return fmt.Errorf("%w: unknown replication source storage %q", dom.ErrInvalidArg, fromStorName)
	}
	ts, ok := s.Storages[toStorName]
	if !ok {
		return fmt.Errorf("%w: unknown replication destination storage %q", dom.ErrInvalidArg, toStorName)
	}
	if fs.Type != ts.Type {
		return fmt.Errorf("%w: from_storage %q type %q is different from to_storage %q type %q",
			dom.ErrInvalidArg, fromStorName, fs.Type, toStorName, ts.Type)
	}
	return nil
}

func (s StoragesConfig[S3conf, SwiftConf]) S3Storages() map[string]S3conf {
	res := make(map[string]S3conf)
	for name, conf := range s.Storages {
		if conf.Type == dom.S3 {
			res[name] = conf.S3
		}
	}
	return res
}

func (s StoragesConfig[S3conf, SwiftConf]) SwiftStorages() map[string]SwiftConf {
	res := make(map[string]SwiftConf)
	for name, conf := range s.Storages {
		if conf.Type == dom.Swift {
			res[name] = conf.Swift
		}
	}
	return res
}

func (s StoragesConfig[_, _]) RateLimitConf() map[string]ratelimit.RateLimit {
	res := make(map[string]ratelimit.RateLimit, len(s.Storages))
	for name, conf := range s.Storages {
		res[name] = conf.RateLimit
	}
	return res
}

func (s StoragesConfig[S3conf, SwiftConf]) GetMain() GenericStorage[S3conf, SwiftConf] {
	return s.Storages[s.Main]
}

func (a GenericStorage[S3conf, SwiftConf]) UserList() []string {
	var res []string
	switch a.Type {
	case dom.S3:
		res = a.S3.UserList()
	case dom.Swift:
		res = a.Swift.UserList()
	default:
		panic(fmt.Sprintf("unsupported storage type %q in UserList()", a.Type))
	}
	// sort result for consistency
	slices.Sort(res)
	return res
}

type providerReference string

// An omitted or null reference selects automatic credentials. yaml.v3 skips
// this method for null, but otherwise coerces numbers and booleans to strings.
func (name *providerReference) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.MappingNode {
		return fmt.Errorf("%w: replace the credentialProvider mapping with a provider name from credentialProviders", dom.ErrInvalidStorageConfig)
	}

	// Ask yaml.v3 for the string tag instead of relying on its internal tag spelling.
	var text yaml.Node
	text.SetString(node.Value)
	if node.Kind != yaml.ScalarNode || node.ShortTag() != text.ShortTag() {
		return fmt.Errorf("%w: credentialProvider requires a provider name", dom.ErrInvalidStorageConfig)
	}

	if strings.TrimSpace(node.Value) == "" {
		return fmt.Errorf("%w: credentialProvider requires a nonempty provider name", dom.ErrInvalidStorageConfig)
	}

	*name = providerReference(node.Value)
	return nil
}

type storageHeader struct {
	CredentialProvider providerReference   `yaml:"credentialProvider"`
	Type               dom.StorageType     `yaml:"type"`
	VaultCredentials   yaml.Node           `yaml:"vaultCredentials"`
	RateLimit          ratelimit.RateLimit `yaml:"rateLimit"`
}

func (s *GenericStorage[S3conf, SwiftConf]) UnmarshalYAML(node *yaml.Node) error {
	var header storageHeader
	if err := node.Decode(&header); err != nil {
		if errors.Is(err, dom.ErrInvalidStorageConfig) {
			return err
		}
		return fmt.Errorf("%w: invalid type, rateLimit or credentialProvider", dom.ErrInvalidStorageConfig)
	}
	if !header.VaultCredentials.IsZero() {
		return fmt.Errorf("%w: unsupported storage field, replace vaultCredentials with a credentialProvider name from credentialProviders", dom.ErrInvalidStorageConfig)
	}

	decoded := GenericStorage[S3conf, SwiftConf]{
		CommonConfig: CommonConfig{
			Type:               header.Type,
			RateLimit:          header.RateLimit,
			CredentialProvider: string(header.CredentialProvider),
		},
	}

	var err error
	switch header.Type {
	case dom.S3:
		err = node.Decode(&decoded.S3)
	case dom.Swift:
		err = node.Decode(&decoded.Swift)
	case "":
		return fmt.Errorf("%w: storage type is required", dom.ErrInvalidStorageConfig)
	default:
		return fmt.Errorf("%w: unsupported storage type %q", dom.ErrInvalidStorageConfig, header.Type)
	}

	if err != nil {
		// A YAML decoder error can include the value of an inline credential.
		return fmt.Errorf("%w: invalid %s storage settings at line %d", dom.ErrInvalidStorageConfig, header.Type, node.Line)
	}

	*s = decoded
	return nil
}

type storageYAML[T StorageConfig] struct {
	Settings     T `yaml:",inline"`
	CommonConfig `yaml:",inline"`
}

func (s GenericStorage[S3conf, SwiftConf]) MarshalYAML() (any, error) {
	switch s.Type {
	case dom.S3:
		return storageYAML[S3conf]{
			Settings:     s.S3,
			CommonConfig: s.CommonConfig,
		}, nil
	case dom.Swift:
		return storageYAML[SwiftConf]{
			Settings:     s.Swift,
			CommonConfig: s.CommonConfig,
		}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported storage type %q", dom.ErrInvalidStorageConfig, s.Type)
	}
}
