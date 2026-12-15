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
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/idna"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/vault"
)

type CredentialProviderType string

const (
	credentialProviderInline     CredentialProviderType = "inline"
	CredentialProviderRedis      CredentialProviderType = "redis"
	CredentialProviderVault      CredentialProviderType = "vault"
	CredentialProviderFilesystem CredentialProviderType = "filesystem"
)

type CredentialProviderMode string

const (
	CredentialReadOnly  CredentialProviderMode = "readOnly"
	CredentialReadWrite CredentialProviderMode = "readWrite"
)

const (
	defaultCredentialPollInterval = 3 * time.Second
	defaultCredentialMaxStale     = 30 * time.Second
	defaultVaultRequestTimeout    = 5 * time.Second
	defaultHTTPSPort              = "443"
	minPasswordLength             = 12
)

// CredentialProviders holds the named profiles declared at the service root.
// Each storage selects a profile by name with credentialProvider.
type CredentialProviders map[string]CredentialProviderConfig

func (p *CredentialProviders) UnmarshalYAML(node *yaml.Node) error {
	var entries map[string]yaml.Node
	if err := node.Decode(&entries); err != nil {
		return fmt.Errorf("%w: expected a credentialProviders mapping at line %d", dom.ErrInvalidStorageConfig, node.Line)
	}

	// CFG_ overrides match YAML keys without regard to case.
	names := slices.Sorted(maps.Keys(entries))
	decoded := make(CredentialProviders, len(names))
	for i, name := range names {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("%w: credential provider name must not be blank", dom.ErrInvalidStorageConfig)
		}
		for _, other := range names[:i] {
			if strings.EqualFold(name, other) {
				return fmt.Errorf("%w: credential provider names %q and %q must be distinct ignoring case", dom.ErrInvalidStorageConfig, other, name)
			}
		}

		entry := entries[name]
		var profile *CredentialProviderConfig
		if err := entry.Decode(&profile); err != nil {
			return fmt.Errorf("unable to decode credentialProviders.%s: %w", name, err)
		}
		if profile == nil {
			return fmt.Errorf("%w: credentialProviders.%s: expected a credential provider mapping", dom.ErrInvalidStorageConfig, name)
		}
		decoded[name] = *profile
	}

	*p = decoded
	return nil
}

type CredentialProviderConfig struct {
	Filesystem *FilesystemCredentialConfig
	Redis      *RedisCredentialConfig
	Vault      *VaultCredentialConfig
	Type       CredentialProviderType
	Mode       CredentialProviderMode
}

type CredentialCacheConfig struct {
	PollInterval time.Duration `yaml:"pollInterval,omitempty"`
	MaxStale     time.Duration `yaml:"maxStale,omitempty"`
}

func (c CredentialCacheConfig) withDefaults() (CredentialCacheConfig, error) {
	if c.PollInterval < 0 {
		return c, fmt.Errorf("%w: pollInterval must be nonnegative", dom.ErrInvalidStorageConfig)
	}
	if c.MaxStale < 0 {
		return c, fmt.Errorf("%w: maxStale must be nonnegative", dom.ErrInvalidStorageConfig)
	}

	if c.PollInterval == 0 {
		c.PollInterval = defaultCredentialPollInterval
	}
	if c.MaxStale == 0 {
		c.MaxStale = defaultCredentialMaxStale
	}

	// Leave time for a refresh before the cached credentials expire.
	if c.MaxStale <= c.PollInterval {
		return c, fmt.Errorf("%w: credential cache maxStale must exceed pollInterval", dom.ErrInvalidStorageConfig)
	}

	return c, nil
}

type RedisCredentialConfig struct {
	MasterPassword        string `yaml:"masterPassword,omitempty"`
	CredentialCacheConfig `yaml:",inline"`
	DisableEncryption     bool `yaml:"disableEncryption,omitempty"`
}

func (c DynamicCredentialsConfig) validateEncryption() error {
	redis := RedisCredentialConfig{
		MasterPassword:    c.MasterPassword,
		DisableEncryption: c.DisableEncryption,
	}
	return redis.validateEncryption()
}

func (c RedisCredentialConfig) validateEncryption() error {
	if c.DisableEncryption {
		return nil
	}

	if c.MasterPassword == "" {
		return fmt.Errorf("%w: masterPassword is required for encrypted Redis credentials", dom.ErrInvalidArg)
	}
	if len(c.MasterPassword) < minPasswordLength {
		return fmt.Errorf("%w: masterPassword must be at least %d bytes long", dom.ErrInvalidArg, minPasswordLength)
	}

	return nil
}

type FilesystemCredentialConfig struct {
	Directory string `yaml:"directory"`
	// UnixGroupReadable requests group read access on new and replaced files
	// and group read and search access on new directories.
	UnixGroupReadable     bool `yaml:"unixGroupReadable,omitempty"`
	CredentialCacheConfig `yaml:",inline"`
}

func (c FilesystemCredentialConfig) withDefaults(mode CredentialProviderMode) (FilesystemCredentialConfig, error) {
	if strings.TrimSpace(c.Directory) == "" {
		return c, fmt.Errorf("%w: filesystem directory is required", dom.ErrInvalidStorageConfig)
	}
	if strings.ContainsRune(c.Directory, 0) {
		return c, fmt.Errorf("%w: invalid filesystem directory", dom.ErrInvalidStorageConfig)
	}

	if !filesystemWritesSupported && mode == CredentialReadWrite {
		return c, fmt.Errorf("%w: filesystem credentials on this platform require readOnly mode", dom.ErrInvalidStorageConfig)
	}

	cache, err := c.CredentialCacheConfig.withDefaults()
	c.CredentialCacheConfig = cache
	return c, err
}

type VaultCredentialConfig struct {
	Address               string `yaml:"address"`
	CAFile                string `yaml:"caFile,omitempty"`
	TokenFile             string `yaml:"tokenFile"`
	Mount                 string `yaml:"mount"`
	PathPrefix            string `yaml:"pathPrefix,omitempty"`
	CredentialCacheConfig `yaml:",inline"`
	RequestTimeout        time.Duration `yaml:"requestTimeout,omitempty"`
}

func (c VaultCredentialConfig) withDefaults() (VaultCredentialConfig, error) {
	if err := vault.ValidateKVAddress(c.Address); err != nil {
		return c, fmt.Errorf("%w: invalid Vault address: %w", dom.ErrInvalidStorageConfig, err)
	}
	if strings.TrimSpace(c.TokenFile) == "" {
		return c, fmt.Errorf("%w: Vault tokenFile is required", dom.ErrInvalidStorageConfig)
	}

	if c.RequestTimeout < 0 {
		return c, fmt.Errorf("%w: Vault requestTimeout must be nonnegative", dom.ErrInvalidStorageConfig)
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = defaultVaultRequestTimeout
	}

	cache, err := c.CredentialCacheConfig.withDefaults()
	c.CredentialCacheConfig = cache
	return c, err
}

type credentialProviderHeader struct {
	Type CredentialProviderType `yaml:"type"`
	Mode CredentialProviderMode `yaml:"mode,omitempty"`
}

type credentialProviderSettings interface {
	FilesystemCredentialConfig | RedisCredentialConfig | VaultCredentialConfig
}

type credentialProviderYAML[T credentialProviderSettings] struct {
	Settings                 *T                   `yaml:",inline"`
	Unknown                  map[string]yaml.Node `yaml:",inline"`
	credentialProviderHeader `yaml:",inline"`
}

func decodeCredentialProviderSettings[T credentialProviderSettings](node *yaml.Node, kind CredentialProviderType) (*T, error) {
	// Even a type-only entry has settings. Required fields are checked when a storage selects it.
	decoded := credentialProviderYAML[T]{Settings: new(T)}
	if err := node.Decode(&decoded); err != nil {
		// YAML type errors may include input values supplied in the credential provider entry.
		return nil, fmt.Errorf("%w: invalid %s credential provider settings at line %d", dom.ErrInvalidStorageConfig, kind, node.Line)
	}

	if len(decoded.Unknown) != 0 {
		key := slices.Sorted(maps.Keys(decoded.Unknown))[0]
		return nil, fmt.Errorf("%w: unsupported field %q for %s credential provider at line %d", dom.ErrInvalidStorageConfig, key, kind, node.Line)
	}

	return decoded.Settings, nil
}

func (p *CredentialProviderConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("%w: expected a credential provider mapping at line %d", dom.ErrInvalidStorageConfig, node.Line)
	}

	// The type determines which provider-specific fields are allowed.
	var header credentialProviderHeader
	if err := node.Decode(&header); err != nil {
		return fmt.Errorf("%w: invalid credential provider type or mode at line %d", dom.ErrInvalidStorageConfig, node.Line)
	}

	config := CredentialProviderConfig{
		Type: header.Type,
		Mode: header.Mode,
	}

	var err error
	switch header.Type {
	case "":
		return fmt.Errorf("%w: credential provider type is required at line %d", dom.ErrInvalidStorageConfig, node.Line)
	case CredentialProviderFilesystem:
		config.Filesystem, err = decodeCredentialProviderSettings[FilesystemCredentialConfig](node, header.Type)
	case CredentialProviderRedis:
		config.Redis, err = decodeCredentialProviderSettings[RedisCredentialConfig](node, header.Type)
	case CredentialProviderVault:
		config.Vault, err = decodeCredentialProviderSettings[VaultCredentialConfig](node, header.Type)
	default:
		return fmt.Errorf("%w: unsupported credential provider type %q at line %d", dom.ErrInvalidStorageConfig, header.Type, node.Line)
	}
	if err != nil {
		return err
	}

	*p = config
	return nil
}

func (p CredentialProviderConfig) MarshalYAML() (any, error) {
	header := credentialProviderHeader{
		Type: p.Type,
		Mode: p.Mode,
	}

	switch p.Type {
	case CredentialProviderFilesystem:
		return credentialProviderYAML[FilesystemCredentialConfig]{
			credentialProviderHeader: header,
			Settings:                 p.Filesystem,
		}, nil
	case CredentialProviderRedis:
		return credentialProviderYAML[RedisCredentialConfig]{
			credentialProviderHeader: header,
			Settings:                 p.Redis,
		}, nil
	case CredentialProviderVault:
		return credentialProviderYAML[VaultCredentialConfig]{
			credentialProviderHeader: header,
			Settings:                 p.Vault,
		}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported credential provider type %q", dom.ErrInvalidStorageConfig, p.Type)
	}
}

func (p CredentialProviderConfig) withDefaults() (CredentialProviderConfig, error) {
	if p.Mode == "" {
		p.Mode = CredentialReadOnly
	}
	if p.Mode != CredentialReadOnly && p.Mode != CredentialReadWrite {
		return p, fmt.Errorf("%w: unsupported credential provider mode %q", dom.ErrInvalidStorageConfig, p.Mode)
	}

	// Resolve a copy so marshaling the original config preserves omitted fields.
	switch p.Type {
	case CredentialProviderFilesystem:
		if p.Filesystem == nil || p.Redis != nil || p.Vault != nil {
			return p, fmt.Errorf("%w: expected only filesystem settings for a filesystem credential provider", dom.ErrInvalidStorageConfig)
		}

		settings, err := p.Filesystem.withDefaults(p.Mode)
		if err != nil {
			return p, err
		}
		p.Filesystem = &settings

	case CredentialProviderRedis:
		if p.Redis == nil || p.Vault != nil || p.Filesystem != nil {
			return p, fmt.Errorf("%w: expected only Redis settings for a redis credential provider", dom.ErrInvalidStorageConfig)
		}

		settings := *p.Redis
		if err := settings.validateEncryption(); err != nil {
			return p, fmt.Errorf("%w: invalid Redis encryption settings: %w", dom.ErrInvalidStorageConfig, err)
		}

		cache, err := settings.CredentialCacheConfig.withDefaults()
		if err != nil {
			return p, err
		}

		settings.CredentialCacheConfig = cache
		p.Redis = &settings

	case CredentialProviderVault:
		if p.Vault == nil || p.Redis != nil || p.Filesystem != nil {
			return p, fmt.Errorf("%w: expected only Vault settings for a vault credential provider", dom.ErrInvalidStorageConfig)
		}

		settings, err := p.Vault.withDefaults()
		if err != nil {
			return p, err
		}
		p.Vault = &settings

	default:
		return p, fmt.Errorf("%w: unsupported credential provider type %q", dom.ErrInvalidStorageConfig, p.Type)
	}

	return p, nil
}

type resolvedCredentialProvider struct {
	name        string
	config      CredentialProviderConfig
	vaultOrigin string
	path        VaultStoragePath
}

func (p CredentialProviders) resolve(name string, legacy DynamicCredentialsConfig) (resolvedCredentialProvider, error) {
	if name == "" {
		config, err := legacy.implicitProvider()
		return resolvedCredentialProvider{config: config}, err
	}

	profile, ok := p[name]
	if !ok {
		return resolvedCredentialProvider{}, fmt.Errorf("%w: unknown credential provider %q", dom.ErrInvalidStorageConfig, name)
	}

	config, err := profile.withDefaults()
	if err != nil {
		return resolvedCredentialProvider{}, fmt.Errorf("invalid credential provider %q: %w", name, err)
	}
	resolved := resolvedCredentialProvider{
		name:   name,
		config: config,
	}

	if config.Vault != nil {
		resolved.vaultOrigin, err = canonicalVaultOrigin(config.Vault.Address)
		if err != nil {
			return resolvedCredentialProvider{}, fmt.Errorf("unable to determine Vault origin for credential provider %q: %w", name, err)
		}
	}
	return resolved, nil
}

// UsesCredentialProviders reports whether any storage selects a named provider.
// An unused definition does not change how storage credentials are loaded.
func (s StoragesConfig[_, _]) UsesCredentialProviders() bool {
	for _, storage := range s.Storages {
		if storage.CredentialProvider != "" {
			return true
		}
	}
	return false
}

func (s StoragesConfig[_, _]) resolveCredentialProviders(
	providers CredentialProviders, types ...dom.StorageType,
) (map[string]resolvedCredentialProvider, error) {
	// The Proxy forwards Swift requests without reading the Worker's credentials.
	names := slices.Sorted(maps.Keys(s.Storages))
	if len(types) != 0 {
		names = slices.DeleteFunc(names, func(name string) bool {
			return !slices.Contains(types, s.Storages[name].Type)
		})
	}

	resolved := make(map[string]resolvedCredentialProvider, len(names))
	profiles := make(map[string]resolvedCredentialProvider)
	for _, name := range names {
		storage := s.Storages[name]
		providerName := storage.CredentialProvider

		// Resolve a shared profile once, then bind a copy to each storage.
		binding, ok := profiles[providerName]
		if !ok {
			var err error
			binding, err = providers.resolve(providerName, s.DynamicCredentials)
			if err != nil {
				return nil, fmt.Errorf("unable to resolve credentials for storage %q: %w", name, err)
			}
			profiles[providerName] = binding
		}

		if providerName != "" && storage.hasInlineCredentials() {
			return nil, fmt.Errorf("%w: inline credentials conflict with %s credential provider %q for storage %q",
				dom.ErrInvalidStorageConfig, binding.config.Type, providerName, name)
		}

		if binding.config.Filesystem != nil {
			if storage.Type != dom.S3 && storage.Type != dom.Swift {
				return nil, fmt.Errorf("%w: unsupported filesystem credential storage type %q", dom.ErrInvalidStorageConfig, storage.Type)
			}
			if !validFilesystemSegment(name) {
				return nil, fmt.Errorf("%w: storage name %q must be a single valid filesystem path segment", dom.ErrInvalidStorageConfig, name)
			}
		}

		if vaultConfig := binding.config.Vault; vaultConfig != nil {
			storagePath, err := vaultConfig.storagePath(storage.Type, name)
			if err != nil {
				return nil, fmt.Errorf("unable to resolve Vault path for credential provider %q and storage %q: %w", providerName, name, err)
			}
			binding.path = storagePath
		}
		resolved[name] = binding
	}

	if err := s.validateCredentialProviderOverlaps(names, resolved); err != nil {
		return nil, err
	}
	return resolved, nil
}

func (c VaultCredentialConfig) storagePath(kind dom.StorageType, name string) (VaultStoragePath, error) {
	storage := VaultStoragePath{
		Prefix:      c.PathPrefix,
		StorageType: kind,
		StorageName: name,
	}
	if err := storage.validate(); err != nil {
		return VaultStoragePath{}, fmt.Errorf("%w: %w", dom.ErrInvalidStorageConfig, err)
	}

	if !vault.ValidKVSegment(c.Mount) {
		return VaultStoragePath{}, fmt.Errorf("%w: Vault mount must be a single valid path segment", dom.ErrInvalidStorageConfig)
	}

	return storage, nil
}

func (c DynamicCredentialsConfig) implicitProvider() (CredentialProviderConfig, error) {
	if !c.Enabled {
		return CredentialProviderConfig{
			Type: credentialProviderInline,
			Mode: CredentialReadOnly,
		}, nil
	}

	if err := c.Validate(); err != nil {
		return CredentialProviderConfig{}, fmt.Errorf("%w: invalid dynamic credentials config: %w", dom.ErrInvalidStorageConfig, err)
	}

	// Implicit Redis requires an explicit polling interval and has no maxStale limit.
	return CredentialProviderConfig{
		Type: CredentialProviderRedis,
		Mode: CredentialReadWrite,
		Redis: &RedisCredentialConfig{
			MasterPassword:        c.MasterPassword,
			DisableEncryption:     c.DisableEncryption,
			CredentialCacheConfig: CredentialCacheConfig{PollInterval: c.PollInterval},
		},
	}, nil
}

func (s StoragesConfig[_, _]) validateCredentialProviderOverlaps(
	names []string,
	resolved map[string]resolvedCredentialProvider,
) error {
	for i, name := range names {
		provider := resolved[name]
		for _, otherName := range names[i+1:] {
			other := resolved[otherName]

			// A shared mount cannot assign one storage's credential directory to another.
			sameVaultMount := provider.config.Vault != nil && other.config.Vault != nil &&
				provider.config.Vault.Mount == other.config.Vault.Mount &&
				provider.vaultOrigin == other.vaultOrigin
			if sameVaultMount && provider.path.overlaps(other.path) {
				return fmt.Errorf("%w: overlapping Vault credential paths for storages %q and %q", dom.ErrInvalidStorageConfig, name, otherName)
			}

			// All Redis providers use the same credentials hash and encryption settings.
			first := provider.config.Redis
			second := other.config.Redis
			if first != nil && second != nil && (first.DisableEncryption != second.DisableEncryption ||
				(!first.DisableEncryption && first.MasterPassword != second.MasterPassword)) {
				return fmt.Errorf("%w: incompatible Redis credential encryption settings for storages %q and %q sharing a Redis hash",
					dom.ErrInvalidStorageConfig, name, otherName)
			}

			// A named binding must own its entire Redis credential prefix. Legacy-only
			// installations keep the existing colon-delimited field behavior.
			hasNamedProvider := provider.name != "" || other.name != ""
			usesRedis := first != nil || second != nil
			if hasNamedProvider && usesRedis && s.Storages[name].Type == s.Storages[otherName].Type &&
				strings.HasPrefix(otherName, name+":") {
				return fmt.Errorf("%w: overlapping Redis credential prefixes for storages %q and %q", dom.ErrInvalidStorageConfig, name, otherName)
			}
		}
	}

	return nil
}

func canonicalVaultOrigin(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil {
		// A parse error can contain the supplied address.
		return "", fmt.Errorf("%w: invalid Vault address", dom.ErrInvalidStorageConfig)
	}

	host := u.Hostname()
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	} else {
		// Match net/http's spelling of internationalized hosts when IDNA conversion is possible.
		if ascii, err := idna.Lookup.ToASCII(host); err == nil {
			host = ascii
		}
		host = strings.ToLower(host)
	}

	port := u.Port()
	if port == "" {
		port = defaultHTTPSPort
	} else if number, err := strconv.Atoi(port); err == nil {
		// Ports with leading zeroes can still refer to the same Vault server.
		port = strconv.Itoa(number)
	}

	return net.JoinHostPort(host, port), nil
}
