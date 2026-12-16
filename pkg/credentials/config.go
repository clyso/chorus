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

// Package credentials resolves individual credential fields from read-only providers.
package credentials

import (
	"fmt"
	"io/fs"
	"net/url"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	Filesystem = "filesystem"
	Vault      = "vault"

	defaultCacheTTL       = 3 * time.Second
	defaultRequestTimeout = 5 * time.Second
)

// Providers contains the named profiles at the root of a service configuration.
type Providers map[string]Config

type Config struct {
	Type     string         `yaml:"type"`
	CacheTTL *time.Duration `yaml:"cacheTTL,omitempty"`

	Directory string `yaml:"directory,omitempty"`

	Address        string        `yaml:"address,omitempty"`
	Mount          string        `yaml:"mount,omitempty"`
	TokenFile      string        `yaml:"tokenFile,omitempty"`
	CAFile         string        `yaml:"caFile,omitempty"`
	RequestTimeout time.Duration `yaml:"requestTimeout,omitempty"`
}

// Reject unknown options here without changing YAML decoding for other service settings.
type providerInput struct {
	Unknown map[string]yaml.Node `yaml:",inline"`
	Config  `yaml:",inline"`
}

func (p *Providers) UnmarshalYAML(node *yaml.Node) error {
	var profiles map[string]providerInput
	if err := node.Decode(&profiles); err != nil {
		return fmt.Errorf("%w: unable to decode credentialProviders", dom.ErrInvalidStorageConfig)
	}

	result := make(Providers, len(profiles))
	for name, profile := range profiles {
		if len(profile.Unknown) > 0 {
			return fmt.Errorf("%w: unsupported option for credential provider %q", dom.ErrInvalidStorageConfig, name)
		}
		result[name] = profile.Config
	}
	*p = result
	return nil
}

// Validate checks local settings only. Files and network access are checked on use.
func (p Providers) Validate() error {
	for name, config := range p {
		if name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(name, ":{}") {
			return fmt.Errorf("%w: invalid credential provider name", dom.ErrInvalidStorageConfig)
		}
		// CFG_ environment overrides match names case-insensitively.
		for other := range p {
			if name != other && strings.EqualFold(name, other) {
				return fmt.Errorf("%w: credential provider names %q and %q differ only in case", dom.ErrInvalidStorageConfig, name, other)
			}
		}

		if err := config.validate(); err != nil {
			return fmt.Errorf("%w: invalid credential provider %q: %w", dom.ErrInvalidStorageConfig, name, err)
		}
	}
	return nil
}

func (c Config) validate() error {
	if c.cacheTTL() < 0 {
		return fmt.Errorf("cacheTTL cannot be negative")
	}

	switch c.Type {
	case Filesystem:
		if c.Directory == "" {
			return fmt.Errorf("filesystem directory is required")
		}
		if c.Address != "" || c.Mount != "" || c.TokenFile != "" || c.CAFile != "" || c.RequestTimeout != 0 {
			return fmt.Errorf("filesystem provider cannot use Vault settings")
		}
	case Vault:
		if c.Directory != "" {
			return fmt.Errorf("a Vault provider cannot use a filesystem directory")
		}
		origin, err := url.Parse(c.Address)
		if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil || strings.ContainsAny(c.Address, "?#") {
			return fmt.Errorf("the Vault address must be an HTTPS origin")
		}
		if path := origin.EscapedPath(); path != "" && path != "/" {
			return fmt.Errorf("the Vault address cannot contain a path")
		}

		if !validKey(c.Mount) || strings.ContainsAny(c.Mount, "?#") {
			return fmt.Errorf("a relative Vault KV v2 mount is required")
		}
		if c.TokenFile == "" {
			return fmt.Errorf("a Vault tokenFile is required")
		}
		if c.RequestTimeout < 0 {
			return fmt.Errorf("the Vault requestTimeout cannot be negative")
		}
	default:
		return fmt.Errorf("unsupported provider type, expected filesystem or vault")
	}
	return nil
}

func validKey(key string) bool {
	return key != "." && fs.ValidPath(key) && !strings.ContainsRune(key, '\x00')
}

func (c Config) cacheTTL() time.Duration {
	if c.CacheTTL == nil {
		return defaultCacheTTL
	}
	return *c.CacheTTL
}

func (c Config) requestTimeout() time.Duration {
	if c.RequestTimeout == 0 {
		return defaultRequestTimeout
	}
	return c.RequestTimeout
}
