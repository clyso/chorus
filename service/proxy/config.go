/*
 * Copyright © 2024 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package proxy

import (
	"embed"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/proxy/auth"
	"github.com/clyso/chorus/service/proxy/cors"
	"github.com/clyso/chorus/service/proxy/router"
)

//go:embed config.yaml
var configFile embed.FS

func defaultConfig() fs.File {
	defaultFile, err := configFile.Open("config.yaml")
	if err != nil {
		panic(err)
	}
	return defaultFile
}

type Storages = objstore.StoragesConfig[*S3Storage, *router.SwiftStorage]
type Storage = objstore.GenericStorage[*S3Storage, *router.SwiftStorage]

type S3Storage struct {
	s3.Storage        `yaml:",inline" mapstructure:",squash"`
	CredentialAliases map[string][]string `yaml:"credentialAliases,omitempty"`
}

// UserList returns policy owners, including owners that have no signing key of their own.
func (s *S3Storage) UserList() []string {
	users := make(map[string]struct{}, len(s.Credentials))
	for name := range s.Credentials {
		users[name] = struct{}{}
	}

	for owner, members := range s.CredentialAliases {
		for _, name := range members {
			delete(users, name)
		}
		users[owner] = struct{}{}
	}
	return slices.Collect(maps.Keys(users))
}

func (s *S3Storage) HasUser(user string) bool {
	return slices.Contains(s.UserList(), user)
}

func (s *S3Storage) credentialOwners(dynamic bool) (map[string]string, error) {
	for name := range s.Credentials {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%w: S3 credential name cannot be empty", dom.ErrInvalidStorageConfig)
		}
	}

	owners := make(map[string]string)
	for owner, members := range s.CredentialAliases {
		if !objstore.ValidProxyOwner(owner) {
			return nil, fmt.Errorf("%w: credentialAliases owner must be nonempty and cannot contain a colon", dom.ErrInvalidStorageConfig)
		}
		if len(members) == 0 {
			return nil, fmt.Errorf("%w: credentialAliases for %q has no members", dom.ErrInvalidStorageConfig, owner)
		}

		for _, name := range members {
			if strings.TrimSpace(name) == "" {
				return nil, fmt.Errorf("%w: credentialAliases for %q contains an empty name", dom.ErrInvalidStorageConfig, owner)
			}
			if !dynamic && !s.Storage.HasUser(name) {
				return nil, fmt.Errorf("%w: credentialAliases references unknown credential %q", dom.ErrInvalidStorageConfig, name)
			}
			if _, found := owners[name]; found {
				return nil, fmt.Errorf("%w: credentialAliases repeats credential %q", dom.ErrInvalidStorageConfig, name)
			}
			if _, group := s.CredentialAliases[name]; group && name != owner {
				return nil, fmt.Errorf("%w: credentialAliases assigns owner %q to %q", dom.ErrInvalidStorageConfig, name, owner)
			}

			owners[name] = owner
		}
	}
	return owners, nil
}

type Config struct {
	config.Common `yaml:",inline,omitempty" mapstructure:",squash"`

	Storage Storages     `yaml:"storage,omitempty"`
	Auth    *auth.Config `yaml:"auth,omitempty"`
	Port    int          `yaml:"port"`
	Address string       `yaml:"address"`
	Cors    *cors.Config `yaml:"cors"`
}

func (c *Config) Validate() error {
	if err := c.Common.Validate(); err != nil {
		return err
	}
	if c.Storage.DisableProxy {
		return fmt.Errorf("%w: proxy cannot run with storage.disableProxy enabled", dom.ErrInvalidStorageConfig)
	}
	if err := c.Storage.Validate(); err != nil {
		return err
	}
	if err := ValidateAuth(c.Storage, c.Auth); err != nil {
		return err
	}

	for name, storage := range c.Storage.S3Storages() {
		if _, err := storage.credentialOwners(c.Storage.DynamicCredentials.Enabled); err != nil {
			return fmt.Errorf("invalid credentials for storage %q: %w", name, err)
		}
		if err := objstore.ValidateS3References(storage.Credentials, c.CredentialProviders); err != nil {
			return fmt.Errorf("invalid credentials for storage %q: %w", name, err)
		}
	}
	if c.Auth != nil {
		return objstore.ValidateS3References(c.Auth.Custom, c.CredentialProviders)
	}
	return nil
}

func ValidateAuth(storage Storages, auth *auth.Config) error {
	if len(storage.S3Storages()) == 0 {
		return nil
	}
	// S3 storages set: validate auth config
	if auth == nil {
		return fmt.Errorf("proxy config: empty Auth config")
	}
	if auth.UseStorage != "" {
		if storage.Storages[auth.UseStorage].S3 == nil {
			return fmt.Errorf("%w: auth.useStorage must name an S3 storage", dom.ErrInvalidStorageConfig)
		}
	}

	main := storage.GetMain().S3
	for user, pair := range auth.Custom {
		if main == nil || !main.Storage.HasUser(user) {
			return fmt.Errorf("%w: auth.custom references unknown credential %q on main", dom.ErrInvalidStorageConfig, user)
		}
		if err := pair.Validate(); err != nil {
			return fmt.Errorf("invalid custom Proxy credentials for user %q: %w", user, err)
		}
	}
	if auth.UseStorage == "" && len(auth.Custom) == 0 {
		return fmt.Errorf("proxy config: auth credentials enabled but not set")
	}
	return nil
}

func GetConfig(src ...config.Opt) (*Config, error) {
	dc := defaultConfig()
	var conf Config
	cfgSource := make([]config.Opt, 0, 1+len(src))
	cfgSource = append(cfgSource, config.Reader(dc, "proxy_default_cfg"))
	cfgSource = append(cfgSource, src...)
	err := config.Get(&conf, cfgSource...)
	_ = dc.Close()
	if err != nil {
		return nil, err
	}
	return &conf, err
}

func ProxyToCredsConf(in Storages) (objstore.ProxyConfig, error) {
	res := objstore.ProxyConfig{
		Config: objstore.Config{
			Storages:           map[string]objstore.Storage{},
			Main:               in.Main,
			DynamicCredentials: in.DynamicCredentials,
		},
		Owners: make(map[string]map[string]string),
	}

	for name, val := range in.Storages {
		switch val.Type {
		case dom.S3:
			owners, err := val.S3.credentialOwners(in.DynamicCredentials.Enabled)
			if err != nil {
				return objstore.ProxyConfig{}, fmt.Errorf("invalid credentials for storage %q: %w", name, err)
			}

			res.Owners[name] = owners
			res.Storages[name] = objstore.Storage{
				S3:           &val.S3.Storage,
				CommonConfig: val.CommonConfig,
			}
		case dom.Swift:
			// Swift Proxy settings contain no credentials.
		default:
			return objstore.ProxyConfig{}, fmt.Errorf("unsupported storage type %q for storage %q", val.Type, name)
		}
	}
	return res, nil
}
