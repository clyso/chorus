/*
 * Copyright © 2023 Clyso GmbH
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

package standalone

import (
	"fmt"
	"io"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
)

func PrintConfig(src ...config.Opt) error {
	return printConfig(os.Stdout, src...)
}

func printConfig(out io.Writer, src ...config.Opt) error {
	conf, err := GetConfig(src...)
	if err != nil {
		// Parser and type errors can both quote secret values.
		return fmt.Errorf("%w: cannot load configuration, check YAML and CFG_ overrides", dom.ErrInvalidStorageConfig)
	}

	redactSecrets(conf)
	data, err := yaml.Marshal(conf)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(data))
	return err
}

// The command owns this configuration. Other callers marshal live settings
// with credentials to start embedded services.
func redactSecrets(conf *Config) {
	conf.CredentialProviders = nil
	if redis := conf.Redis; redis != nil {
		redis.User = ""
		redis.Password = ""
		redis.Sentinel.User = ""
		redis.Sentinel.Password = ""

		// YAML includes the legacy address even when GetAddresses ignores it.
		redactEndpoint(&redis.Address)
		for i := range redis.Addresses {
			redactEndpoint(&redis.Addresses[i])
		}
	}

	if conf.Trace != nil {
		redactEndpoint(&conf.Trace.Endpoint)
	}
	if conf.Api != nil {
		redactEndpoint(&conf.Api.Webhook.BaseURL)
	}

	conf.Storage.DynamicCredentials.MasterPassword = ""
	for _, storage := range conf.Storage.S3Storages() {
		redactEndpoint(&storage.Address)
		redactCredentials(storage.Credentials)
	}
	for _, storage := range conf.Storage.SwiftStorages() {
		redactEndpoint(&storage.AuthURL)
		redactCredentials(storage.Credentials)
	}

	proxy := &conf.Proxy
	redactEndpoint(&proxy.Address)
	if proxy.Auth != nil {
		redactCredentials(proxy.Auth.Custom)
	}
	if proxy.Cors != nil {
		for i := range proxy.Cors.Whitelist {
			redactEndpoint(&proxy.Cors.Whitelist[i])
		}
	}

	proxy.Storage.DynamicCredentials.MasterPassword = ""
	for _, storage := range proxy.Storage.S3Storages() {
		redactEndpoint(&storage.Address)
		redactCredentials(storage.Credentials)
	}
	for _, storage := range proxy.Storage.SwiftStorages() {
		redactEndpoint(&storage.StorageURL)
	}
}

// Keep the names referenced by policies and credential aliases.
func redactCredentials[T any](credentials map[string]T) {
	var empty T
	for name := range credentials {
		credentials[name] = empty
	}
}

// An endpoint can contain user info, a signed query or a token in a fragment.
func redactEndpoint(endpoint *string) {
	if strings.ContainsAny(*endpoint, "@?#") {
		*endpoint = ""
	}
}
