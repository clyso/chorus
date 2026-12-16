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

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

// ValidateReferences checks configured credentials without requiring a live provider.
func ValidateReferences(conf *Config, providers credentials.Providers) error {
	for name, storage := range conf.Storages {
		switch storage.Type {
		case dom.S3:
			if err := ValidateS3References(storage.S3.Credentials, providers); err != nil {
				return fmt.Errorf("invalid credentials for storage %q: %w", name, err)
			}
		case dom.Swift:
			for user, pair := range storage.Swift.Credentials {
				if err := validateSwiftFields(providers, pair); err != nil {
					return fmt.Errorf("%w: invalid Swift credentials for storage %q user %q: %w", dom.ErrInvalidStorageConfig, name, user, err)
				}
			}
		}
	}
	return nil
}

// ValidateS3References applies to both storage keys and custom Proxy signing keys.
func ValidateS3References(pairs map[string]s3.CredentialsV4, providers credentials.Providers) error {
	for user, pair := range pairs {
		if err := providers.ValidateFields(pair.AccessKeyID, pair.SecretAccessKey); err != nil {
			return fmt.Errorf("%w: invalid S3 credentials for user %q: %w", dom.ErrInvalidStorageConfig, user, err)
		}
	}
	return nil
}

func validateSwiftFields(providers credentials.Providers, pair swift.Credentials) error {
	return providers.ValidateFields(pair.Username, pair.Password, pair.DomainName, pair.TenantName)
}

// LiteralS3Credentials is for the Proxy credentials reply and standalone
// banner. Only a fully inline pair may include a signing key in that output.
func LiteralS3Credentials(pair s3.CredentialsV4) s3.CredentialsV4 {
	id, literal := credentials.Literal(pair.AccessKeyID)
	if !literal {
		return s3.CredentialsV4{}
	}
	secret, _ := credentials.Literal(pair.SecretAccessKey)
	return s3.CredentialsV4{
		AccessKeyID:     id,
		SecretAccessKey: secret,
	}
}

func resolveField(ctx context.Context, lookup *credentials.Lookup, raw string) (string, error) {
	value, err := lookup.Resolve(ctx, raw)
	if errors.Is(err, dom.ErrInvalidArg) {
		// Another replica can have a different set of providers. An unusable
		// Redis reference does not invalidate every alias in the hash.
		return "", fmt.Errorf("%w: invalid credential reference", dom.ErrCredentialsUnavailable)
	}
	return value, err
}

func resolveS3(ctx context.Context, lookup *credentials.Lookup, raw s3.CredentialsV4) (s3.CredentialsV4, error) {
	id, err := resolveField(ctx, lookup, raw.AccessKeyID)
	if err != nil {
		return s3.CredentialsV4{}, fmt.Errorf("unable to resolve S3 accessKeyID: %w", err)
	}

	secret, err := resolveField(ctx, lookup, raw.SecretAccessKey)
	if err != nil {
		return s3.CredentialsV4{}, fmt.Errorf("unable to resolve S3 secretAccessKey: %w", err)
	}
	return s3.CredentialsV4{
		AccessKeyID:     id,
		SecretAccessKey: secret,
	}, nil
}

func resolveSwift(ctx context.Context, lookup *credentials.Lookup, raw swift.Credentials) (swift.Credentials, error) {
	username, err := resolveField(ctx, lookup, raw.Username)
	if err != nil {
		return swift.Credentials{}, fmt.Errorf("unable to resolve Swift username: %w", err)
	}
	password, err := resolveField(ctx, lookup, raw.Password)
	if err != nil {
		return swift.Credentials{}, fmt.Errorf("unable to resolve Swift password: %w", err)
	}

	domain, err := resolveField(ctx, lookup, raw.DomainName)
	if err != nil {
		return swift.Credentials{}, fmt.Errorf("unable to resolve Swift domainName: %w", err)
	}
	tenant, err := resolveField(ctx, lookup, raw.TenantName)
	if err != nil {
		return swift.Credentials{}, fmt.Errorf("unable to resolve Swift tenantName: %w", err)
	}

	return swift.Credentials{
		Username:   username,
		Password:   password,
		DomainName: domain,
		TenantName: tenant,
	}, nil
}
