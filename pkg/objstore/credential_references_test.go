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
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	referenceS3       = "primary"
	referenceSwift    = "archive"
	referenceAlias    = "operator"
	dynamicAlias      = "new:operator"
	mountedSecrets    = "mounted"
	credentialsMode   = 0o600
	referenceDocument = "operator"
	referenceAccessID = "${mounted:/operator:id}"
	referenceSecret   = "${mounted:operator:keys.secret}"
	referenceContents = `{"id":"id-from-file","keys":{"secret":"secret-from-file"},"domain":"project.example","tenant":"system"}`
	referencePassword = "synthetic-master-password"
	slowPoll          = time.Hour
)

func localProviders(directory string) credentials.Providers {
	return credentials.Providers{
		mountedSecrets: {
			Type:      credentials.Filesystem,
			Directory: directory,
			CacheTTL:  new(time.Duration),
		},
	}
}

func referenceStorageConfig() *Config {
	return &Config{
		Main: referenceS3,
		Storages: map[string]Storage{
			referenceS3: {
				CommonConfig: CommonConfig{Type: dom.S3},
				S3: &s3.Storage{
					StorageAddress: s3.StorageAddress{
						Provider: s3.ProviderOther,
						Address:  "http://storage.example.org",
					},
					Credentials: map[string]s3.CredentialsV4{
						referenceAlias: {
							AccessKeyID:     referenceAccessID,
							SecretAccessKey: referenceSecret,
						},
					},
				},
			},
			referenceSwift: {
				CommonConfig: CommonConfig{Type: dom.Swift},
				Swift: &swift.Storage{
					StorageAddress: swift.StorageAddress{
						StorageEndpointName: "swift",
						AuthURL:             "https://identity.example.org/v3",
					},
					Credentials: map[string]swift.Credentials{
						referenceAlias: {
							Username:   referenceAccessID,
							Password:   referenceSecret,
							DomainName: "${mounted:operator:domain}",
							TenantName: "${mounted:operator:tenant}",
						},
					},
				},
			},
		},
	}
}

func TestStaticCredentialReferences(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	config := referenceStorageConfig()
	r.NoError(config.Validate())

	t.Log("Registering aliases and listing the deployment without reading a secret")
	svc, err := NewCredsSvcWithProviders(ctx, config, nil, localProviders(directory))
	r.NoError(err)
	for _, storage := range []string{
		referenceS3,
		referenceSwift,
	} {
		r.NoError(svc.HasUser(storage, referenceAlias))
		r.Equal([]string{referenceAlias}, svc.ListUsers(storage))
		r.Equal([]CredentialInfo{{
			Alias:        referenceAlias,
			UsesProvider: true,
		}}, svc.ListCredentials(storage))
	}
	r.Equal([]string{referenceAlias}, svc.ListAllUsers())

	_, err = svc.GetS3Credentials(ctx, referenceS3, referenceAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), referenceAccessID)
	_, err = svc.GetSwiftCredentials(ctx, referenceSwift, referenceAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("Resolving all six fields from one arbitrarily named document")
	filename := filepath.Join(directory, referenceDocument)
	r.NoError(os.WriteFile(filename, []byte(referenceContents), credentialsMode))
	s3Pair, err := svc.GetS3Credentials(ctx, referenceS3, referenceAlias)
	r.NoError(err)
	r.Equal(s3.CredentialsV4{
		AccessKeyID:     "id-from-file",
		SecretAccessKey: "secret-from-file",
	}, s3Pair)

	swiftPair, err := svc.GetSwiftCredentials(ctx, referenceSwift, referenceAlias)
	r.NoError(err)
	r.Equal(swift.Credentials{
		Username:   s3Pair.AccessKeyID,
		Password:   s3Pair.SecretAccessKey,
		DomainName: "project.example",
		TenantName: "system",
	}, swiftPair)

	r.Equal(referenceSecret, config.Storages[referenceS3].S3.Credentials[referenceAlias].SecretAccessKey)
}

func TestSwiftCredentialSnapshot(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	config := referenceStorageConfig()
	config.DynamicCredentials = redisTestConfig(false).DynamicCredentials

	service, err := NewCredsSvcWithProviders(ctx, config, testutil.SetupRedis(t), localProviders(t.TempDir()))
	r.NoError(err)

	t.Log("Capturing a Swift login at the start of client initialization")
	initial := swift.Credentials{
		Username:   "original-user",
		Password:   "original-password",
		DomainName: "project.example",
		TenantName: "original-tenant",
	}
	r.NoError(service.SetSwiftCredentials(ctx, referenceSwift, dynamicAlias, initial))
	startup := service.Snapshot()

	t.Log("Replacing the password with a reference after the initial revision")
	replacement := initial
	replacement.Password = referenceSecret
	r.NoError(service.SetSwiftCredentials(ctx, referenceSwift, dynamicAlias, replacement))

	info := CredentialInfo{
		Alias:     dynamicAlias,
		AccessKey: initial.Username,
	}
	r.Contains(startup.ListCredentials(referenceSwift), info)
	pair, err := startup.GetSwiftCredentials(ctx, referenceSwift, dynamicAlias)
	r.NoError(err)
	r.Equal(initial, pair)

	t.Log("The next Swift acquisition sees the current reference and cannot use the old password")
	info.UsesProvider = true
	r.Contains(service.ListCredentials(referenceSwift), info)
	_, err = service.GetSwiftCredentials(ctx, referenceSwift, dynamicAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestRedisCredentialReferences(t *testing.T) {
	for _, encrypted := range []bool{
		true,
		false,
	} {
		name := "plaintext"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			directory := t.TempDir()

			config := referenceStorageConfig()
			config.DynamicCredentials = DynamicCredentialsConfig{
				Enabled:           true,
				DisableEncryption: !encrypted,
				MasterPassword:    referencePassword,
				PollInterval:      slowPoll,
			}

			client := testutil.SetupRedis(t)
			profiles := localProviders(directory)
			writer, err := NewCredsSvcWithProviders(ctx, config, client, profiles)
			r.NoError(err)

			t.Log("Saving a reference before the operator supplies the document")
			pair := s3.CredentialsV4{
				AccessKeyID:     `\${unknown:key}`,
				SecretAccessKey: referenceSecret,
			}
			r.NoError(writer.SetS3Credentials(ctx, referenceS3, dynamicAlias, pair))

			raw, err := client.HGet(ctx, redisHashKey, credsToRedisField(dom.S3, referenceS3, dynamicAlias)).Result()
			r.NoError(err)
			if encrypted {
				r.NotContains(raw, referenceSecret)
			} else {
				var stored s3.CredentialsV4
				r.NoError(json.Unmarshal([]byte(raw), &stored))
				r.Equal(pair, stored)
			}

			swiftPair := swift.Credentials{
				Username:   "fixed-user",
				Password:   referenceSecret,
				DomainName: "${mounted:operator:domain}",
				TenantName: "project",
			}
			r.NoError(writer.SetSwiftCredentials(ctx, referenceSwift, dynamicAlias, swiftPair))
			_, err = writer.GetS3Credentials(ctx, referenceS3, dynamicAlias)
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)

			t.Log("Restarting another replica with the same Redis data and its own provider cache")
			reader, err := NewCredsSvcWithProviders(ctx, config, client, profiles)
			r.NoError(err)
			file := filepath.Join(directory, referenceDocument)
			r.NoError(os.WriteFile(file, []byte(referenceContents), credentialsMode))

			actual, err := reader.GetS3Credentials(ctx, referenceS3, dynamicAlias)
			r.NoError(err)
			r.Equal("${unknown:key}", actual.AccessKeyID)
			r.Equal("secret-from-file", actual.SecretAccessKey)

			actualSwift, err := reader.GetSwiftCredentials(ctx, referenceSwift, dynamicAlias)
			r.NoError(err)
			r.Equal(swiftPair.Username, actualSwift.Username)
			r.Equal(actual.SecretAccessKey, actualSwift.Password)
			r.Equal("project.example", actualSwift.DomainName)
			r.Equal(swiftPair.TenantName, actualSwift.TenantName)

			t.Log("Rejecting an unknown profile without changing a previously usable alias")
			pair.SecretAccessKey = "${missing:private-doc}"
			err = writer.SetS3Credentials(ctx, referenceS3, dynamicAlias, pair)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.NotContains(err.Error(), "private-doc")
			unchanged, err := writer.GetS3Credentials(ctx, referenceS3, dynamicAlias)
			r.NoError(err)
			r.Equal(actual, unchanged)
		})
	}
}
