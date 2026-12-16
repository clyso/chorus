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

package credentials

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	vaultapi "github.com/openbao/openbao/api/v2"

	"github.com/clyso/chorus/pkg/dom"
)

const maxTokenBytes = 16 << 10

type vaultReader struct {
	client    *vaultapi.Client
	mount     string
	tokenFile string
}

type vaultDocument struct {
	secret *vaultapi.KVSecret
}

func newVaultReader(config Config) (*vaultReader, error) {
	// NewConfig isolates each provider from BAO_* and VAULT_* shell settings.
	sdk := vaultapi.NewConfig()
	if sdk.Error != nil {
		return nil, fmt.Errorf("%w: unable to configure the Vault SDK", dom.ErrInvalidStorageConfig)
	}
	sdk.Address = config.Address
	sdk.MaxRetries = 0
	sdk.DisableRedirects = true
	sdk.Timeout = config.requestTimeout()
	sdk.HttpClient.Timeout = sdk.Timeout

	if config.CAFile != "" {
		ca, err := readVaultFile(config.CAFile, maxDocumentBytes)
		if err != nil {
			return nil, fmt.Errorf("%w: unable to read the Vault CA file", dom.ErrInvalidStorageConfig)
		}
		if err := sdk.ConfigureTLS(&vaultapi.TLSConfig{CACertBytes: ca}); err != nil {
			return nil, fmt.Errorf("%w: unable to configure the Vault CA", dom.ErrInvalidStorageConfig)
		}
	}

	transport, ok := sdk.HttpClient.Transport.(*http.Transport)
	if !ok {
		return nil, fmt.Errorf("%w: unexpected Vault SDK transport", dom.ErrInvalidStorageConfig)
	}
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: sdk.Timeout}).DialContext
	transport.TLSHandshakeTimeout = sdk.Timeout

	client, err := vaultapi.NewClient(sdk)
	if err != nil {
		return nil, fmt.Errorf("%w: unable to create the Vault SDK client", dom.ErrInvalidStorageConfig)
	}
	return &vaultReader{
		client:    client,
		mount:     config.Mount,
		tokenFile: config.TokenFile,
	}, nil
}

func readVaultFile(name string, limit int64) ([]byte, error) {
	file, err := os.OpenFile(name, readOnlyFlags, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readRegularFile(file, limit)
}

func (r *vaultReader) read(ctx context.Context, key string) (document, error) {
	raw, err := readVaultFile(r.tokenFile, maxTokenBytes)
	token := bytes.TrimSpace(raw)
	if err != nil || len(token) == 0 {
		return nil, fmt.Errorf("%w: unable to read the Vault token", dom.ErrCredentialsUnavailable)
	}

	// WithResponseCallbacks gives this read an independent token while sharing
	// the SDK transport. Limit the body before the SDK buffers it, including errors.
	var status int
	client := r.client.WithResponseCallbacks(func(response *vaultapi.Response) {
		status = response.StatusCode
		response.Body = http.MaxBytesReader(nil, response.Body, maxDocumentBytes)
	})
	client.SetToken(string(token))

	secret, err := client.KVv2(r.mount).Get(ctx, key)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	// The SDK accepts some redirects and 404 bodies as secret responses.
	// Its errors can include the key and response body. Report only the status.
	if status != 0 && status != http.StatusOK {
		return nil, fmt.Errorf("%w: Vault KV v2 read returned HTTP %d", dom.ErrCredentialsUnavailable, status)
	}
	if err != nil || secret == nil || secret.Data == nil {
		return nil, fmt.Errorf("%w: unable to read a current Vault KV v2 secret", dom.ErrCredentialsUnavailable)
	}

	metadata := secret.VersionMetadata
	if metadata != nil && (metadata.Destroyed || !metadata.DeletionTime.IsZero() && !metadata.DeletionTime.After(time.Now())) {
		return nil, fmt.Errorf("%w: the requested Vault version was deleted", dom.ErrCredentialsUnavailable)
	}
	return vaultDocument{secret: secret}, nil
}

func (d vaultDocument) validUntil() time.Time {
	if d.secret.VersionMetadata == nil {
		return time.Time{}
	}
	return d.secret.VersionMetadata.DeletionTime
}

func (d vaultDocument) value(fields []string) (string, error) {
	// KVSecret.Data and its nested objects have operator-defined keys and types.
	object := d.secret.Data
	for index, field := range fields {
		value, ok := object[field]
		if !ok {
			return "", fmt.Errorf("%w: the requested Vault field is missing", dom.ErrCredentialsUnavailable)
		}
		if index == len(fields)-1 {
			text, ok := value.(string)
			if !ok || text == "" {
				return "", fmt.Errorf("%w: the requested Vault field must contain a nonempty string", dom.ErrCredentialsUnavailable)
			}
			return text, nil
		}

		object, ok = value.(map[string]any)
		if !ok {
			return "", fmt.Errorf("%w: expected a nested Vault object", dom.ErrCredentialsUnavailable)
		}
	}
	return "", fmt.Errorf("%w: a Vault reference requires a field", dom.ErrCredentialsUnavailable)
}
