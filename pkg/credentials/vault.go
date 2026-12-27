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
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"os"
	"path"
	"time"
	"unicode/utf8"

	vaultapi "github.com/openbao/openbao/api/v2"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	maxTokenBytes        = 16 << 10
	transitKeyBytes      = 32
	maxTransitCiphertext = 4096
	transitMetadata      = "keys"
	transitGenerate      = "datakey/plaintext"
	transitDecrypt       = "decrypt"
)

type transitKeyType string

const (
	transitAES128GCM96      transitKeyType = "aes128-gcm96"
	transitAES256GCM96      transitKeyType = "aes256-gcm96"
	transitChaCha20Poly1305 transitKeyType = "chacha20-poly1305"
)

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

func (r *vaultReader) do(ctx context.Context, request func(*vaultapi.Client) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := readVaultFile(r.tokenFile, maxTokenBytes)
	token := bytes.TrimSpace(raw)
	if err != nil || len(token) == 0 {
		return fmt.Errorf("%w: unable to read the Vault token", dom.ErrCredentialsUnavailable)
	}

	// WithResponseCallbacks gives this read an independent token while sharing
	// the SDK transport. Limit the body before the SDK buffers it, including errors.
	var status int
	client := r.client.WithResponseCallbacks(func(response *vaultapi.Response) {
		status = response.StatusCode
		response.Body = http.MaxBytesReader(nil, response.Body, maxDocumentBytes)
	})
	client.SetToken(string(token))

	err = request(client)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// The SDK accepts some redirects and 404 bodies as secret responses.
	// Its errors can include the key and response body. Report only the status.
	if status != 0 && status != http.StatusOK {
		return fmt.Errorf("%w: Vault returned HTTP %d", dom.ErrCredentialsUnavailable, status)
	}
	if err != nil || status == 0 {
		return fmt.Errorf("%w: Vault request failed", dom.ErrCredentialsUnavailable)
	}
	return nil
}

func (r *vaultReader) read(ctx context.Context, key string) (document, error) {
	var secret *vaultapi.KVSecret
	err := r.do(ctx, func(client *vaultapi.Client) error {
		var err error
		secret, err = client.KVv2(r.mount).Get(ctx, key)
		return err
	})
	if err != nil {
		return nil, err
	}
	if secret == nil || secret.Data == nil {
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

// TransitKey uses the provider's TLS client and reads its current token on each operation.
type TransitKey struct {
	reader   *vaultReader
	mountURL string
	name     string
}

// Mount identifies the key's Vault origin and mount across Workers.
func (k *TransitKey) Mount() string {
	return k.mountURL
}

type TransitOperations struct {
	Generate bool
	Unwrap   bool
}

type transitRequest struct {
	Ciphertext string `json:"ciphertext,omitzero"`
	Bits       int    `json:"bits,omitzero"`
}

type transitResponse[T any] struct {
	Data T `json:"data"`
}

type transitKeyMetadata struct {
	Derived            *bool          `json:"derived"`
	Name               string         `json:"name"`
	Type               transitKeyType `json:"type"`
	SupportsEncryption bool           `json:"supports_encryption"`
	SupportsDecryption bool           `json:"supports_decryption"`
}

type transitPlaintext struct {
	Plaintext string `json:"plaintext"`
}

type transitGeneratedKey struct {
	transitPlaintext
	Ciphertext string `json:"ciphertext"`
	KeyVersion int    `json:"key_version"`
}

type transitKeyData[T any] struct {
	key T
}

// Vault adds metadata to the envelope. Only data must match the requested operation.
func (d *transitKeyData[T]) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	return json.UnmarshalDecode(dec, &d.key, json.RejectUnknownMembers(true))
}

// Validate checks key metadata at replication creation. Task tokens only
// need permission for the operations performed on each object.
func (k *TransitKey) Validate(ctx context.Context, required TransitOperations) error {
	var reply transitResponse[transitKeyMetadata]
	err := k.reader.do(ctx, func(client *vaultapi.Client) error {
		// ReadWithContext also accepts an unwrapped object as Secret.Data.
		// Transit metadata must come from the key response's data field.
		resp, err := client.Logical().ReadRawWithContext(ctx, path.Join(k.reader.mount, transitMetadata, k.name))
		if resp != nil {
			defer resp.Body.Close()
		}
		if err != nil {
			return err
		}

		return json.UnmarshalRead(resp.Body, &reply)
	})
	if err != nil {
		return fmt.Errorf("unable to read Transit key metadata: %w", err)
	}

	metadata := reply.Data
	if metadata.Name != k.name || metadata.Type == "" || metadata.Derived == nil {
		return fmt.Errorf("%w: invalid Transit key metadata", dom.ErrCredentialsUnavailable)
	}

	if *metadata.Derived {
		return fmt.Errorf("%w: derived Transit keys are unsupported", dom.ErrInvalidArg)
	}
	switch metadata.Type {
	case transitAES128GCM96, transitAES256GCM96, transitChaCha20Poly1305:
	default:
		return fmt.Errorf("%w: unsupported Transit key type", dom.ErrInvalidArg)
	}

	if required.Unwrap && !metadata.SupportsDecryption {
		return fmt.Errorf("%w: Transit key does not support decryption", dom.ErrInvalidArg)
	}
	if required.Generate && !metadata.SupportsEncryption {
		return fmt.Errorf("%w: Transit key does not support encryption", dom.ErrInvalidArg)
	}
	return nil
}

func (k *TransitKey) Generate(ctx context.Context) ([]byte, string, error) {
	input := transitRequest{Bits: transitKeyBytes * 8}
	key, err := requestTransitKey[transitGeneratedKey](ctx, k, transitGenerate, input)
	if err != nil {
		return nil, "", err
	}
	if key.Ciphertext == "" || len(key.Ciphertext) > maxTransitCiphertext {
		return nil, "", fmt.Errorf("%w: missing or invalid wrapped data key", dom.ErrCredentialsUnavailable)
	}

	raw, err := key.decode()
	if err != nil {
		return nil, "", err
	}
	return raw, key.Ciphertext, nil
}

func (k *TransitKey) Unwrap(ctx context.Context, wrapped string) ([]byte, error) {
	// The SDK's SetJSONBody replaces invalid UTF-8 in a stored wrapped key.
	if !utf8.ValidString(wrapped) {
		return nil, fmt.Errorf("%w: invalid Transit request", dom.ErrInvalidArg)
	}

	input := transitRequest{Ciphertext: wrapped}
	key, err := requestTransitKey[transitPlaintext](ctx, k, transitDecrypt, input)
	if err != nil {
		return nil, err
	}
	return key.decode()
}

func (p transitPlaintext) decode() ([]byte, error) {
	raw, err := base64.StdEncoding.Strict().DecodeString(p.Plaintext)
	if err != nil || len(raw) != transitKeyBytes {
		return nil, fmt.Errorf("%w: invalid Transit data key", dom.ErrCredentialsUnavailable)
	}
	return raw, nil
}

func requestTransitKey[T transitGeneratedKey | transitPlaintext](
	ctx context.Context,
	k *TransitKey,
	operation string,
	input transitRequest,
) (T, error) {
	var result transitResponse[transitKeyData[T]]
	err := k.reader.do(ctx, func(client *vaultapi.Client) error {
		// The SDK's logical write also accepts fields outside the data envelope.
		req := client.NewRequest(http.MethodPut, path.Join("/v1", k.reader.mount, operation, k.name))
		if err := req.SetJSONBody(input); err != nil {
			return err
		}

		resp, err := client.RawRequestWithContext(ctx, req)
		if resp != nil {
			defer resp.Body.Close()
		}
		if err != nil {
			return err
		}
		return json.UnmarshalRead(resp.Body, &result)
	})
	return result.Data.key, err
}
