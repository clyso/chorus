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

package vault

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	vaultapi "github.com/openbao/openbao/api/v2"
)

const (
	// Limit the amount read from files and untrusted responses, including decompressed bodies.
	maxTokenBytes    = 16 << 10
	maxCAFileBytes   = 1 << 20
	maxResponseBytes = 1 << 20
	// A GET includes revision metadata and server fields missing from the
	// POST. Reserve 64 KiB of the response budget for that envelope.
	maxWriteBytes = maxResponseBytes - (64 << 10)

	lastServerErrorStatus = 599
	vaultAPIVersion       = "/v1"
	methodList            = "LIST"
	casMismatch           = "check-and-set parameter did not match the current version"
)

var (
	// ErrTemporary allows the caller to retain a still-fresh snapshot.
	ErrTemporary = errors.New("temporary Vault failure")
	// ErrMissing marks a missing KV record or list prefix.
	ErrMissing = errors.New("missing Vault KV location")
	// ErrDenied marks a request rejected by Vault authentication or authorization.
	ErrDenied = errors.New("access denied by Vault")
	// ErrConflict marks a confirmed check-and-set version mismatch.
	ErrConflict = errors.New("conflicting Vault KV version")

	// ErrInvalidWrite means no request was sent.
	ErrInvalidWrite = errors.New("invalid Vault KV write")

	errAddress  = errors.New("expected an HTTPS origin for Vault address")
	errLocation = errors.New("invalid Vault KV mount or path")
	errToken    = errors.New("invalid or unreadable Vault token file")
	errResponse = errors.New("invalid Vault KV response")
	errRejected = errors.New("rejected Vault KV request")
	errFile     = errors.New("expected a readable regular file within the size limit")
)

// KVClient uses one OpenBao SDK client per profile for both Vault and OpenBao.
// Each operation reads the current token without changing the shared client.
type KVClient struct {
	client    *vaultapi.Client
	tokenFile string
}

func ValidateKVAddress(address string) error {
	origin, err := url.Parse(address)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil {
		return errAddress
	}

	path := origin.EscapedPath()
	if (path != "" && path != "/") || strings.ContainsAny(address, "?#") {
		return errAddress
	}

	return nil
}

func NewKVClient(address, caFile, tokenFile string, requestTimeout time.Duration) (*KVClient, error) {
	if err := ValidateKVAddress(address); err != nil {
		return nil, err
	}
	if tokenFile == "" {
		return nil, errToken
	}
	if requestTimeout <= 0 {
		return nil, errors.New("expected a positive Vault request timeout")
	}

	// NewConfig isolates each profile from BAO_* and VAULT_* shell settings.
	config := vaultapi.NewConfig()
	if config.Error != nil {
		return nil, errors.New("unable to configure the Vault SDK")
	}
	config.Address = address

	if caFile != "" {
		pem, err := readRegularFile(caFile, maxCAFileBytes)
		if err != nil || len(pem) == 0 {
			return nil, errors.New("invalid or unreadable Vault CA file")
		}

		if err := config.ConfigureTLS(&vaultapi.TLSConfig{CACertBytes: pem}); err != nil {
			return nil, errors.New("invalid or unreadable Vault CA file")
		}
	}

	transport, ok := config.HttpClient.Transport.(*http.Transport)
	if !ok {
		return nil, errors.New("expected the Vault SDK's HTTP transport")
	}
	transport.Proxy = nil
	// A pooled TCP dial may outlive the request that triggered it.
	transport.DialContext = (&net.Dialer{Timeout: requestTimeout}).DialContext
	transport.TLSHandshakeTimeout = requestTimeout

	return newKVClient(config, tokenFile, requestTimeout)
}

func newKVClient(config *vaultapi.Config, tokenFile string, requestTimeout time.Duration) (*KVClient, error) {
	// The HTTP timeout also covers response reads through Logical.ReadRawWithContext.
	// Retrying a POST after a lost reply would disguise a successful write as a conflict.
	config.HttpClient.Timeout = requestTimeout
	config.Timeout = 0
	config.MaxRetries = 0
	config.CheckRetry = neverRetry
	config.DisableRedirects = true
	config.HttpClient.Transport = rejectRedirects{RoundTripper: config.HttpClient.Transport}

	client, err := vaultapi.NewClient(config)
	if err != nil {
		return nil, errors.New("unable to create the Vault SDK client")
	}

	return &KVClient{
		client:    client.WithResponseCallbacks(limitResponse),
		tokenFile: tokenFile,
	}, nil
}

// The SDK checks its retry policy even with zero retries. Its default policy
// can replace a complete write acknowledgement with a concurrent cancellation.
func neverRetry(context.Context, *http.Response, error) (bool, error) {
	return false, nil
}

// Go parses Location before CheckRedirect. A malformed header would hide
// the status and turn a rejected redirect into a retryable network error.
type rejectRedirects struct {
	http.RoundTripper
}

func (t rejectRedirects) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(req)
	if err == nil && resp.StatusCode >= http.StatusMultipleChoices && resp.StatusCode < http.StatusBadRequest {
		resp.Header.Del("Location")
	}
	return resp, err
}

func limitResponse(resp *vaultapi.Response) {
	// The SDK buffers error bodies before returning them to the caller.
	resp.Body = http.MaxBytesReader(nil, resp.Body, maxResponseBytes)
}

func (r *KVClient) clientFor(mount, key string) (*vaultapi.Client, error) {
	if !ValidKVSegment(mount) || !ValidKVPath(key) {
		return nil, errLocation
	}

	token, err := readToken(r.tokenFile)
	if err != nil {
		return nil, err
	}

	// WithRequestCallbacks makes a shallow copy. Set the current token on
	// that copy so concurrent operations never change each other's identity.
	client := r.client.WithRequestCallbacks(escapeKVPath)
	client.SetToken(token)
	return client, nil
}

// The SDK builds the path. Escape reserved characters inside each component
// so a semicolon or comma in an alias is sent as data, preserving separators.
func escapeKVPath(req *vaultapi.Request) {
	parts := strings.Split(req.URL.Path, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	req.URL.RawPath = strings.Join(parts, "/")
}

func readKVResponse(resp *vaultapi.Response, err error) ([]byte, error) {
	if resp == nil {
		return nil, ErrTemporary
	}
	defer resp.Body.Close()

	method := resp.Request.Method
	status := resp.StatusCode

	switch status {
	case http.StatusOK:
		return readKVBody(resp, err)
	case http.StatusUnauthorized, http.StatusForbidden:
		return nil, fmt.Errorf("%w: HTTP %d", ErrDenied, status)
	case http.StatusNotFound:
		return readMissingKVResponse(method, resp, err)
	case http.StatusBadRequest:
		if method == http.MethodPost {
			body, err := readKVBody(resp, err)
			if err == nil && isCASMismatch(body) {
				return nil, fmt.Errorf("%w: HTTP %d", ErrConflict, status)
			}
		}
	}

	serverError := status >= http.StatusInternalServerError && status <= lastServerErrorStatus
	if status == http.StatusTooManyRequests || serverError {
		return nil, fmt.Errorf("%w: HTTP %d", ErrTemporary, status)
	}

	return nil, fmt.Errorf("%w: HTTP %d", errRejected, status)
}

// A truncated 404 cannot establish that a record or prefix was removed.
func readMissingKVResponse(method string, response *vaultapi.Response, requestErr error) ([]byte, error) {
	if method == http.MethodPost {
		return nil, fmt.Errorf("%w: HTTP %d", errRejected, http.StatusNotFound)
	}

	body, err := readKVBody(response, requestErr)
	if errors.Is(err, ErrTemporary) {
		return nil, fmt.Errorf("%w: HTTP %d", err, http.StatusNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: HTTP %d", errRejected, http.StatusNotFound)
	}

	// Read checks the record metadata for a deleted version.
	if method == http.MethodGet {
		return body, fmt.Errorf("%w: HTTP %d", ErrMissing, http.StatusNotFound)
	}

	// A missing prefix has no revision. A record tombstone cannot prove it empty.
	if method == methodList {
		if version, missing := missingKVVersion(body); missing && version == 0 {
			return nil, fmt.Errorf("%w: HTTP %d", ErrMissing, http.StatusNotFound)
		}
	}

	return nil, fmt.Errorf("%w: HTTP %d", errRejected, http.StatusNotFound)
}

func isCASMismatch(body []byte) bool {
	var reply kvErrorResponse
	if jsonv2.Unmarshal(body, &reply) != nil || reply.Extra.shadows("errors") {
		return false
	}

	return len(reply.Errors) == 1 && reply.Errors[0] == casMismatch
}

func readKVBody(response *vaultapi.Response, err error) ([]byte, error) {
	// ResponseError retains the entire body. Other SDK errors can mean a
	// transfer stopped while the SDK was buffering a 404 or a CAS failure.
	if _, rejected := errors.AsType[*vaultapi.ResponseError](err); err == nil || rejected {
		var body []byte
		body, err = io.ReadAll(response.Body)
		if err == nil {
			return body, nil
		}
	}

	_, oversized := errors.AsType[*http.MaxBytesError](err)
	_, corrupt := errors.AsType[flate.CorruptInputError](err)
	if oversized || corrupt || errors.Is(err, gzip.ErrHeader) || errors.Is(err, gzip.ErrChecksum) {
		return nil, errResponse
	}

	return nil, ErrTemporary
}

func readRegularFile(path string, limit int64) ([]byte, error) {
	// Opening a FIFO for reading could otherwise wait indefinitely for a writer.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errFile
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errFile
	}

	// The file can grow after Stat. Read one extra byte to detect that case.
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, errFile
	}

	return raw, nil
}

func readToken(path string) (string, error) {
	raw, err := readRegularFile(path, maxTokenBytes)
	if err != nil {
		return "", errToken
	}

	token := bytes.TrimSpace(raw)
	if len(token) == 0 || bytes.IndexFunc(token, func(r rune) bool { return r <= ' ' || r > '~' }) >= 0 {
		return "", errToken
	}

	return string(token), nil
}
