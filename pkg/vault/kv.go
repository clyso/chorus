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
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"
	"unicode"
)

// ValidKVPath checks a relative key or directory before any path normalization.
func ValidKVPath(path string) bool {
	for segment := range strings.SplitSeq(path, "/") {
		if !ValidKVSegment(segment) {
			return false
		}
	}
	return true
}

// ValidKVSegment rejects empty names, relative components and Vault selectors.
func ValidKVSegment(segment string) bool {
	return segment != "" && segment != "." && segment != ".." &&
		!strings.ContainsAny(segment, `/\%+*{}`) && strings.IndexFunc(segment, unicode.IsControl) == -1
}

// Vault adds fields such as request IDs and custom metadata. Keep the unknown
// names separate so a case variant cannot hide a second value for a known field.
type kvExtensions map[string]jsontext.Value

func (extra kvExtensions) shadows(fields ...string) bool {
	for name := range extra {
		for _, field := range fields {
			if strings.EqualFold(name, field) {
				return true
			}
		}
	}

	return false
}

type kvResponse[T kvRecord | kvKeyList | kvMetadata] struct {
	Errors []string     `json:"errors"`
	Data   T            `json:"data"`
	Extra  kvExtensions `json:",embed"`
}

func (response *kvResponse[T]) decode(body []byte) error {
	// Decoder errors may contain credential values. Return only the protocol error.
	if jsonv2.Unmarshal(body, response) != nil || len(response.Errors) != 0 || response.Extra.shadows("data", "errors") {
		return errResponse
	}

	return nil
}

type kvRecord struct {
	Extra kvExtensions `json:",embed"`
	// The KV client leaves the document schema to the caller.
	Data     jsontext.Value `json:"data"`
	Metadata kvMetadata     `json:"metadata"`
}

type kvKeyList struct {
	Extra kvExtensions `json:",embed"`
	Keys  []string     `json:"keys"`
}

type kvMetadata struct {
	Extra        kvExtensions            `json:",embed"`
	DeletionTime kvLivenessField[string] `json:"deletion_time"`
	Version      int64                   `json:"version"`
	Destroyed    kvLivenessField[bool]   `json:"destroyed"`
}

// Missing liveness fields default to a live record. Explicit null is invalid.
type kvLivenessField[T bool | string] struct {
	value T
}

func (field *kvLivenessField[T]) UnmarshalJSON(raw []byte) error {
	if jsontext.Value(raw).Kind() == 'n' {
		return errResponse
	}

	return jsonv2.Unmarshal(raw, &field.value)
}

type kvErrorResponse struct {
	Extra  kvExtensions `json:",embed"`
	Errors []string     `json:"errors"`
}

type kvNotFoundResponse struct {
	Data   *kvRecord    `json:"data"`
	Extra  kvExtensions `json:",embed"`
	Errors []string     `json:"errors"`
}

// Read returns the current KV v2 record. A deleted or destroyed record can
// return its last version alongside ErrMissing and a nil document.
func (r *KVClient) Read(ctx context.Context, mount, key string) (int64, json.RawMessage, error) {
	client, err := r.clientFor(mount, key)
	if err != nil {
		return 0, nil, err
	}

	// A missing entry and a deleted version require different CAS values.
	resp, requestErr := client.Logical().ReadRawWithContext(ctx, path.Join(mount, "data", key))
	body, err := readKVResponse(resp, requestErr)
	if errors.Is(err, ErrMissing) {
		version, missing := missingKVVersion(body)
		if !missing {
			return 0, nil, fmt.Errorf("%w: HTTP %d", errRejected, http.StatusNotFound)
		}

		return version, nil, err
	}
	if err != nil {
		return 0, nil, err
	}

	var response kvResponse[kvRecord]
	if err := response.decode(body); err != nil {
		return 0, nil, err
	}

	record := response.Data
	if record.Extra.shadows("data", "metadata") || record.Data.Kind() != '{' {
		return 0, nil, errResponse
	}

	version, inactive, err := record.Metadata.validatedVersion()
	if err != nil || inactive {
		return 0, nil, errResponse
	}

	return version, record.Data, nil
}

func missingKVVersion(body []byte) (int64, bool) {
	var response kvNotFoundResponse
	if jsonv2.Unmarshal(body, &response) != nil || response.Extra.shadows("data", "errors") {
		return 0, false
	}
	if response.Data == nil {
		return 0, response.Errors != nil && len(response.Errors) == 0
	}

	// A tombstone must explicitly set the document to null. The metadata
	// preserves the revision needed to restore the alias with check-and-set.
	record := response.Data
	if len(response.Errors) != 0 || record.Extra.shadows("data", "metadata") || record.Data.Kind() != 'n' {
		return 0, false
	}

	version, inactive, err := record.Metadata.validatedVersion()
	if err != nil || !inactive {
		return 0, false
	}

	return version, true
}

// List returns the prefix's immediate child names. Callers must still read each
// record to verify that its current version exists.
func (r *KVClient) List(ctx context.Context, mount, prefix string) ([]string, error) {
	client, err := r.clientFor(mount, prefix)
	if err != nil {
		return nil, err
	}

	// Logical.List issues GET with a query parameter and drops empty 404s.
	// Request the full directory, including aliases scheduled for future deletion.
	req := client.NewRequest(methodList, path.Join(vaultAPIVersion, mount, "metadata", prefix))
	req.URL = req.URL.JoinPath("/")
	resp, requestErr := client.RawRequestWithContext(ctx, req)
	body, err := readKVResponse(resp, requestErr)
	if err != nil {
		return nil, err
	}

	var response kvResponse[kvKeyList]
	if err := response.decode(body); err != nil {
		return nil, err
	}
	if response.Data.Extra.shadows("keys") || response.Data.Keys == nil {
		return nil, errResponse
	}

	keys := response.Data.Keys
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, duplicate := seen[key]; duplicate || key == "" {
			return nil, errResponse
		}
		seen[key] = struct{}{}
	}

	return keys, nil
}

type kvWriteRequest struct {
	Data    jsontext.Value `json:"data"`
	Options kvWriteOptions `json:"options"`
}

type kvWriteOptions struct {
	CAS int64 `json:"cas"`
}

// Write stores one record using KV v2 check-and-set and returns its new
// version. An expected version of zero creates a new record.
func (r *KVClient) Write(
	ctx context.Context,
	mount, key string,
	document json.RawMessage,
	expectedVersion int64,
) (int64, error) {
	payload := kvWriteRequest{
		Data:    document,
		Options: kvWriteOptions{CAS: expectedVersion},
	}
	if expectedVersion < 0 || len(document) > maxWriteBytes || payload.Data.Kind() != '{' || !payload.Data.IsValid() {
		return 0, ErrInvalidWrite
	}

	client, err := r.clientFor(mount, key)
	if err != nil {
		return 0, err
	}

	// Use the SDK's typed JSON body support. KVv2.Put takes a dynamic map
	// and discards the original response needed to validate the confirmed version.
	req := client.NewRequest(http.MethodPost, path.Join(vaultAPIVersion, mount, "data", key))
	if err := req.SetJSONBody(payload); err != nil || len(req.BodyBytes) > maxWriteBytes {
		return 0, ErrInvalidWrite
	}
	req.Headers.Set("Content-Type", "application/json")

	// Only cancellation before dispatch guarantees that no write was attempted.
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	resp, requestErr := client.RawRequestWithContext(ctx, req)
	body, err := readKVResponse(resp, requestErr)
	if err != nil {
		return 0, err
	}

	var response kvResponse[kvMetadata]
	if err := response.decode(body); err != nil {
		return 0, err
	}

	version, inactive, err := response.Data.validatedVersion()
	if err != nil || inactive || version-1 != expectedVersion {
		return 0, errResponse
	}

	return version, nil
}

func (m kvMetadata) validatedVersion() (version int64, inactive bool, err error) {
	if m.Version <= 0 || m.Extra.shadows("version", "destroyed", "deletion_time") {
		return 0, false, errResponse
	}

	inactive = m.Destroyed.value
	if m.DeletionTime.value != "" {
		deadline, err := time.Parse(time.RFC3339Nano, m.DeletionTime.value)
		if err != nil {
			return 0, false, errResponse
		}
		inactive = inactive || !deadline.After(time.Now())
	}

	return m.Version, inactive, nil
}
