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

package copy

import (
	"encoding/base64"
	"fmt"
	"os"
	"strings"

	"github.com/minio/minio-go/v7/pkg/encrypt"
)

// SsecCustomerKeyEnv is the environment variable that carries the SSE-C
// customer key as a base64-encoded 256-bit (32 byte) value.
//
// The key is read from the environment at worker startup and kept only in
// memory for the lifetime of the process. It is never written to disk, logged,
// or persisted, satisfying the "SSE-C: we never store the key" requirement.
// When the variable is empty, SSE-C is disabled and the copy path behaves
// exactly as before (SSE-S3/KMS is handled transparently by the storage).
const SsecCustomerKeyEnv = "CHORUS_SSE_CUSTOMER_KEY"

// sseFromEnv builds the SSE-C server-side encryption descriptor from the
// base64 256-bit key in CHORUS_SSE_CUSTOMER_KEY.
//
// Returns (nil, nil) when the variable is unset/empty. Returns an error when
// the value is not valid base64 or does not decode to exactly 32 bytes.
func sseFromEnv() (encrypt.ServerSide, error) {
	raw := strings.TrimSpace(os.Getenv(SsecCustomerKeyEnv))
	if raw == "" {
		return nil, nil
	}
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("%s is not valid base64: %w", SsecCustomerKeyEnv, err)
	}
	sse, err := encrypt.NewSSEC(key)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", SsecCustomerKeyEnv, err)
	}
	return sse, nil
}
