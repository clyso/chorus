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
	"encoding/json/v2"
	"fmt"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

// Vault KV values and filesystem credentials share one document format.
// Redis retains its existing encrypted representation.
type s3CredentialDocument struct {
	AccessKeyID     string `json:"accessKeyID"`
	SecretAccessKey string `json:"secretAccessKey"`
}

type swiftCredentialDocument struct {
	Username   string `json:"username"`
	Password   string `json:"password"`
	DomainName string `json:"domainName"`
	TenantName string `json:"tenantName"`
}

func decodeCredentialDocument(kind dom.StorageType, raw []byte) (credentialPair, error) {
	switch kind {
	case dom.S3:
		var wire s3CredentialDocument
		if err := json.Unmarshal(raw, &wire, json.RejectUnknownMembers(true)); err != nil {
			break
		}

		pair := s3.CredentialsV4(wire)
		if pair.Validate() == nil {
			return credentialPair{s3: pair}, nil
		}
	case dom.Swift:
		var wire swiftCredentialDocument
		if err := json.Unmarshal(raw, &wire, json.RejectUnknownMembers(true)); err != nil {
			break
		}

		pair := swift.Credentials(wire)
		if pair.Validate() == nil {
			return credentialPair{swift: pair}, nil
		}
	}

	// Decoder errors may contain credential values.
	return credentialPair{}, fmt.Errorf("invalid credential record: %w", dom.ErrCredentialsUnavailable)
}

func encodeCredentialDocument(kind dom.StorageType, pair credentialPair) ([]byte, error) {
	switch kind {
	case dom.S3:
		return json.Marshal(s3CredentialDocument(pair.s3))
	case dom.Swift:
		return json.Marshal(swiftCredentialDocument(pair.swift))
	default:
		return nil, fmt.Errorf("%w: unsupported credential storage type %q", dom.ErrInvalidArg, kind)
	}
}
