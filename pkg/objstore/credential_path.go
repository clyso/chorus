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
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/vault"
)

const vaultCredentialSegments = 3

func validFilesystemSegment(name string) bool {
	// Dotfiles are reserved for pending replacements, including interrupted writes.
	return fs.ValidPath(name) && filepath.IsLocal(name) &&
		name == strings.TrimSpace(name) && !strings.HasSuffix(name, ".") &&
		!strings.HasPrefix(name, ".") &&
		!strings.ContainsAny(name, `/\:*?[]<>|"`) && strings.IndexFunc(name, unicode.IsControl) == -1
}

// VaultStoragePath identifies the directory listed for one storage under a KV mount.
// Prefix may be empty or contain multiple segments.
type VaultStoragePath struct {
	Prefix      string
	StorageType dom.StorageType
	StorageName string
}

func (p VaultStoragePath) String() string {
	return path.Join(p.Prefix, string(p.StorageType), p.StorageName)
}

func (p VaultStoragePath) validate() error {
	if p.StorageType != dom.S3 && p.StorageType != dom.Swift {
		return fmt.Errorf("unsupported Vault credential storage type %q", p.StorageType)
	}

	// Check the input before path.Join can remove empty or relative segments.
	if !vault.ValidKVSegment(p.StorageName) {
		return errors.New("storage name must be a single valid Vault path segment")
	}
	if p.Prefix != "" && !vault.ValidKVPath(p.Prefix) {
		return errors.New("pathPrefix must contain only valid Vault path segments")
	}

	return nil
}

func (p VaultStoragePath) overlaps(other VaultStoragePath) bool {
	left := p.String()
	right := other.String()
	if len(left) > len(right) {
		left, right = right, left
	}

	// The directory "source" does not contain its sibling "source-copy".
	suffix, found := strings.CutPrefix(right, left)
	return found && (suffix == "" || strings.HasPrefix(suffix, "/"))
}

// VaultCredentialPath identifies a single record relative to the mount.
type VaultCredentialPath struct {
	VaultStoragePath
	CredentialName string
}

func (p VaultCredentialPath) String() string {
	return path.Join(p.VaultStoragePath.String(), p.CredentialName)
}

// Credential accepts a single alias, never a subdirectory or a selector.
func (p VaultStoragePath) Credential(alias string) (VaultCredentialPath, error) {
	if err := p.validate(); err != nil {
		return VaultCredentialPath{}, fmt.Errorf("%w: %w", dom.ErrInvalidArg, err)
	}
	if !vault.ValidKVSegment(alias) || strings.ContainsAny(alias, ":?[]") {
		return VaultCredentialPath{}, fmt.Errorf("%w: alias must be a single valid Vault key", dom.ErrInvalidArg)
	}

	return VaultCredentialPath{
		VaultStoragePath: p,
		CredentialName:   alias,
	}, nil
}

// ParseVaultCredentialPath reads the final type, storage and alias from the right.
// A prefix can itself contain a segment named S3 or SWIFT.
func ParseVaultCredentialPath(raw string) (VaultCredentialPath, error) {
	parts := strings.Split(raw, "/")
	if len(parts) < vaultCredentialSegments || strings.HasPrefix(raw, "/") {
		return VaultCredentialPath{}, fmt.Errorf("%w: expected a relative Vault path ending in type/storage/alias", dom.ErrInvalidArg)
	}

	start := len(parts) - vaultCredentialSegments
	storage := VaultStoragePath{
		Prefix:      strings.Join(parts[:start], "/"),
		StorageType: dom.StorageType(parts[start]),
		StorageName: parts[start+1],
	}
	return storage.Credential(parts[start+2])
}
