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
	"io"
	"io/fs"
	"os"
	"strings"
	"syscall"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	privateDirectoryMode       fs.FileMode = 0o700
	groupReadableDirectoryMode fs.FileMode = 0o750
)

// Keep the same upper bound as a Vault KV response. Each file holds one pair.
const maxCredentialFileBytes = 1 << 20

type filesystemCredentialProvider struct {
	directory         string
	kind              dom.StorageType
	storage           string
	writable          bool
	unixGroupReadable bool
}

// Reopen the root for every scan so a projected volume can swap generations.
// A missing configured root is an outage. A missing type or storage under
// an accessible root means that the operator has not provisioned any users.
func (p filesystemCredentialProvider) openStorage(create bool) (*os.Root, error) {
	root, err := os.OpenRoot(p.directory)
	if err != nil {
		return nil, fmt.Errorf("unable to open the credential directory: %w", dom.ErrCredentialsUnavailable)
	}
	defer root.Close()

	typed, err := p.openStorageType(root, create)
	if err != nil {
		return nil, err
	}
	defer typed.Close()

	return p.openDirectory(typed, p.storage, create)
}

func (p filesystemCredentialProvider) openStorageType(root *os.Root, create bool) (*os.Root, error) {
	if p.writable {
		return p.openDirectory(root, string(p.kind), create)
	}

	if _, err := credentialDirectoryEntry(root, string(p.kind)); err != nil {
		return nil, err
	}

	// A read-only projection can link S3 or SWIFT to a generation inside
	// this root. An existing link with a missing target is an outage.
	typed, err := root.OpenRoot(string(p.kind))
	if err != nil {
		return nil, fmt.Errorf("unable to open the credential type directory: %w", dom.ErrCredentialsUnavailable)
	}
	return typed, nil
}

// Directory entries preserve the spelling that Chorus uses for storage and
// alias identity. A path lookup alone can also match a different spelling on
// filesystems that fold case or normalize Unicode.
func credentialEntry(directory *os.Root, name string) (fs.DirEntry, error) {
	entries, err := fs.ReadDir(directory.FS(), ".")
	if err != nil {
		return nil, fmt.Errorf("unable to list the credential directory: %w", dom.ErrCredentialsUnavailable)
	}

	for _, entry := range entries {
		if entry.Name() == name {
			return entry, nil
		}
	}

	// Only a genuinely new name can be created without replacing another entry.
	_, err = directory.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, dom.ErrNotFound
	case err == nil:
		return nil, fmt.Errorf("%w: credential name differs from the spelling on disk", dom.ErrInvalidArg)
	case errors.Is(err, syscall.ENAMETOOLONG):
		return nil, fmt.Errorf("%w: credential name is too long", dom.ErrInvalidArg)
	default:
		return nil, fmt.Errorf("unable to verify the exact credential path: %w", dom.ErrCredentialsUnavailable)
	}
}

func credentialDirectoryEntry(parent *os.Root, name string) (fs.DirEntry, error) {
	entry, err := credentialEntry(parent, name)
	if errors.Is(err, dom.ErrInvalidArg) {
		// Directory names come from deployment settings, not the caller's alias.
		return nil, fmt.Errorf("unable to match the configured credential directory: %w", dom.ErrCredentialsUnavailable)
	}
	return entry, err
}

func (p filesystemCredentialProvider) openDirectory(parent *os.Root, name string, create bool) (*os.Root, error) {
	entry, err := credentialDirectoryEntry(parent, name)
	switch {
	case create && errors.Is(err, dom.ErrNotFound):
		mode := privateDirectoryMode
		if p.unixGroupReadable {
			mode = groupReadableDirectoryMode
		}

		if err := parent.Mkdir(name, mode); err != nil {
			return nil, fmt.Errorf("unable to create credential directory: %w", credentialFileWriteError(err))
		}
		if err := syncCredentialDirectory(parent); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	case !entry.IsDir():
		return nil, fmt.Errorf("expected a storage directory: %w", dom.ErrCredentialsUnavailable)
	}

	directory, err := parent.OpenRoot(name)
	if err != nil {
		return nil, fmt.Errorf("unable to open the storage credential directory: %w", dom.ErrCredentialsUnavailable)
	}
	return directory, nil
}

func syncCredentialDirectory(directory *os.Root) error {
	file, err := directory.Open(".")
	if err != nil {
		return fmt.Errorf("unable to open the credential directory for sync: %w", dom.ErrCredentialsUnavailable)
	}

	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return fmt.Errorf("unable to sync the credential directory: %w", dom.ErrCredentialsUnavailable)
	}
	return nil
}

func credentialFileWriteError(err error) error {
	switch {
	case errors.Is(err, fs.ErrPermission), errors.Is(err, syscall.EROFS):
		return dom.ErrCredentialsWriteDenied
	case errors.Is(err, syscall.ENAMETOOLONG):
		return dom.ErrInvalidArg
	default:
		return dom.ErrCredentialsUnavailable
	}
}

func (p filesystemCredentialProvider) readPair(ctx context.Context, storage, alias string) (credentialRecord, error) {
	if err := ctx.Err(); err != nil {
		return credentialRecord{}, err
	}
	if p.storage != storage {
		return credentialRecord{}, dom.ErrNotFound
	}
	if !validFilesystemSegment(alias) {
		return credentialRecord{}, fmt.Errorf("%w: invalid credential file name", dom.ErrInvalidArg)
	}

	directory, err := p.openStorage(false)
	if err != nil {
		return credentialRecord{}, err
	}
	defer directory.Close()

	entry, err := credentialEntry(directory, alias)
	if err != nil {
		return credentialRecord{}, err
	}
	return p.readFile(directory, entry)
}

func (p filesystemCredentialProvider) readFile(directory *os.Root, entry fs.DirEntry) (credentialRecord, error) {
	alias := entry.Name()
	if !validFilesystemSegment(alias) {
		return credentialRecord{}, fmt.Errorf("%w: invalid credential file name", dom.ErrInvalidArg)
	}

	info, err := directory.Lstat(alias)
	if errors.Is(err, fs.ErrNotExist) {
		return credentialRecord{}, dom.ErrNotFound
	}
	if err != nil || !info.Mode().IsRegular() {
		return credentialRecord{}, fmt.Errorf("expected a regular credential file: %w", dom.ErrCredentialsUnavailable)
	}

	// Recheck the open handle. A replacement between Lstat and OpenFile
	// must not make the entire refresh wait for a FIFO writer.
	file, err := directory.OpenFile(alias, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return credentialRecord{}, fmt.Errorf("unable to open credential file: %w", dom.ErrCredentialsUnavailable)
	}
	defer file.Close()

	info, err = file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxCredentialFileBytes {
		return credentialRecord{}, fmt.Errorf("invalid credential file type or size: %w", dom.ErrCredentialsUnavailable)
	}

	raw, err := io.ReadAll(io.LimitReader(file, maxCredentialFileBytes+1))
	if err != nil || len(raw) > maxCredentialFileBytes {
		return credentialRecord{}, fmt.Errorf("unable to read credential file within the size limit: %w", dom.ErrCredentialsUnavailable)
	}

	pair, err := decodeCredentialDocument(p.kind, raw)
	if err != nil {
		return credentialRecord{}, err
	}
	return credentialRecord{pair: pair}, nil
}

func (p filesystemCredentialProvider) load(ctx context.Context) (map[string]*credentialLoad, error) {
	directory, err := p.openStorage(false)
	if errors.Is(err, dom.ErrNotFound) {
		return map[string]*credentialLoad{p.storage: {}}, nil
	}
	if err != nil {
		return nil, err
	}
	defer directory.Close()

	entries, err := fs.ReadDir(directory.FS(), ".")
	if err != nil {
		return nil, fmt.Errorf("unable to list credential files: %w", dom.ErrCredentialsUnavailable)
	}

	load := &credentialLoad{records: make(map[string]credentialRecord, len(entries))}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		alias := entry.Name()
		if strings.HasPrefix(alias, ".") {
			continue
		}

		record, err := p.readFile(directory, entry)
		if errors.Is(err, dom.ErrNotFound) {
			// The operator removed this alias after the listing.
			continue
		}
		if err != nil {
			if load.unreadable == nil {
				load.unreadable = make(map[string]struct{})
				load.err = fmt.Errorf("unable to read credential file %q: %w", alias, err)
			}
			load.unreadable[alias] = struct{}{}
			continue
		}

		load.records[alias] = record
	}

	return map[string]*credentialLoad{p.storage: load}, nil
}
