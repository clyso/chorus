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

//go:build unix

package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"syscall"

	"github.com/gofrs/flock"
	"github.com/google/renameio/v2"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	privateCredentialMode       fs.FileMode = 0o600
	groupReadableCredentialMode fs.FileMode = 0o640
)

const filesystemWritesSupported = true

func (p filesystemCredentialProvider) writer() credentialWriter {
	if !p.writable {
		return nil
	}
	return p
}

// The directory remains stable across renames. A fresh descriptor per call
// also coordinates independent services in one process.
func (p filesystemCredentialProvider) lockWrite(alias string) (io.Closer, error) {
	if !validFilesystemSegment(alias) {
		return nil, fmt.Errorf("%w: invalid credential file name", dom.ErrInvalidArg)
	}

	lock := flock.New(p.directory, flock.SetFlag(os.O_RDONLY|syscall.O_NONBLOCK))
	acquired, err := lock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("unable to lock credential directory: %w", credentialFileWriteError(err))
	}
	if !acquired {
		return nil, fmt.Errorf("credential directory is in use: %w", dom.ErrCredentialsConflict)
	}
	return lock, nil
}

func (p filesystemCredentialProvider) writePair(
	ctx context.Context,
	storage, alias string,
	pair credentialPair,
	_ int64,
) (credentialRevision, error) {
	if storage != p.storage {
		return credentialRevision{}, dom.ErrNotFound
	}

	raw, err := encodeCredentialDocument(p.kind, pair)
	if err != nil || len(raw) > maxCredentialFileBytes {
		return credentialRevision{}, fmt.Errorf("%w: unable to encode credentials within the file size limit", dom.ErrInvalidArg)
	}
	if err := ctx.Err(); err != nil {
		return credentialRevision{}, err
	}

	directory, err := p.openStorage(true)
	if err != nil {
		return credentialRevision{}, err
	}
	defer directory.Close()

	if err := checkCredentialUpdate(directory, alias); err != nil {
		return credentialRevision{}, err
	}

	return credentialRevision{}, p.replaceFile(ctx, directory, alias, raw)
}

// A writable directory permits renaming over a read-only record. Check the
// caller's actual update access on that record without truncating it.
func checkCredentialUpdate(directory *os.Root, alias string) error {
	_, err := credentialEntry(directory, alias)
	if errors.Is(err, dom.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}

	current, err := directory.OpenFile(alias, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("unable to open the existing credential for update: %w", credentialFileWriteError(err))
	}
	if err := current.Close(); err != nil {
		return fmt.Errorf("unable to close the existing credential: %w", dom.ErrCredentialsUnavailable)
	}
	return nil
}

func (p filesystemCredentialProvider) replaceFile(ctx context.Context, directory *os.Root, alias string, raw []byte) (err error) {
	mode := privateCredentialMode
	if p.unixGroupReadable {
		mode = groupReadableCredentialMode
	}

	// WriteFile would copy the previous mode, including any excessive read permissions.
	pending, err := renameio.NewPendingFile(alias, renameio.WithRoot(directory), renameio.WithPermissions(mode))
	if err != nil {
		return fmt.Errorf("unable to stage credential file: %w", credentialFileWriteError(err))
	}
	defer func() {
		if cleanupErr := pending.Cleanup(); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("unable to remove pending credential file: %w", credentialFileWriteError(cleanupErr)))
		}
	}()

	if _, err := pending.Write(raw); err != nil {
		return fmt.Errorf("unable to write pending credential file: %w", credentialFileWriteError(err))
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// The library syncs and closes the file before publishing the replacement.
	if err := pending.CloseAtomicallyReplace(); err != nil {
		return fmt.Errorf("unable to replace credential file: %w", credentialFileWriteError(err))
	}
	return syncCredentialDirectory(directory)
}
