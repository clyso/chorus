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
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/clyso/chorus/pkg/dom"
)

func TestSearchOnlyCredentialDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires a non-root user")
	}
	r := require.New(t)
	directory := t.TempDir()
	reader := fileReader{directory: directory}
	name := filepath.Join(directory, credentialName)
	r.NoError(os.WriteFile(name, []byte("value"), 0o400))

	outside := filepath.Join(t.TempDir(), credentialName)
	r.NoError(os.WriteFile(outside, []byte("other"), 0o400))
	r.NoError(os.Symlink(outside, filepath.Join(directory, "outside")))

	t.Log("A known file is readable even when directory listing is denied")
	r.NoError(os.Chmod(directory, 0o100))
	t.Cleanup(func() { r.NoError(os.Chmod(directory, credentialDirectoryMode)) })
	_, err := os.ReadDir(directory)
	r.ErrorIs(err, os.ErrPermission)

	file, err := openCredential(directory, credentialName)
	if errors.Is(err, unix.ENOSYS) {
		t.Skip("openat2 requires Linux 5.6 or newer")
	}
	r.NoError(err)
	r.NoError(file.Close())
	_, err = reader.read(t.Context(), credentialName)
	r.NoError(err)

	t.Log("The search-only path still rejects a symlink outside the provider")
	_, err = reader.read(t.Context(), "outside")
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NoError(os.Chmod(name, 0))
	_, err = reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestFilesystemRejectsNamedPipe(t *testing.T) {
	r := require.New(t)
	reader := fileReader{directory: t.TempDir()}
	r.NoError(unix.Mkfifo(filepath.Join(reader.directory, credentialName), credentialFileMode))

	_, err := reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}
