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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	credentialFileMode      = 0o600
	credentialDirectoryMode = 0o700
	credentialName          = "no-extension"
	nestedDocument          = `{"login":{"key.name":"value","other":3},"nullable":null,"empty":""}`
)

func TestFilesystemContents(t *testing.T) {
	r := require.New(t)
	directory := t.TempDir()
	reader := fileReader{directory: directory}
	raw := []byte{
		0,
		1,
		2,
		255,
		'\n',
	}
	name := filepath.Join(directory, credentialName)
	r.NoError(os.WriteFile(name, raw, credentialFileMode))

	t.Log("Reading arbitrary bytes without trimming the final newline")
	doc, err := reader.read(t.Context(), credentialName)
	r.NoError(err)
	value, err := doc.value(nil)
	r.NoError(err)
	r.Equal(raw, []byte(value))

	t.Log("Reading the same JSON as a blob or a selected string")
	r.NoError(os.WriteFile(name, []byte(nestedDocument), credentialFileMode))
	doc, err = reader.read(t.Context(), credentialName)
	r.NoError(err)
	value, err = doc.value(nil)
	r.NoError(err)
	r.Equal(nestedDocument, value)

	value, err = doc.value([]string{
		"login",
		"key.name",
	})
	r.NoError(err)
	r.Equal("value", value)

	for _, field := range []string{
		"missing",
		"empty",
		"nullable",
		"login",
		"login.other",
		"login.other.property",
	} {
		_, err = doc.value(strings.Split(field, "."))
		r.ErrorIs(err, dom.ErrCredentialsUnavailable, "field %q", field)
		r.NotContains(err.Error(), "value")
	}

	remaining, err := os.ReadDir(directory)
	r.NoError(err)
	r.Len(remaining, 1)
	stored, err := os.ReadFile(name)
	r.NoError(err)
	r.Equal(nestedDocument, string(stored))
}

func TestFilesystemRejectsAmbiguousJSON(t *testing.T) {
	cases := []string{
		`{"key":"value","key":"other"}`,
		`{"key":"value"}{"key":"other"}`,
		`{"key":"value"`,
		`{"key":false}`,
		`["value"]`,
	}
	for _, input := range cases {
		t.Run(input, func(t *testing.T) {
			r := require.New(t)
			_, err := fileContents(input).value([]string{"key"})
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
			r.NotContains(err.Error(), "value")
		})
	}
}

func TestFilesystemLimits(t *testing.T) {
	r := require.New(t)
	directory := t.TempDir()
	reader := fileReader{directory: directory}
	path := filepath.Join(directory, credentialName)

	_, err := reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), directory)
	r.NotContains(err.Error(), credentialName)
	_, err = os.Stat(path)
	r.ErrorIs(err, os.ErrNotExist, "reading must never provision a missing file")

	r.NoError(os.Mkdir(path, credentialDirectoryMode))
	_, err = reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NoError(os.Remove(path))

	r.NoError(os.WriteFile(path, nil, credentialFileMode))
	_, err = reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("Accepting exactly the size limit and rejecting one extra byte")
	data := bytes.Repeat([]byte("x"), maxDocumentBytes+1)
	r.NoError(os.WriteFile(path, data[:maxDocumentBytes], credentialFileMode))
	_, err = reader.read(t.Context(), credentialName)
	r.NoError(err)

	r.NoError(os.WriteFile(path, data, credentialFileMode))
	_, err = reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestProjectedCredentials(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("projected volumes use Unix symlinks")
	}
	r := require.New(t)
	directory := t.TempDir()
	reader := fileReader{directory: directory}

	t.Log("Following a projected Secret's relative symlinks beneath the configured root")
	for _, version := range []string{
		"previous",
		"current",
	} {
		revision := filepath.Join(directory, version)
		r.NoError(os.Mkdir(revision, credentialDirectoryMode))
		r.NoError(os.WriteFile(filepath.Join(revision, credentialName), []byte(version), credentialFileMode))
	}

	data := filepath.Join(directory, "..data")
	name := filepath.Join(directory, credentialName)
	r.NoError(os.Symlink("previous", data))
	r.NoError(os.Symlink(filepath.Join("..data", credentialName), name))
	doc, err := reader.read(t.Context(), credentialName)
	r.NoError(err)
	value, err := doc.value(nil)
	r.NoError(err)
	r.Equal("previous", value)

	t.Log("Replacing the data symlink without changing the configured credential path")
	next := filepath.Join(directory, "..next")
	r.NoError(os.Symlink("current", next))
	r.NoError(os.Rename(next, data))
	doc, err = reader.read(t.Context(), credentialName)
	r.NoError(err)
	value, err = doc.value(nil)
	r.NoError(err)
	r.Equal("current", value)

	t.Log("A symlink outside the provider root cannot supply credentials")
	outside := filepath.Join(t.TempDir(), credentialName)
	r.NoError(os.WriteFile(outside, []byte("external value"), credentialFileMode))
	r.NoError(os.Symlink(outside, next))
	r.NoError(os.Rename(next, name))
	_, err = reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), outside)
}

func TestFilesystemReadPermissions(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires a non-root Unix user")
	}
	r := require.New(t)
	directory := t.TempDir()
	reader := fileReader{directory: directory}
	name := filepath.Join(directory, credentialName)

	t.Log("An unreadable credential fails without mutating its permissions")
	r.NoError(os.WriteFile(name, []byte("secret"), 0))
	_, err := reader.read(t.Context(), credentialName)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	info, err := os.Stat(name)
	r.NoError(err)
	r.Zero(info.Mode().Perm())

	t.Log("Read access suffices without write permissions")
	r.NoError(os.Chmod(name, 0o400))
	r.NoError(os.Chmod(directory, 0o500))
	t.Cleanup(func() { r.NoError(os.Chmod(directory, credentialDirectoryMode)) })
	_, err = reader.read(t.Context(), credentialName)
	r.NoError(err)
}
