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

	"golang.org/x/sys/unix"
)

func openCredential(directory, name string) (*os.File, error) {
	file, err := openInRoot(directory, name)
	if !errors.Is(err, os.ErrPermission) {
		return file, err
	}

	// os.OpenRoot needs permission to list each directory. A Linux service
	// may have search permission only. The kernel still checks the entire
	// path, including every symlink, and requires read access to the file.
	root, err := unix.Open(directory, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(root)

	fd, err := unix.Openat2(root, name, &unix.OpenHow{
		Flags:   uint64(readOnlyFlags | unix.O_CLOEXEC),
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}
