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
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	maxDocumentBytes = 1 << 20
	// Opening a FIFO for a regularity check must not wait for a writer.
	readOnlyFlags = os.O_RDONLY | syscall.O_NONBLOCK
)

type fileReader struct {
	directory string
}

type fileContents []byte

func (r fileReader) read(ctx context.Context, key string) (document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	name, err := filepath.Localize(key)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid credential file name", dom.ErrCredentialsUnavailable)
	}

	file, err := openCredential(r.directory, name)
	if err != nil {
		return nil, fmt.Errorf("%w: unable to open the credential file", dom.ErrCredentialsUnavailable)
	}
	defer file.Close()

	raw, err := readRegularFile(file, maxDocumentBytes)
	if err != nil {
		return nil, err
	}
	return fileContents(raw), nil
}

// Root follows projected volume symlinks but refuses to leave the directory.
func openInRoot(directory, name string) (*os.File, error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	return root.OpenFile(name, readOnlyFlags, 0)
}

func readRegularFile(file *os.File, limit int64) ([]byte, error) {
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: expected a regular file", dom.ErrCredentialsUnavailable)
	}
	// A key can grow between Stat and Read. One extra byte detects truncation.
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, fmt.Errorf("%w: unable to read the credential file", dom.ErrCredentialsUnavailable)
	}
	if len(raw) == 0 || int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: credential file is empty or exceeds %d bytes", dom.ErrCredentialsUnavailable, limit)
	}
	return raw, nil
}

func (fileContents) validUntil() time.Time {
	return time.Time{}
}

func (raw fileContents) value(fields []string) (string, error) {
	if len(fields) == 0 {
		return string(raw), nil
	}

	// Only a selector opts into JSON. Arbitrary names and unrelated field types
	// are allowed, but the selected value must be one unambiguous string.
	current := jsontext.Value(raw)
	for _, field := range fields {
		var object map[string]jsontext.Value
		if err := json.Unmarshal(current, &object); err != nil {
			return "", fmt.Errorf("%w: expected an unambiguous JSON object", dom.ErrCredentialsUnavailable)
		}
		selected, ok := object[field]
		if !ok {
			return "", fmt.Errorf("%w: the requested JSON field is missing", dom.ErrCredentialsUnavailable)
		}

		current = selected
	}

	var value string
	if err := json.Unmarshal(current, &value); err != nil || value == "" {
		return "", fmt.Errorf("%w: the requested JSON field must contain a nonempty string", dom.ErrCredentialsUnavailable)
	}
	return value, nil
}
