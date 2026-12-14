/*
 * Copyright © 2026 Clyso GmbH
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package copy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// cutSource serves data from the requested offset and cuts every body after cut bytes:
// with io.EOF (connection closed cleanly) or with failErr.
func cutSource(data []byte, cut int, failErr error, opened *[]int64) func(int64) (io.ReadCloser, error) {
	return func(offset int64) (io.ReadCloser, error) {
		*opened = append(*opened, offset)
		end := min(int(offset)+cut, len(data))
		body := io.Reader(bytes.NewReader(data[offset:end]))
		if failErr != nil && end < len(data) {
			body = io.MultiReader(body, errReader{failErr})
		}
		return io.NopCloser(body), nil
	}
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func Test_resumeReader(t *testing.T) {
	data := make([]byte, 1000)
	for i := range data {
		data[i] = byte(i)
	}

	for name, failErr := range map[string]error{"premature EOF": nil, "read error": errors.New("connection reset")} {
		t.Run("resumes after "+name, func(t *testing.T) {
			r := require.New(t)
			var opened []int64
			open := cutSource(data, 300, failErr, &opened)
			first, err := open(0)
			r.NoError(err)

			got, err := io.ReadAll(newResumeReader(context.Background(), first, int64(len(data)), open))
			r.NoError(err)
			r.Equal(data, got)
			r.Equal([]int64{0, 300, 600, 900}, opened, "every reopen continues from the delivered offset")
		})
	}

	t.Run("gives up when reopening delivers nothing", func(t *testing.T) {
		r := require.New(t)
		var opened []int64
		empty := func(offset int64) (io.ReadCloser, error) {
			opened = append(opened, offset)
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		first := io.NopCloser(bytes.NewReader(data[:300]))

		got, err := io.ReadAll(newResumeReader(context.Background(), first, int64(len(data)), empty))
		r.ErrorIs(err, io.ErrUnexpectedEOF)
		r.Equal(data[:300], got)
		r.Len(opened, maxResumesWithoutProgress)
	})

	t.Run("does not resume after context cancel", func(t *testing.T) {
		r := require.New(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var opened []int64
		first := io.NopCloser(bytes.NewReader(data[:300]))

		_, err := io.ReadAll(newResumeReader(ctx, first, int64(len(data)), cutSource(data, 300, nil, &opened)))
		r.ErrorIs(err, context.Canceled)
		r.Empty(opened)
	})
}
