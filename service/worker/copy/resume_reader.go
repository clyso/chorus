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
	"context"
	"errors"
	"fmt"
	"io"
)

const (
	// resumeMinSize is the object size from which the source body is read through resumeReader.
	// Smaller objects are read in seconds and keep the seek-based request retry of PutObject.
	resumeMinSize = 64 << 20
	// maxResumesWithoutProgress limits consecutive reopen attempts that deliver no data.
	maxResumesWithoutProgress = 3
)

// resumeReader reads an object body of a known size. When the source ends the response
// before the whole object is delivered, it reopens the object from the current offset
// instead of failing. Some providers limit the lifetime of a single GET (about an hour),
// so an object that takes longer to copy could never finish: every task retry started
// from the first byte and was cut at the same point.
type resumeReader struct {
	ctx context.Context
	// open returns the object body starting at offset.
	open    func(offset int64) (io.ReadCloser, error)
	body    io.ReadCloser
	offset  int64
	size    int64
	resumes int
}

func newResumeReader(ctx context.Context, body io.ReadCloser, size int64, open func(offset int64) (io.ReadCloser, error)) *resumeReader {
	return &resumeReader{ctx: ctx, open: open, body: body, size: size}
}

func (r *resumeReader) Read(p []byte) (int, error) {
	for {
		if r.offset >= r.size {
			return 0, io.EOF
		}
		var n int
		var err error
		if r.body == nil {
			r.body, err = r.open(r.offset)
		}
		if err == nil {
			n, err = r.body.Read(p)
			r.offset += int64(n)
		}
		if n > 0 {
			r.resumes = 0
		}
		if err == nil || r.offset >= r.size {
			return n, nil
		}
		// The body ended or failed before the whole object was read.
		if r.body != nil {
			_ = r.body.Close()
			r.body = nil
		}
		if r.ctx.Err() != nil {
			return n, r.ctx.Err()
		}
		if r.resumes >= maxResumesWithoutProgress {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return n, fmt.Errorf("source read stopped at %d of %d bytes: %w", r.offset, r.size, err)
		}
		r.resumes++
		if n > 0 {
			return n, nil
		}
	}
}

func (r *resumeReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}
