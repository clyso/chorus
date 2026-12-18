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

package copy

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
)

const (
	mib     = int64(1) << 20
	gib     = int64(1) << 30
	testMD5 = "9e107d9d372bb6826bd81d3542a419d6"
)

func TestPlanLayout(t *testing.T) {
	cases := []struct {
		name     string
		etag     string
		size     int64
		mode     copyMode
		parts    int
		partSize int64
	}{
		{name: "empty object", etag: testMD5, size: 0, mode: singlePut, parts: 1},
		{name: "single part", etag: testMD5, size: 100 * mib, mode: singlePut, parts: 1},
		{name: "quoted single part", etag: `"` + testMD5 + `"`, size: 5 * gib, mode: singlePut, parts: 1},
		{name: "single part above the single PUT limit", etag: testMD5, size: 5*gib + 1, mode: ranges, parts: 321, partSize: 16 * mib},
		{name: "multipart", etag: testMD5 + "-3", size: 20 * mib, mode: sourceParts, parts: 3},
		{name: "quoted multipart", etag: `"` + testMD5 + `-12"`, size: 100 * mib, mode: sourceParts, parts: 12},
		{name: "multipart of one part", etag: testMD5 + "-1", size: 1, mode: sourceParts, parts: 1},
		{name: "multipart of the max parts count", etag: testMD5 + "-10000", size: 50 * gib, mode: sourceParts, parts: 10000},
		{name: "multipart above the max parts count", etag: testMD5 + "-10001", size: 40 * mib, mode: ranges, parts: 3, partSize: 16 * mib},
		{name: "invalid parts count", etag: testMD5 + "-x", size: 40 * mib, mode: singlePut, parts: 1},
		{name: "zero parts count", etag: testMD5 + "-0", size: 40 * mib, mode: singlePut, parts: 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := require.New(t)
			l, err := planLayout(c.size, c.etag)
			r.NoError(err)
			r.Equal(c.mode, l.mode, "copy mode")
			r.Equal(c.parts, l.parts, "parts count")
			r.Equal(c.partSize, l.partSize, "part size")
			r.Equal(c.size, l.size, "object size")
		})
	}
}

func TestRangeLayout(t *testing.T) {
	r := require.New(t)
	l, err := rangeLayout(40*mib + 5)
	r.NoError(err)
	r.Equal(3, l.parts)

	start, length := l.rangeOf(1)
	r.Equal(int64(0), start)
	r.Equal(16*mib, length)
	start, length = l.rangeOf(3)
	r.Equal(32*mib, start)
	r.Equal(8*mib+5, length, "last part holds the rest of the object")

	_, err = rangeLayout(50 * 1024 * gib)
	r.Error(err, "object above the max multipart size")
}

func TestLayoutFitsPartLimits(t *testing.T) {
	l := layout{mode: sourceParts, parts: 3}
	cases := []struct {
		name string
		part int
		size int64
		want bool
	}{
		{name: "min part size", part: 1, size: 5 * mib, want: true},
		{name: "max part size", part: 2, size: 5 * gib, want: true},
		{name: "non-last part below min size", part: 2, size: 5*mib - 1},
		{name: "last part below min size", part: 3, size: 1, want: true},
		{name: "part above max size", part: 1, size: 5*gib + 1},
		{name: "last part above max size", part: 3, size: 5*gib + 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, l.fitsPartLimits(c.part, c.size))
		})
	}
}

func TestLayoutReusable(t *testing.T) {
	partsLayout := layout{mode: sourceParts, parts: 3, size: 40 * mib}
	cases := []struct {
		name   string
		layout layout
		part   minio.ObjectPart
		want   bool
	}{
		{name: "part without ETag", layout: partsLayout, part: minio.ObjectPart{PartNumber: 2, Size: 7 * mib}},
		{name: "source part", layout: partsLayout, part: minio.ObjectPart{PartNumber: 2, ETag: "a", Size: 7 * mib}, want: true},
		{name: "source part below min size", layout: partsLayout, part: minio.ObjectPart{PartNumber: 2, ETag: "a", Size: mib}},
		{name: "last source part", layout: partsLayout, part: minio.ObjectPart{PartNumber: 3, ETag: "a", Size: 1}, want: true},
		{name: "source part beyond the last part", layout: partsLayout, part: minio.ObjectPart{PartNumber: 4, ETag: "a", Size: 7 * mib}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, c.layout.reusable(c.part))
		})
	}
}

func TestSourceReader(t *testing.T) {
	t.Run("complete body", func(t *testing.T) {
		r := require.New(t)
		reader := &sourceReader{r: bytes.NewReader([]byte("0123456789")), remaining: 10}
		data, err := io.ReadAll(reader)
		r.NoError(err)
		r.Equal("0123456789", string(data))
		r.NoError(reader.err)
	})
	t.Run("body ends early", func(t *testing.T) {
		r := require.New(t)
		reader := &sourceReader{r: bytes.NewReader([]byte("01234")), remaining: 10}
		data, err := io.ReadAll(reader)
		r.ErrorIs(err, io.ErrUnexpectedEOF)
		r.Equal("01234", string(data))
		r.ErrorIs(reader.err, io.ErrUnexpectedEOF, "a short body is a source read error")
	})
	t.Run("body read fails", func(t *testing.T) {
		r := require.New(t)
		readErr := errors.New("connection reset")
		reader := &sourceReader{r: iotest.ErrReader(readErr), remaining: 10}
		_, err := io.ReadAll(reader)
		r.ErrorIs(err, readErr)
		r.ErrorIs(reader.err, readErr)
	})
	t.Run("body longer than its size", func(t *testing.T) {
		r := require.New(t)
		reader := &sourceReader{r: bytes.NewReader([]byte("0123456789")), remaining: 4}
		data, err := io.ReadAll(reader)
		r.NoError(err)
		r.Equal("0123", string(data))
	})
}
