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
	"fmt"
	"strconv"
	"strings"

	"github.com/minio/minio-go/v7"
)

const (
	maxPartsCount    = 10000
	minPartSize      = 5 << 20
	maxPartSize      = 5 << 30
	maxSinglePutSize = 5 << 30
)

type copyMode int

const (
	// singlePut copies the object with one PUT, as the source has no parts.
	singlePut copyMode = iota
	// sourceParts uploads each source part as the destination part with the same number.
	sourceParts
	// ranges uploads byte ranges of the source with the part size minio-go PutObject uses.
	ranges
)

func (m copyMode) String() string {
	switch m {
	case singlePut:
		return "single_put"
	case sourceParts:
		return "source_parts"
	case ranges:
		return "ranges"
	}
	return "unknown"
}

type layout struct {
	mode  copyMode
	parts int
	// partSize is the size of all parts but the last one in ranges mode.
	partSize int64
	size     int64
}

// A multipart ETag ends with "-N", where N is the number of parts.
func planLayout(size int64, etag string) (layout, error) {
	parts := etagPartsCount(etag)
	switch {
	case parts > 0 && parts <= maxPartsCount:
		return layout{mode: sourceParts, parts: parts, size: size}, nil
	case parts == 0 && size <= maxSinglePutSize:
		return layout{mode: singlePut, parts: 1, size: size}, nil
	}
	return rangeLayout(size)
}

func rangeLayout(size int64) (layout, error) {
	parts, partSize, _, err := minio.OptimalPartInfo(size, 0)
	if err != nil {
		return layout{}, fmt.Errorf("unable to split object of %d bytes into parts: %w", size, err)
	}
	return layout{mode: ranges, parts: parts, partSize: partSize, size: size}, nil
}

func (l layout) rangeOf(part int) (int64, int64) {
	start := int64(part-1) * l.partSize
	return start, min(l.partSize, l.size-start)
}

func (l layout) fitsPartLimits(part int, size int64) bool {
	if size > maxPartSize {
		return false
	}
	return part == l.parts || size >= minPartSize
}

func (l layout) reusable(p minio.ObjectPart) bool {
	if p.PartNumber < 1 || p.PartNumber > l.parts || p.ETag == "" {
		return false
	}
	return l.fitsPartLimits(p.PartNumber, p.Size)
}

func etagPartsCount(etag string) int {
	etag = strings.Trim(etag, `"`)
	idx := strings.LastIndexByte(etag, '-')
	if idx <= 0 {
		return 0
	}
	parts, err := strconv.Atoi(etag[idx+1:])
	if err != nil || parts < 1 {
		return 0
	}
	return parts
}
