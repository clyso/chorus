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

package versioned

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/service/worker/copy"
	"github.com/clyso/chorus/test/gen"
)

// The keys share prefixes deliberately. Each p creates a version and each d a delete marker.
var histories = map[string]string{
	"history/a":              "ppp",
	"history/a-b":            "ppp",
	"history/ab":             "ppp",
	"history/delete-markers": "pdpdp",
	multipartHistory:         "pp",
}

// minio-go uploads objects over 16 MiB in parts.
const (
	multipartHistory = "history/multipart"
	multipartSize    = 17 << 20
)

type objectVersion struct {
	id           string
	etag         string
	size         int64
	deleteMarker bool
}

func fillHistories(t *testing.T, client *minio.Client, bucket string) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	for name, history := range histories {
		for i, op := range history {
			if op == 'd' {
				r.NoError(client.RemoveObject(ctx, bucket, name, minio.RemoveObjectOptions{}))
				continue
			}

			data := fmt.Appendf(nil, "%s version %d", name, i)
			if name == multipartHistory {
				data = bytes.Repeat(data, multipartSize/len(data)+1)
			}
			_, err := client.PutObject(ctx, bucket, name, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
			r.NoError(err, "writing version %d for %q", i, name)
		}
	}
}

func listHistories(t *testing.T, client *minio.Client, bucket string) map[string][]objectVersion {
	t.Helper()
	r := require.New(t)
	versions := make(map[string][]objectVersion)
	options := minio.ListObjectsOptions{
		WithVersions: true,
		Recursive:    true,
	}

	for object := range client.ListObjects(t.Context(), bucket, options) {
		r.NoError(object.Err, "listing versions in %q", bucket)
		version := objectVersion{
			id:   object.VersionID,
			etag: object.ETag,
			size: object.Size,
		}
		if object.IsDeleteMarker {
			// Migration creates new marker IDs, preserving their place in the history.
			version.id = ""
			version.deleteMarker = true
		}

		versions[object.Key] = append(versions[object.Key], version)
	}
	return versions
}

func expectSameHistories(t *testing.T, tree *gen.Tree[*gen.GeneratedObject], from *minio.Client, fromBucket string, to *minio.Client, toBucket string, preserveIDs bool) {
	t.Helper()
	r := require.New(t)
	source := listHistories(t, from, fromBucket)
	destination := listHistories(t, to, toBucket)

	// Remove each expected key as we check it so an extra key copied to both buckets still fails.
	if preserveIDs {
		for name, history := range histories {
			r.Len(source[name], len(history), "source history of %q", name)
			r.Equal(source[name], destination[name], "ordered history of %q", name)

			delete(source, name)
			delete(destination, name)
		}
	}

	for item := range tree.DepthFirstValueIterator().Must() {
		name := item.GetFullPath()
		// The generator also produces empty directory placeholders.
		if item.GetVersionCount() == 0 || item.GetVersionCount() == 1 && item.GetContentReader().Len() == 0 {
			delete(source, name)
			delete(destination, name)
			continue
		}

		r.EqualValues(item.GetVersionCount(), len(source[name]), "generated version count of %q", name)
		r.Len(destination[name], len(source[name]), "replicated versions of %q", name)

		for i, version := range destination[name] {
			original := source[name][i]
			r.Equal(original.etag, version.etag, "ETag of %q version %d", name, i)
			r.Equal(original.size, version.size, "size of %q version %d", name, i)
			if preserveIDs {
				r.Equal(original.id, version.id, "replicated ID of %q version %d", name, i)
			}

			info, err := to.StatObject(t.Context(), toBucket, name, minio.StatObjectOptions{
				VersionID: version.id,
			})
			r.NoError(err, "reading %q version %q", name, version.id)
			r.Equal([]string{original.id}, info.Metadata.Values(copy.CChorusSourceVersionIDMetaHeader),
				"source version metadata of %q", name)
		}

		delete(source, name)
		delete(destination, name)
	}

	r.Empty(source, "unexpected objects in the source history")
	r.Empty(destination, "unexpected objects in the destination history")
}
