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
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/objstore"
)

// ACL reads select the requested version and omit the query parameter when
// the caller wants the current object.

func TestACLVersionID(t *testing.T) {
	r := require.New(t)
	queries := make(chan []string, 1)
	client, _ := newFakeS3Client(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if !req.URL.Query().Has("acl") {
				next.ServeHTTP(w, req)
				return
			}
			select {
			case queries <- req.URL.Query()["versionId"]:
			default:
				t.Error("unexpected extra ACL request")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, "<AccessControlPolicy/>")
		})
	})
	common := objstore.WrapS3common(client)
	object := File{
		Bucket: "bucket",
		Name:   "object",
	}
	r.Nil(object.versionID())
	acl, err := ReadObjectACL(t.Context(), common, object)
	r.NoError(err)
	r.NotNil(acl)
	r.Len(queries, 1)
	r.Nil(<-queries)
	object.Version = "version-1"
	r.Equal(&object.Version, object.versionID())
	acl, err = ReadObjectACL(t.Context(), common, object)
	r.NoError(err)
	r.NotNil(acl)
	r.Len(queries, 1)
	r.Equal([]string{object.Version}, <-queries)
}
