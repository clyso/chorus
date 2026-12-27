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
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
)

func testBackupValues(metadata map[string]string) *backupValues {
	v := &backupValues{
		UserMetadata: metadata,
		VersionID:    "v1",
		sourceValues: sourceValues{MTime: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC), ETag: "etag-2", Tags: map[string]string{"k": "v"}},
	}
	v.setACL(&types.AccessControlPolicy{
		Owner: &types.Owner{ID: aws.String("alice"), DisplayName: aws.String("Alice")},
		Grants: []types.Grant{
			{Grantee: &types.Grantee{Type: types.TypeCanonicalUser, ID: aws.String("alice")}, Permission: types.PermissionFullControl},
			{Grantee: &types.Grantee{Type: types.TypeGroup, URI: aws.String("http://acs.amazonaws.com/groups/global/AllUsers")}, Permission: types.PermissionRead},
		},
	})
	return v
}

func TestBackupValues_SizeLimit(t *testing.T) {
	empty, sidecar, err := testBackupValues(nil).encode(defaultMetadataLimit)
	require.NoError(t, err)
	require.Nil(t, sidecar)
	free := defaultMetadataLimit - s3.MetadataSize(empty) - len("x-amz-meta-user")

	tests := []struct {
		name        string
		valueSize   int
		wantSidecar bool
	}{
		{name: "metadata reaches the limit", valueSize: free},
		{name: "one byte over the limit", valueSize: free + 1, wantSidecar: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			want := testBackupValues(map[string]string{"User": strings.Repeat("a", tt.valueSize)})

			metadata, sidecar, err := want.encode(defaultMetadataLimit)
			r.NoError(err)
			r.Equal(tt.wantSidecar, sidecar != nil)
			r.LessOrEqual(s3.MetadataSize(metadata), defaultMetadataLimit)

			got, err := decodeBackup(metadata)
			r.NoError(err)
			r.Equal(tt.wantSidecar, got.Partial)
			r.Equal(want.ETag, got.ETag, "the source ETag is known without the sidecar")
			r.Equal(want.MTime, got.MTime, "the source mtime is known without the sidecar")
			r.Equal(want.VersionID, got.VersionID)
			if tt.wantSidecar {
				r.Equal(map[string]string{CChorusSourceVersionIDMetaHeader: "v1", sidecarMetaHeader: "etag-2;2026-12-23T10:00:00Z"}, metadata)
				r.NoError(got.addSidecar(sidecar))
			}
			r.Equal(want, got)
		})
	}
}

// Existing backups must stay readable: do not adapt the stored values to a code change.
func TestDecodeBackup_StoredFormat(t *testing.T) {
	r := require.New(t)
	const (
		values = `"mtime":"2026-12-23T10:00:00Z","etag":"etag-2","owner":"alice","acl":[{"u":"alice","p":"FULL_CONTROL"},{"g":"http://acs.amazonaws.com/groups/global/AllUsers","p":"READ"}],"tags":{"k":"v"},"v":1}`
		mark   = "etag-2;2026-12-23T10:00:00Z"
	)
	want := testBackupValues(map[string]string{"User": "a", "Chorus-Other": "b"})

	got, err := decodeBackup(map[string]string{
		"User": "a", "Chorus-Other": "b", "Chorus-Source-Version-Id": "v1", "Chorus-Source": base64.RawURLEncoding.EncodeToString([]byte("{" + values)),
	})
	r.NoError(err)
	r.Equal(want, got)

	sidecar := []byte(`{"metadata":{"User":"a","Chorus-Other":"b"},` + values)
	got, err = decodeBackup(map[string]string{"Chorus-Source-Version-Id": "v1", "Chorus-Sidecar": mark})
	r.NoError(err)
	r.NoError(got.addSidecar(sidecar))
	r.Equal(want, got)
	name, ok := sidecarName(".chorus/", "photos/cat.jpg", "v1")
	r.True(ok)
	r.Equal(".chorus/objects/photos/cat.jpg/v1", name)
	name, ok = sidecarName(".chorus/", "photos/cat.jpg", "")
	r.True(ok)
	r.Equal(".chorus/objects/photos/cat.jpg", name)

	for _, other := range []string{"other;2026-12-23T10:00:00Z", "etag-2;2026-12-23T10:00:01Z"} {
		got, err = decodeBackup(map[string]string{"Chorus-Sidecar": other})
		r.NoError(err)
		r.ErrorIs(got.addSidecar(sidecar), errSidecarMismatch)
		r.True(got.Partial)
	}
	got, err = decodeBackup(map[string]string{"User": "a", "Chorus-Source-Version-Id": "v1"})
	r.NoError(err)
	r.Nil(got, "a migrated object has no stored values")
	_, err = decodeBackup(map[string]string{"Chorus-Source": base64.RawURLEncoding.EncodeToString([]byte(`{"v":99}`))})
	r.ErrorContains(err, "unsupported format 99")
}
