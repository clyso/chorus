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
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

func TestRestoreAsOwner(t *testing.T) {
	acl := &types.AccessControlPolicy{
		Owner: &types.Owner{ID: aws.String("alice")},
		Grants: []types.Grant{
			{Grantee: &types.Grantee{Type: types.TypeCanonicalUser, ID: aws.String("bob")}, Permission: types.PermissionRead},
		},
	}
	tests := []struct {
		name       string
		uploadErrs []error
		wantGrants []string
		wantOK     bool
		wantErr    bool
	}{
		{name: "accepted", uploadErrs: []error{nil}, wantGrants: []string{`id="bob"`}, wantOK: true},
		{name: "unknown owner", uploadErrs: []error{minio.ErrorResponse{Code: minio.AccessDenied}}, wantGrants: []string{`id="bob"`}},
		{name: "unknown grantee drops the ACL and keeps the owner", uploadErrs: []error{minio.ErrorResponse{Code: minio.NoSuchKey}, nil}, wantGrants: []string{`id="bob"`, ""}, wantOK: true},
		{name: "other error", uploadErrs: []error{errors.New("other")}, wantGrants: []string{`id="bob"`}, wantOK: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var grants []string
			upload := func(opts minio.PutObjectOptions, resume Resume) (minio.UploadInfo, bool, error) {
				r.Equal(ResumeNever, resume)
				r.Equal("alice", opts.Internal.CustomQueryParams.Get(RGWOwnerQueryParam))
				r.Equal("value", opts.UserMetadata["User"])
				grants = append(grants, opts.UserMetadata["x-amz-grant-read"])
				return minio.UploadInfo{}, false, tt.uploadErrs[len(grants)-1]
			}
			// without a client, any request in addition to the upload panics
			ok, err := restoreAsOwner(t.Context(), nil, File{}, acl, minio.PutObjectOptions{UserMetadata: map[string]string{"User": "value"}}, upload)
			r.Equal(tt.wantErr, err != nil)
			r.Equal(tt.wantOK, ok)
			r.Equal(tt.wantGrants, grants)
		})
	}
}

type systemUserClient struct {
	s3client.Client
	aws *awss3.Client
}

func (c systemUserClient) Capabilities() s3client.Capabilities {
	return s3client.Capabilities{SystemUser: true}
}

func (c systemUserClient) AWS() *awss3.Client { return c.aws }

func TestBackupAsOwner(t *testing.T) {
	// the ACL of the backup is only logged if it cannot be set
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	t.Cleanup(server.Close)
	client := systemUserClient{aws: s3client.NewAWSClient(s3.StorageAddress{Address: server.URL}, s3.CredentialsV4{AccessKeyID: "id", SecretAccessKey: "secret"})}
	acl := &types.AccessControlPolicy{
		Owner:  &types.Owner{ID: aws.String("alice")},
		Grants: []types.Grant{{Grantee: &types.Grantee{Type: types.TypeCanonicalUser, ID: aws.String("alice")}, Permission: types.PermissionFullControl}},
	}
	denied := minio.ErrorResponse{Code: minio.AccessDenied}
	tests := []struct {
		name     string
		ownerErr error
		otherErr error
		// wantOwners are the owners sent by two copies of an object
		wantOwners []string
	}{
		{name: "unknown owner is sent once", ownerErr: denied, wantOwners: []string{"alice", "", ""}},
		{name: "denied bucket", ownerErr: denied, otherErr: denied, wantOwners: []string{"alice", "", "alice", ""}},
		{name: "unknown grantee", ownerErr: minio.ErrorResponse{Code: minio.NoSuchKey}, wantOwners: []string{"alice", "", "alice", ""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var unknownOwners sync.Map
			var owners []string
			for range 2 {
				b := &backupCopy{toClient: client, unknownOwners: &unknownOwners, provider: s3.ProviderCeph, to: NewFile("backup", "bucket", "object")}
				b.upload = func(opts minio.PutObjectOptions, _ Resume) (minio.UploadInfo, bool, error) {
					owner := opts.Internal.CustomQueryParams.Get(RGWOwnerQueryParam)
					owners = append(owners, owner)
					if owner != "" {
						return minio.UploadInfo{}, false, tt.ownerErr
					}
					values, err := decodeBackup(opts.UserMetadata)
					r.NoError(err)
					r.Equal("alice", values.Owner, "the owner must be saved")
					return minio.UploadInfo{}, false, tt.otherErr
				}
				r.Equal(tt.otherErr, b.run(t.Context(), minio.PutObjectOptions{}, acl))
			}
			r.Equal(tt.wantOwners, owners)
		})
	}
}

func TestUnchangedBackup(t *testing.T) {
	mtime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	const etag = "etag"
	tests := []struct {
		name       string
		source     minio.ObjectInfo
		backupETag string
		stored     string
		anyVersion bool
		want       bool
	}{
		{name: "same version", stored: "v1", source: minio.ObjectInfo{VersionID: "v1", ETag: etag}, want: true},
		{name: "same version, copied in parts of another size", stored: "v1", source: minio.ObjectInfo{VersionID: "v1", ETag: "other"}, want: true},
		{name: "other version with the same content", stored: "v1", source: minio.ObjectInfo{VersionID: "v2", ETag: etag}},
		{name: "restored version with a new ID", stored: "v1", source: minio.ObjectInfo{VersionID: "v2", ETag: etag}, anyVersion: true, want: true},
		{name: "restored object with a new mtime", source: minio.ObjectInfo{ETag: etag}, want: true},
		{name: "restored object with the ETag of the backup", source: minio.ObjectInfo{ETag: "backup"}, backupETag: "backup", want: true},
		{name: "other content", source: minio.ObjectInfo{ETag: "other"}, anyVersion: true},
		{name: "other metadata", source: minio.ObjectInfo{ETag: etag, UserMetadata: map[string]string{"User": "b"}}},
		{name: "other metadata of the same mtime", source: minio.ObjectInfo{ETag: etag, LastModified: mtime, UserMetadata: map[string]string{"User": "b"}}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			if tt.source.UserMetadata == nil {
				tt.source.UserMetadata = map[string]string{"User": "a"}
			}
			values := backupValues{
				UserMetadata: map[string]string{"User": "a"},
				VersionID:    tt.stored,
				sourceValues: sourceValues{ETag: etag, MTime: mtime},
			}
			metadata, sidecar, err := values.encode(defaultMetadataLimit)
			r.NoError(err)
			r.Nil(sidecar)
			got, err := (&S3CopySvc{}).unchangedBackup(t.Context(), nil, File{}, tt.source, minio.ObjectInfo{ETag: tt.backupETag, UserMetadata: metadata}, tt.anyVersion)
			r.NoError(err)
			r.Equal(tt.want, got != nil)
			if tt.want {
				r.Equal(mtime, got.MTime, "the original mtime is known")
			}
		})
	}
}
