// Copyright 2025 Clyso GmbH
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

package objstore

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

const (
	suspendedVersioning = `<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`
	partialDeleteResult = `<DeleteResult><Deleted><Key>kept.jpg</Key></Deleted><Error><Key>photo.jpg</Key><Code>AccessDenied</Code><Message>Request denied</Message></Error></DeleteResult>`
)

func newBulkDeleteClient(t *testing.T) Common {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body := suspendedVersioning
		if req.Method == http.MethodPost && req.URL.Query().Has("delete") {
			body = partialDeleteResult
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	client, err := s3client.NewClient(t.Context(), metrics.NewS3Service(false),
		s3.StorageAddress{Address: server.URL, DefaultRegion: "us-east-1"}, s3.CredentialsV4{}, "backup", "admin")
	require.NoError(t, err)
	return WrapS3common(client)
}

func TestRemoveObjectsKeepsObjectError(t *testing.T) {
	r := require.New(t)
	client := newBulkDeleteClient(t)

	errs := client.RemoveObjects(t.Context(), "backup", []string{"kept.jpg", "photo.jpg"})

	r.Len(errs, 1)
	r.ErrorContains(errs[0], "photo.jpg")
	var resp minio.ErrorResponse
	r.ErrorAs(errs[0], &resp)
	r.Equal("AccessDenied", resp.Code)
}

func TestRemoveObjectsInvalidBucket(t *testing.T) {
	r := require.New(t)
	client := newBulkDeleteClient(t)

	errs := client.RemoveObjects(t.Context(), "", []string{"photo.jpg"})

	r.Len(errs, 1)
	r.ErrorContains(errs[0], "unable to start bulk delete")
}
