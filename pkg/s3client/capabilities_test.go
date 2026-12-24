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

package s3client

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
)

func TestClientCapabilities(t *testing.T) {
	tests := []struct {
		name   string
		body   string
		status int
		want   Capabilities
	}{
		{name: "admin API is down", status: http.StatusServiceUnavailable},
		{name: "not an admin API response", status: http.StatusOK, body: "<html/>"},
		{name: "normal user with admin caps and tenant", status: http.StatusOK,
			body: `{"tenant":"org","user_id":"reader","system":false}`, want: Capabilities{RGWUserID: "org$reader"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				status, body := http.StatusOK, versioningResponse
				if req.URL.Path == rgwUserInfoPath {
					status, body = tt.status, tt.body
				}
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			}))
			t.Cleanup(server.Close)

			c, err := NewClient(t.Context(), metrics.NewS3Service(false), s3.StorageAddress{Address: server.URL, Provider: s3.ProviderCeph},
				s3.CredentialsV4{AccessKeyID: "access", SecretAccessKey: "secret"}, "source", "user")
			r.NoError(err)
			r.Equal(tt.want, c.Capabilities())
		})
	}
}

func TestClientSupportsObjectTags(t *testing.T) {
	const tagging = "<Tagging><TagSet/></Tagging>"
	tests := []struct {
		name          string
		body          string
		status        int
		isSupported   bool
		isRemembered  bool
		wantTemporary bool
	}{
		{name: "tags", status: http.StatusOK, body: tagging, isSupported: true, isRemembered: true},
		{name: "missing object", status: http.StatusNotFound, body: "<Error><Code>NoSuchKey</Code></Error>", isSupported: true, isRemembered: true},
		{name: "not implemented", status: http.StatusNotImplemented, body: "<Error><Code>NotImplemented</Code></Error>", isRemembered: true},
		{name: "missing bucket", status: http.StatusNotFound, body: "<Error><Code>NoSuchBucket</Code></Error>", isSupported: true},
		{name: "access denied", status: http.StatusForbidden, body: "<Error><Code>AccessDenied</Code></Error>", isSupported: true},
		{name: "temporary error", status: http.StatusServiceUnavailable, body: "<Error><Code>SlowDown</Code></Error>", wantTemporary: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var isAnswered atomic.Bool
			var later atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				status, body := http.StatusOK, versioningResponse
				if req.URL.Query().Has("tagging") {
					status, body = tt.status, tt.body
					if isAnswered.Load() {
						later.Add(1)
						status, body = http.StatusOK, tagging
					}
				}
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			}))
			t.Cleanup(server.Close)
			c, err := NewClient(t.Context(), metrics.NewS3Service(false), s3.StorageAddress{Address: server.URL},
				s3.CredentialsV4{AccessKeyID: "access", SecretAccessKey: "secret"}, "backup", "user")
			r.NoError(err)

			isSupported, err := c.SupportsObjectTags(t.Context(), "bucket", "object")
			r.Equal(tt.wantTemporary, AwsErrRetry(err))
			r.Equal(tt.isSupported, isSupported)

			isAnswered.Store(true)
			isSupported, err = c.SupportsObjectTags(t.Context(), "bucket", "object")
			r.NoError(err)
			r.Equal(tt.isSupported || !tt.isRemembered, isSupported)
			r.Equal(tt.isRemembered, later.Load() == 0, "only a definite answer is remembered")
		})
	}
}
