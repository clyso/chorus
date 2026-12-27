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

package handler

import (
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

const (
	createBucketStorage       = "destination"
	createBucketSourceRegion  = "eu-west-1"
	createBucketDefaultRegion = "eu-central-1"
	invalidBucketRegion       = "<Error><Code>InvalidLocationConstraint</Code></Error>"
	bucketAlreadyExists       = "<Error><Code>BucketAlreadyExists</Code></Error>"
)

func TestBucketLocationErrors(t *testing.T) {
	r := require.New(t)
	r.True(isBucketLocationError(&smithy.GenericAPIError{Code: "InvalidRegion"}))
	r.True(isBucketLocationError(&smithy.GenericAPIError{Code: "InvalidLocationConstraint"}))
	r.True(isBucketLocationError(&smithy.GenericAPIError{Code: "IllegalLocationConstraintException"}))

	// A bucket name can contain "region" even when access was denied.
	r.False(isBucketLocationError(&smithy.GenericAPIError{
		Code:    "AccessDenied",
		Message: "Access to my-region was denied",
	}))
	r.False(isBucketLocationError(nil))
}

func TestCreateBucketFallsBackToStorageRegion(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	locations := make(chan types.BucketLocationConstraint, 2)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var response string
		switch req.Method {
		case http.MethodGet:
			// The health check runs before the first bucket request.
			response = "<VersioningConfiguration/>"
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
			return
		case http.MethodPut:
			var config types.CreateBucketConfiguration
			if err := xml.NewDecoder(req.Body).Decode(&config); err != nil {
				t.Errorf("unable to decode bucket location: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			locations <- config.LocationConstraint
			w.Header().Set("Content-Type", "application/xml")
			if config.LocationConstraint == createBucketSourceRegion {
				w.WriteHeader(http.StatusBadRequest)
				response = invalidBucketRegion
				break
			}

			// Another Worker created the bucket after our initial HEAD.
			w.WriteHeader(http.StatusConflict)
			response = bucketAlreadyExists
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		if _, err := io.WriteString(w, response); err != nil {
			t.Errorf("unable to send bucket creation response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	address := s3.StorageAddress{
		Address:       server.URL,
		DefaultRegion: createBucketDefaultRegion,
	}
	destination := objstore.Storage{
		S3:           &s3.Storage{StorageAddress: address},
		CommonConfig: objstore.CommonConfig{Type: dom.S3},
	}

	conf := objstore.Config{
		Storages: map[string]objstore.Storage{createBucketStorage: destination},
	}
	service, err := objstore.NewCredsSvc(ctx, &conf, nil)
	r.NoError(err)

	pair := s3.CredentialsV4{
		AccessKeyID:     "test-id",
		SecretAccessKey: "test-key",
	}
	client, err := s3client.NewClient(ctx, metrics.NewS3Service(false), address, pair, createBucketStorage, "user")
	r.NoError(err)

	t.Log("Retrying a rejected source location with the configured destination region")
	input := tasks.BucketCreatePayload{
		Bucket:   "test-bucket",
		Location: createBucketSourceRegion,
	}
	input.ID = entity.UniversalFromUserReplication(entity.UserReplicationPolicy{
		User:        "user",
		FromStorage: "source",
		ToStorage:   createBucketStorage,
	})

	handler := &svc{credsSvc: service}
	r.NoError(handler.createBucketIfNotExists(ctx, client, input, copy.Options{}))
	r.Len(locations, 2)
	r.EqualValues(createBucketSourceRegion, <-locations)
	r.EqualValues(createBucketDefaultRegion, <-locations)
}
