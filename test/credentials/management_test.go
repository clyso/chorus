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

package credentials_test

import (
	"bytes"
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	requestAndReasonDetails = 2
	readOnlyReason          = "CredentialsReadOnly"
	waitBudget              = 20 * time.Second
	poll                    = 40 * time.Millisecond
)

func setStorageUserRequest(storage, alias string, pair s3.CredentialsV4) *pb.SetUserCredentialsRequest {
	return &pb.SetUserCredentialsRequest{
		Storage: storage,
		User:    alias,
		S3Cred: &pb.S3Credential{
			AccessKey: pair.AccessKeyID,
			SecretKey: pair.SecretAccessKey,
		},
	}
}

func setStorageUser(ctx context.Context, client pb.ChorusClient, storage, alias string, pair s3.CredentialsV4) error {
	_, err := client.SetUserCredentials(ctx, setStorageUserRequest(storage, alias, pair))
	return err
}

// Storage name and user alias are both chosen by the operator.
func waitForIdentities(t *testing.T, client pb.ChorusClient, keysByStorage map[string]map[string]string) {
	t.Helper()
	r := require.New(t)

	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)

		got, err := client.GetStorages(t.Context(), &emptypb.Empty{})
		check.NoError(err)
		storageCount := len(got.GetStorages())
		check.Equal(len(keysByStorage), storageCount, "unexpected number of storages")

		identities := make(map[string]map[string]string, len(got.GetStorages()))
		for _, storage := range got.GetStorages() {
			_, seen := identities[storage.GetName()]
			check.False(seen, "each storage is listed once")

			ids := make(map[string]string, len(storage.GetCredentials()))
			for _, cred := range storage.GetCredentials() {
				_, seen := ids[cred.GetAlias()]
				check.False(seen, "each effective alias is listed once")
				check.True(cred.GetSecretKey() == "", "storage listing exposed a secret")
				ids[cred.GetAlias()] = cred.GetAccessKey()
			}
			identities[storage.GetName()] = ids
		}

		for storage, want := range keysByStorage {
			got, found := identities[storage]
			check.True(found, "missing storage %q", storage)
			check.True(maps.Equal(want, got), "unexpected aliases or access keys for storage %q", storage)
		}
	}, waitBudget, poll)
}

// A gRPC error string omits the details. Check the complete status without
// printing a submitted credential if the server accidentally includes one.
func requireReadOnlyStatus(t *testing.T, result *statuspb.Status, submitted s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)

	r.Equal(int32(codes.PermissionDenied), result.GetCode())
	r.True(result.GetMessage() == readOnlyReason, "expected the public read-only message")

	raw, err := proto.Marshal(result)
	r.NoError(err)
	r.False(bytes.Contains(raw, []byte(submitted.SecretAccessKey)), "status contains the submitted secret")
	r.False(bytes.Contains(raw, []byte(submitted.AccessKeyID)), "status contains the submitted access key")

	// Check both details without depending on their wire order. A third
	// detail could expose a provider error even with the correct reason.
	details := status.FromProto(result).Details()
	r.Equal(requestAndReasonDetails, len(details))

	var request *errdetails.RequestInfo
	var reason *errdetails.ErrorInfo
	for _, detail := range details {
		switch info := detail.(type) {
		case *errdetails.RequestInfo:
			request = info
		case *errdetails.ErrorInfo:
			reason = info
		}
	}

	wantRequest := &errdetails.RequestInfo{RequestId: request.GetRequestId()}
	r.True(proto.Equal(wantRequest, request), "only the trace ID belongs in RequestInfo")
	wantReason := &errdetails.ErrorInfo{Reason: readOnlyReason}
	r.True(proto.Equal(wantReason, reason), "only the public reason belongs in ErrorInfo")
}
