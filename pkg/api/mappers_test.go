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

package api

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	apiStorage   = "main"
	apiUser      = "operator"
	apiReference = "${mounted:/private/path}"
)

func Test_replicationToPbDisableProxy(t *testing.T) {
	r := require.New(t)
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("user", "one", "two"))
	for _, disableProxy := range []bool{false, true} {
		res := replicationToPb(id, entity.ReplicationStatusExtended{ReplicationStatus: &entity.ReplicationStatus{DisableProxy: disableProxy}})
		r.Equal(disableProxy, res.DisableProxy)
	}
}

func Test_replicationOptsMapping(t *testing.T) {
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("user", "one", "two"))
	tests := []struct {
		in   *pb.ReplicationOpts
		want entity.ReplicationOptions
		name string
	}{
		{
			name: "no options",
			in:   nil,
			want: entity.ReplicationOptions{},
		},
		{
			name: "all options",
			in: &pb.ReplicationOpts{
				Versioning:        new(true),
				Tagging:           new(false),
				Acl:               new(true),
				Lifecycle:         new(false),
				Policy:            new(true),
				PreserveAclGrants: new(false),
				Sse:               pb.SSEMode_SSE_MODE_ALWAYS.Enum(),
			},
			want: entity.ReplicationOptions{
				Versioning:        new(true),
				Tagging:           new(false),
				ACL:               new(true),
				Lifecycle:         new(false),
				Policy:            new(true),
				PreserveACLGrants: new(false),
				SSE:               new(dom.SSEModeAlways),
			},
		},
		{
			name: "some options",
			in:   &pb.ReplicationOpts{Tagging: new(true)},
			want: entity.ReplicationOptions{Tagging: new(true)},
		},
		{
			name: "sse none differs from not set",
			in:   &pb.ReplicationOpts{Sse: pb.SSEMode_SSE_MODE_NONE.Enum()},
			want: entity.ReplicationOptions{SSE: new(dom.SSEModeNone)},
		},
		{
			name: "sse copy",
			in:   &pb.ReplicationOpts{Sse: pb.SSEMode_SSE_MODE_COPY.Enum()},
			want: entity.ReplicationOptions{SSE: new(dom.SSEModeCopy)},
		},
		{
			name: "schedule",
			in:   &pb.ReplicationOpts{Schedule: new(apiSchedule)},
			want: entity.ReplicationOptions{Schedule: new(apiSchedule)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			got := pbToReplicationOpts(tt.in)
			r.Equal(tt.want, got)

			status := entity.StatusFromOptions(got)
			res := replicationToPb(id, entity.ReplicationStatusExtended{ReplicationStatus: &status})
			want := tt.in
			if want == nil {
				want = &pb.ReplicationOpts{}
			}
			r.True(proto.Equal(want, res.Opts), "get returns options set on create: want %v, got %v", want, res.Opts)
		})
	}
}

func TestReplicationEncryptionStatus(t *testing.T) {
	r := require.New(t)
	id := entity.UniversalFromUserReplication(entity.NewUserReplicationPolicy("owner", "source", "target"))
	value := &entity.ReplicationStatus{Tagging: new(false)}
	status := func() *pb.Replication {
		return replicationToPb(id, entity.ReplicationStatusExtended{ReplicationStatus: value})
	}
	plain := status()
	r.Nil(plain.EncryptionMode)
	r.Nil(plain.KeyKind)
	r.Nil(plain.Cipher)
	r.Nil(plain.Names)

	value.Encryption = &entity.ReplicationEncryption{
		Format: entity.FormatChorusV1,
		Cipher: entity.DefaultCipher,
	}
	write := status()
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT, write.GetEncryptionMode())
	r.Equal(pb.KeyKind_KEY_KIND_RAW.Enum(), write.KeyKind)
	r.Equal("aes-256-gcm-hkdf", write.GetCipher())
	r.Equal("visible", write.GetNames())

	seed := &entity.ReplicationEncryption{
		Format:         entity.FormatChorusV1,
		Cipher:         entity.DefaultCipher,
		ObfuscateNames: true,
		WrappedNameKey: "wrapped name key",
		DeriveKey:      true,
		SeedSalt:       "archive salt",
		Salt:           "credential salt",
		Sealed:         "sealed credential",
		KeyReference:   apiReference,
	}
	value.Encryption = seed
	hidden := status()
	r.True(proto.Equal(plain.Opts, hidden.Opts), "mutable options must stay separate")
	r.Equal(pb.KeyKind_KEY_KIND_SEED, hidden.GetKeyKind())
	r.Equal("obfuscated", hidden.GetNames())
	for _, private := range []string{
		seed.KeyReference,
		seed.SeedSalt,
		seed.Salt,
		seed.Sealed,
		seed.WrappedNameKey,
	} {
		r.NotContains(hidden.String(), private)
	}

	value.Mode = entity.ModeRestore
	restored := status()
	r.Equal(pb.ReplicationMode_MODE_RESTORE, restored.Mode)
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT, restored.GetEncryptionMode())
	r.Equal("auto", restored.GetNames())
	r.Nil(restored.Cipher)
	value.Mode = entity.ModeBackup
	r.Equal(hidden.GetCipher(), status().GetCipher(), "end-restore keeps the writer")
	value.Mode = entity.ModeMigration

	value.Encryption = &entity.ReplicationEncryption{
		Decrypt:      true,
		Format:       entity.FormatAuto,
		KeyReference: apiReference,
		Transit:      true,
		TransitMount: "https://vault.example.org/transit",
	}
	reader := status()
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT, reader.GetEncryptionMode())
	r.Equal(pb.KeyKind_KEY_KIND_TRANSIT, reader.GetKeyKind())
	r.Equal("auto", reader.GetNames())
	r.Nil(reader.Cipher)
	r.NotContains(reader.String(), value.Encryption.KeyReference)
	r.NotContains(reader.String(), value.Encryption.TransitMount)
}

func TestStorageListingWithoutProviderAccess(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	providers := credentials.Providers{
		"mounted": {
			Type:      credentials.Filesystem,
			Directory: t.TempDir(),
		},
	}

	storage := &s3.Storage{
		Credentials: map[string]s3.CredentialsV4{
			apiUser: {
				AccessKeyID:     apiReference,
				SecretAccessKey: "literal",
			},
		},
	}
	config := &objstore.Config{
		Storages: map[string]objstore.Storage{
			apiStorage: {
				CommonConfig: objstore.CommonConfig{Type: dom.S3},
				S3:           storage,
			},
		},
	}

	service, err := objstore.NewCredsSvcWithProviders(ctx, config, nil, providers)
	r.NoError(err)

	t.Log("The management API lists the alias without fetching or exposing the access key")
	storages := toPbStorages(service)
	r.Len(storages, 1)
	r.Len(storages[0].Credentials, 1)
	info := storages[0].Credentials[0]
	r.Equal(apiUser, info.Alias)
	r.Empty(info.AccessKey)
	r.Empty(info.SecretKey)

	t.Log("Management requests with unknown static users remain invalid arguments")
	err = service.HasUser(apiStorage, "other")
	r.Equal(codes.InvalidArgument, status.Code(convertApiError(ctx, err)))
}

func TestUnavailableStorageStatus(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	t.Log("Unavailable credentials produce a retryable status with no provider detail")
	failure := fmt.Errorf("unable to read %s: %w", apiReference, dom.ErrCredentialsUnavailable)
	mapped := status.Convert(convertApiError(ctx, failure))
	r.Equal(codes.Unavailable, mapped.Code())
	r.NotContains(mapped.Proto().String(), apiReference)

	t.Log("An unreachable storage is also retryable, with the endpoint kept out of the reply")
	failure = fmt.Errorf("unable to reach private-endpoint: %w", dom.ErrStorageUnavailable)
	mapped = status.Convert(convertApiError(ctx, failure))
	r.Equal(codes.Unavailable, mapped.Code())
	r.NotContains(mapped.Proto().String(), "private-endpoint")
}

func TestConvertApiErrorMessage(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		code    codes.Code
		message string
		hidden  string
	}{
		{"invalid argument", fmt.Errorf("%w: replication is paused", dom.ErrInvalidArg), codes.InvalidArgument, "InvalidArg: replication is paused", ""},
		{"not found", fmt.Errorf("%w: no replication", dom.ErrNotFound), codes.NotFound, "NotFound: no replication", ""},
		{"already exists", fmt.Errorf("%w: bucket b", dom.ErrAlreadyExists), codes.AlreadyExists, "AlreadyExists: bucket b", ""},
		{"not implemented", fmt.Errorf("%w: no proxy", dom.ErrNotImplemented), codes.Unimplemented, "NotImplemented: no proxy", ""},
		{"invalid storage config", fmt.Errorf("%w: no address", dom.ErrInvalidStorageConfig), codes.InvalidArgument, "InvalidStorageConfig: no address", ""},
		{"routing block", fmt.Errorf("unable to get routing: %w", dom.ErrRoutingBlock), codes.FailedPrecondition, "RoutingBlockedError", ""},
		{"internal", fmt.Errorf("%w: redis at 10.0.0.1 down", dom.ErrInternal), codes.Internal, dom.ErrInternal.Error(), "10.0.0.1"},
		{"run not started", fmt.Errorf("%w: redis at 10.0.0.1 down", dom.ErrRunNotStarted), codes.Internal, dom.ErrRunNotStarted.Error(), "10.0.0.1"},
		{"unexpected", fmt.Errorf("redis at 10.0.0.1 down"), codes.Internal, dom.ErrInternal.Error(), "10.0.0.1"},
		{"auth", fmt.Errorf("%w: bad key secret", dom.ErrAuth), codes.Unauthenticated, dom.ErrAuth.Error(), "secret"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			st := status.Convert(convertApiError(t.Context(), tt.err))
			r.Equal(tt.code, st.Code())
			r.Equal(tt.message, st.Message())
			if tt.hidden != "" {
				r.NotContains(st.Proto().String(), tt.hidden, "internal details stay out of the reply")
			}
		})
	}
}

func TestStorageErrorCode(t *testing.T) {
	r := require.New(t)
	snsErr := func(status int, code string) error {
		return fmt.Errorf("list topics: %w", &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      &smithy.GenericAPIError{Code: code},
		}})
	}
	r.Equal("NotFound", storageErrorCode(snsErr(http.StatusNotFound, "NotFound")), "SNS 4xx error response")
	r.Empty(storageErrorCode(snsErr(http.StatusServiceUnavailable, "ServiceUnavailable")), "SNS 5xx error response")
	r.Empty(storageErrorCode(fmt.Errorf("list topics: %w", &smithy.GenericAPIError{Code: "NotFound"})), "SNS error without HTTP status")
	r.Equal("AccessDenied", storageErrorCode(fmt.Errorf("get notification: %w", minio.ErrorResponse{Code: "AccessDenied", StatusCode: http.StatusForbidden})), "S3 4xx error response")
	r.Empty(storageErrorCode(fmt.Errorf("get notification: %w", minio.ErrorResponse{Code: "SlowDown", StatusCode: http.StatusServiceUnavailable})), "S3 5xx error response")
	r.Empty(storageErrorCode(fmt.Errorf("list topics: %w", &net.OpError{Op: "dial", Err: errors.New("connection refused")})), "network failure")
}
