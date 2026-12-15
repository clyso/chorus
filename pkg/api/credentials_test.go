package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	policyMainStorage   = "main"
	policyBackupStorage = "backup"
	activeOwner         = "active"
	curatorOwner        = "curator"
	revokedOwner        = "revoked"
)

const (
	credentialTraceID       = "request-id"
	requestOnlyDetails      = 1
	requestAndReasonDetails = 2
)

type policyCredentials struct {
	objstore.CredsService
	listErr error
	listed  bool
}

func (*policyCredentials) MainStorage() string { return policyMainStorage }

func (c *policyCredentials) Storages() map[string]dom.StorageType {
	return map[string]dom.StorageType{c.MainStorage(): dom.S3}
}

func (c *policyCredentials) ListUserIdentities(storage string) ([]objstore.UserIdentity, error) {
	c.listed = true

	if storage != c.MainStorage() {
		return nil, dom.ErrNotFound
	}
	if c.listErr != nil {
		return nil, c.listErr
	}

	return []objstore.UserIdentity{
		{Alias: activeOwner},
		{Alias: curatorOwner},
	}, nil
}

type bucketPolicyOwner struct {
	user   string
	bucket string
}

type bucketPolicyFilterCase struct {
	name        string
	want        []bucketPolicyOwner
	listErr     error
	routing     *pb.RoutingsRequest_Filter
	replication *pb.ListReplicationsRequest_Filter
	hideBuckets bool
}

// A revoked alias still owns policies. An explicit filter must find them even when discovery fails.
func TestBucketPolicyUserFilter(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	active := []bucketPolicyOwner{
		{
			user:   activeOwner,
			bucket: "photos",
		},
		{
			user:   curatorOwner,
			bucket: "reports",
		},
	}
	revoked := bucketPolicyOwner{
		user:   revokedOwner,
		bucket: "archive",
	}

	t.Log("Save a distinct bucket for each active owner and one whose credentials were revoked")
	policies, err := policy.NewService(ctx, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, policyMainStorage, false, nil)
	r.NoError(err, "unable to create the policy service")

	for _, owner := range append(active, revoked) {
		_, err := policies.AddBucketReplicationPolicy(ctx, entity.BucketReplicationPolicy{
			User:        owner.user,
			FromStorage: policyMainStorage,
			ToStorage:   policyBackupStorage,
			FromBucket:  owner.bucket,
			ToBucket:    owner.bucket,
		}, entity.ReplicationOptions{})
		r.NoError(err, "unable to save replication and routing for %s", owner.user)
	}

	for _, tc := range []bucketPolicyFilterCase{
		{
			name: "absent filter",
			want: active,
		},
		{
			name:        "absent user",
			want:        active,
			routing:     &pb.RoutingsRequest_Filter{},
			replication: &pb.ListReplicationsRequest_Filter{},
		},
		{
			name:        "empty user",
			want:        active,
			routing:     &pb.RoutingsRequest_Filter{User: new("")},
			replication: &pb.ListReplicationsRequest_Filter{User: new("")},
		},
		{
			name:        "explicit user with revoked credentials",
			want:        []bucketPolicyOwner{revoked},
			listErr:     dom.ErrCredentialsUnavailable,
			routing:     &pb.RoutingsRequest_Filter{User: new(revokedOwner)},
			replication: &pb.ListReplicationsRequest_Filter{User: new(revokedOwner)},
		},
		{
			name:        "hidden bucket policies",
			hideBuckets: true,
			listErr:     dom.ErrCredentialsUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			creds := &policyCredentials{listErr: tc.listErr}
			h := policyHandlers{
				credsSvc:  creds,
				policySvc: policies,
			}

			t.Log("Check each routing owner and bucket regardless of lookup order")
			routes, err := h.ListRoutings(ctx, &pb.RoutingsRequest{
				Filter:             tc.routing,
				HideBucketRoutings: tc.hideBuckets,
			})
			r.NoError(err)

			var routed []bucketPolicyOwner
			for _, route := range routes.BucketRoutings {
				routed = append(routed, bucketPolicyOwner{
					user:   route.User,
					bucket: route.Bucket,
				})
			}
			r.ElementsMatch(tc.want, routed)

			t.Log("Check the same associations in the replication listing")
			reps, err := h.ListReplications(ctx, &pb.ListReplicationsRequest{
				Filter:                 tc.replication,
				HideBucketReplications: tc.hideBuckets,
			})
			r.NoError(err)

			var replicated []bucketPolicyOwner
			for _, rep := range reps.Replications {
				replicated = append(replicated, bucketPolicyOwner{
					user:   rep.Id.User,
					bucket: rep.Id.GetFromBucket(),
				})
			}
			r.ElementsMatch(tc.want, replicated)

			if tc.listErr != nil {
				r.False(creds.listed, "an explicit user or a hidden bucket listing must skip discovery")
			}
		})
	}
}

// An empty listing would incorrectly tell an operator that no policies or users exist.
func TestCredentialDiscoveryFailure(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	t.Log("Make identity discovery unavailable on the main storage")
	creds := &policyCredentials{listErr: dom.ErrCredentialsUnavailable}

	t.Log("Check the storage listing error identifies the affected storage")
	_, err := ChorusHandlers(creds, nil, nil).GetStorages(ctx, &emptypb.Empty{})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.ErrorContains(err, "unable to list storages")
	r.ErrorContains(err, fmt.Sprintf("storage %q", policyMainStorage))

	t.Log("Check unfiltered routing and replication listings propagate the discovery failure")
	policies, err := policy.NewService(ctx, testutil.SetupRedis(t), &tasks.QueueServiceMock{}, policyMainStorage, false, nil)
	r.NoError(err)
	h := policyHandlers{
		credsSvc:  creds,
		policySvc: policies,
	}

	_, err = h.ListRoutings(ctx, &pb.RoutingsRequest{})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	_, err = h.ListReplications(ctx, &pb.ListReplicationsRequest{})
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

type credentialAPIErrorCase struct {
	err        error
	message    string
	code       codes.Code
	httpStatus int
	wantReason bool
}

// Clients use the public reason to distinguish a read-only provider from a backend refusing a write.
func TestCredentialAPIErrorMapping(t *testing.T) {
	for _, tc := range []credentialAPIErrorCase{
		{
			err:        dom.ErrCredentialsUnavailable,
			message:    "CredentialsUnavailable",
			code:       codes.Unavailable,
			httpStatus: http.StatusServiceUnavailable,
			wantReason: false,
		},
		{
			err:        dom.ErrCredentialsReadOnly,
			message:    "CredentialsReadOnly",
			code:       codes.PermissionDenied,
			httpStatus: http.StatusForbidden,
			wantReason: true,
		},
		{
			err:        dom.ErrCredentialsWriteDenied,
			message:    "CredentialsWriteDenied",
			code:       codes.PermissionDenied,
			httpStatus: http.StatusForbidden,
			wantReason: false,
		},
		{
			err:        dom.ErrCredentialsConflict,
			message:    "CredentialsConflict",
			code:       codes.Aborted,
			httpStatus: http.StatusConflict,
			wantReason: false,
		},
	} {
		t.Run(tc.message, func(t *testing.T) {
			r := require.New(t)

			t.Log("Pass the wrapped credential error through the unary gRPC interceptor")
			ctx := xctx.SetTraceID(t.Context(), credentialTraceID)
			handler := func(context.Context, any) (any, error) {
				return nil, fmt.Errorf("unable to access private provider: %w", tc.err)
			}

			_, err := ErrorInterceptor()(ctx, &emptypb.Empty{}, nil, handler)
			r.Error(err)

			t.Log("Verify the status carries the request ID and only the permitted public reason")
			result := status.Convert(err)
			r.Equal(tc.code, result.Code())
			r.Equal(tc.message, result.Message())

			// Clients select details by message type, independent of their wire order.
			var request *errdetails.RequestInfo
			var reason *errdetails.ErrorInfo
			details := result.Details()
			for _, detail := range details {
				switch info := detail.(type) {
				case *errdetails.RequestInfo:
					request = info
				case *errdetails.ErrorInfo:
					reason = info
				}
			}

			wantRequest := &errdetails.RequestInfo{RequestId: credentialTraceID}
			r.True(proto.Equal(wantRequest, request), "only the trace ID belongs in RequestInfo")

			if tc.wantReason {
				r.Equal(requestAndReasonDetails, len(details))
				wantReason := &errdetails.ErrorInfo{Reason: tc.message}
				r.True(proto.Equal(wantReason, reason), "only the public reason belongs in ErrorInfo")
			} else {
				r.Equal(requestOnlyDetails, len(details))
			}

			t.Log("Pass the error through the HTTP gateway and compare its response with the gRPC status")
			response := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/storage", nil)
			runtime.HTTPError(ctx, runtime.NewServeMux(), &runtime.JSONPb{}, response, req, err)
			r.Equal(tc.httpStatus, response.Code)

			body := new(statuspb.Status)
			r.NoError(protojson.Unmarshal(response.Body.Bytes(), body))
			r.True(proto.Equal(result.Proto(), body), "gateway should preserve gRPC status and details")
		})
	}
}
