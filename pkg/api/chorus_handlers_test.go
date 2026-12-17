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

// The Worker API accepts both replication credentials and Proxy aliases
// through SetUserCredentials. These tests check that Proxy can find a
// registered caller in Redis while Worker keeps the user's replication
// keys. Invalid requests must fail without exposing secrets.

package api

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	apiS3Alias      = "laptop"
	apiSwiftStorage = "swift"
	apiOwnerID      = "owner-access"
	apiCallerID     = "caller-access"
	apiAliasSecret  = "synthetic-caller-secret"
)

type invalidAliasRequest struct {
	name    string
	request *pb.SetUserCredentialsRequest
}

func TestSetUserCredentialsForProxy(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := testutil.SetupRedis(t)
	config := objstore.Config{
		Main: apiStorage,
		Storages: map[string]objstore.Storage{
			apiStorage: {
				CommonConfig: objstore.CommonConfig{Type: dom.S3},
				S3:           &s3.Storage{},
			},
			apiSwiftStorage: {
				CommonConfig: objstore.CommonConfig{Type: dom.Swift},
				Swift:        &swift.Storage{},
			},
		},
		DynamicCredentials: objstore.DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			PollInterval:      time.Hour,
		},
	}
	worker, err := objstore.NewCredsSvc(ctx, &config, client)
	r.NoError(err)
	server := ChorusHandlers(worker, nil, nil)

	t.Log("Registering the Worker pair with the ordinary S3 request")
	admin := &pb.S3Credential{
		AccessKey: apiOwnerID,
		SecretKey: "synthetic-owner-secret",
	}
	_, err = server.SetUserCredentials(ctx, &pb.SetUserCredentialsRequest{
		User:    apiUser,
		Storage: apiStorage,
		S3Cred:  admin,
	})
	r.NoError(err)

	pair := &pb.S3Credential{
		AccessKey: apiCallerID,
		SecretKey: apiAliasSecret,
	}
	alias := &pb.S3AliasCredential{
		Alias:       apiS3Alias,
		Credentials: pair,
	}
	tests := []invalidAliasRequest{
		{
			name: "empty alias",
			request: &pb.SetUserCredentialsRequest{
				Storage:     apiStorage,
				S3AliasCred: &pb.S3AliasCredential{Credentials: pair},
			},
		},
		{
			name: "missing credentials",
			request: &pb.SetUserCredentialsRequest{
				Storage:     apiStorage,
				S3AliasCred: &pb.S3AliasCredential{Alias: apiS3Alias},
			},
		},
		{
			name: "both S3 forms",
			request: &pb.SetUserCredentialsRequest{
				Storage:     apiStorage,
				S3Cred:      pair,
				S3AliasCred: alias,
			},
		},
		{
			name: "mixed Swift and S3",
			request: &pb.SetUserCredentialsRequest{
				Storage:     apiStorage,
				SwiftCred:   &pb.SwiftCredential{},
				S3AliasCred: alias,
			},
		},
		{
			name: "Swift storage",
			request: &pb.SetUserCredentialsRequest{
				Storage:     apiSwiftStorage,
				S3AliasCred: alias,
			},
		},
		{
			name: "unknown provider",
			request: &pb.SetUserCredentialsRequest{
				Storage: apiStorage,
				S3AliasCred: &pb.S3AliasCredential{
					Alias: apiS3Alias,
					Credentials: &pb.S3Credential{
						AccessKey: apiCallerID,
						SecretKey: apiReference,
					},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			tc.request.User = apiUser
			_, err := server.SetUserCredentials(t.Context(), tc.request)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.NotContains(err.Error(), apiAliasSecret)
			r.NotContains(err.Error(), apiReference)
		})
	}

	t.Log("A fresh Proxy must see only the original user after the rejected requests")
	settings := &objstore.ProxyConfig{Config: config}
	reader, err := objstore.NewProxyCredsSvc(ctx, settings, client, nil)
	r.NoError(err)
	r.Len(reader.ListCredentials(apiStorage), 1)
	_, _, err = reader.FindS3Credentials(ctx, apiStorage, apiCallerID)
	r.ErrorIs(err, dom.ErrNotFound)

	t.Log("Only the Proxy sees the caller after a successful alias write")
	_, err = server.SetUserCredentials(ctx, &pb.SetUserCredentialsRequest{
		Storage:     apiStorage,
		User:        apiUser,
		S3AliasCred: alias,
	})
	r.NoError(err)

	owner, err := worker.GetS3Credentials(ctx, apiStorage, apiUser)
	r.NoError(err)
	r.Equal(admin.AccessKey, owner.AccessKeyID)
	r.Equal(admin.SecretKey, owner.SecretAccessKey)
	r.Equal([]string{apiUser}, worker.ListAllUsers())

	proxy, err := objstore.NewProxyCredsSvc(ctx, settings, client, nil)
	r.NoError(err)
	credentials := proxy.Snapshot()
	name, caller, err := credentials.FindS3Credentials(ctx, apiStorage, apiCallerID)
	r.NoError(err)
	r.Equal(apiS3Alias, name)
	r.Equal(apiUser, credentials.S3Identity(apiStorage, name).User)
	r.Equal(apiAliasSecret, caller.SecretAccessKey)
}
