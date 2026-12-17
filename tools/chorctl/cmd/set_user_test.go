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

// These tests run chorctl set-user through the local HTTP gateway and
// capture the resulting SetUserCredentials request. An alias must use
// its own field so a Worker that does not recognize it cannot overwrite
// the policy owner's credentials.

package cmd

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	setUserStorage = "source"
	setUserOwner   = "team"
	setUserAlias   = "laptop"
	setUserKey     = "caller-id"
	setUserSecret  = "${files:caller}"
)

type setUserServer struct {
	pb.UnimplementedChorusServer
	last atomic.Pointer[pb.SetUserCredentialsRequest]
}

func (s *setUserServer) SetUserCredentials(_ context.Context, req *pb.SetUserCredentialsRequest) (*emptypb.Empty, error) {
	s.last.Store(req)
	return &emptypb.Empty{}, nil
}

func TestSetUserCLI(t *testing.T) {
	r := require.New(t)
	backend := &setUserServer{}
	gateway := runtime.NewServeMux()
	r.NoError(pb.RegisterChorusHandlerServer(t.Context(), gateway, backend))
	server := httptest.NewServer(gateway)
	t.Cleanup(server.Close)

	s3Args := []string{
		"set-user",
		"--storage",
		setUserStorage,
		"--user",
		setUserOwner,
		"--type",
		"s3",
		"--access-key",
		setUserKey,
		"--secret-key",
		setUserSecret,
	}
	pair := &pb.S3Credential{
		AccessKey: setUserKey,
		SecretKey: setUserSecret,
	}

	t.Run("ordinary S3", func(t *testing.T) {
		r := require.New(t)
		out, err := runTestChorctl(t, server.URL, s3Args...)
		r.NoError(err, out)
		r.Contains(out, `Credentials set successfully for user "team" in storage "source"`)
		r.NotContains(out, setUserSecret)
		want := &pb.SetUserCredentialsRequest{
			Storage: setUserStorage,
			User:    setUserOwner,
			S3Cred:  pair,
		}
		r.True(proto.Equal(want, backend.last.Swap(nil)))
	})

	t.Run("alias request omits the Worker pair", func(t *testing.T) {
		r := require.New(t)
		args := append(s3Args, "--alias", setUserAlias)
		out, err := runTestChorctl(t, server.URL, args...)
		r.NoError(err, out)
		r.Contains(out, setUserAlias)
		r.NotContains(out, setUserSecret)

		want := &pb.SetUserCredentialsRequest{
			Storage: setUserStorage,
			User:    setUserOwner,
			S3AliasCred: &pb.S3AliasCredential{
				Alias:       setUserAlias,
				Credentials: pair,
			},
		}
		got := backend.last.Swap(nil)
		r.NotNil(got)
		r.Nil(got.S3Cred, "an older Worker must reject this request instead of replacing its key")
		r.True(proto.Equal(want, got))
	})

	t.Run("empty alias", func(t *testing.T) {
		r := require.New(t)
		args := append(s3Args, "--alias=")
		out, err := runTestChorctl(t, server.URL, args...)
		r.Error(err)
		r.Contains(out, "--alias must name a credential")
		r.Nil(backend.last.Load())
	})

	t.Run("Swift alias", func(t *testing.T) {
		r := require.New(t)
		out, err := runTestChorctl(t, server.URL, "set-user",
			"--storage", setUserStorage,
			"--user", setUserOwner,
			"--type", "swift",
			"--swift-username", setUserAlias,
			"--swift-password", setUserSecret,
			"--alias", setUserAlias,
		)
		r.Error(err)
		r.Contains(out, "--alias requires --type s3")
		r.Nil(backend.last.Load())
	})
}
