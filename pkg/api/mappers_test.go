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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/clyso/chorus/pkg/entity"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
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
			},
			want: entity.ReplicationOptions{
				Versioning:        new(true),
				Tagging:           new(false),
				ACL:               new(true),
				Lifecycle:         new(false),
				Policy:            new(true),
				PreserveACLGrants: new(false),
			},
		},
		{
			name: "some options",
			in:   &pb.ReplicationOpts{Tagging: new(true)},
			want: entity.ReplicationOptions{Tagging: new(true)},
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
