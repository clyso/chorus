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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func TestReplOptsToString(t *testing.T) {
	tests := []struct {
		name string
		in   *pb.ReplicationOpts
		want string
	}{
		{name: "nil opts", in: nil, want: "-"},
		{name: "no options set", in: &pb.ReplicationOpts{}, want: "-"},
		{name: "false is shown", in: &pb.ReplicationOpts{Acl: proto.Bool(false)}, want: "acl=false"},
		{
			name: "all options in proto field order",
			in: &pb.ReplicationOpts{
				PreserveAclGrants: proto.Bool(true),
				Policy:            proto.Bool(false),
				Lifecycle:         proto.Bool(true),
				Acl:               proto.Bool(false),
				Tagging:           proto.Bool(true),
				Versioning:        proto.Bool(false),
			},
			want: "versioning=false,tagging=true,acl=false,lifecycle=true,policy=false,preserve-acl-grants=true",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			r.Equal(tt.want, ReplOptsToString(tt.in))
		})
	}
}

func TestReplRow_HasOptionsColumn(t *testing.T) {
	r := require.New(t)
	row := ReplRow(&pb.Replication{
		Id:   &pb.ReplicationID{User: "u", FromStorage: "a", ToStorage: "b"},
		Opts: &pb.ReplicationOpts{Tagging: proto.Bool(true)},
	})
	r.Regexp(`\ttagging=true$`, row)
	r.Equal(strings.Count(ReplHeader(), "\t"), strings.Count(row, "\t"), "header and row column count")
}

func TestReplOptions_CoverAllOptionalBoolFields(t *testing.T) {
	r := require.New(t)
	fields := (&pb.ReplicationOpts{}).ProtoReflect().Descriptor().Fields()
	var want []string
	for i := range fields.Len() {
		f := fields.Get(i)
		if f.Kind() == protoreflect.BoolKind && f.HasPresence() {
			want = append(want, string(f.Name()))
		}
	}
	var got []string
	for _, o := range ReplOptions {
		opts := &pb.ReplicationOpts{}
		*o.Field(opts) = proto.Bool(true)
		var set []string
		opts.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			set = append(set, string(fd.Name()))
			return true
		})
		r.Len(set, 1, "option %q must set exactly one field", o.Name)
		r.Equal(strings.ReplaceAll(o.Name, "-", "_"), set[0], "option name must match its proto field")
		got = append(got, set[0])
	}
	r.Equal(want, got, "ReplOptions must list all optional bool fields of ReplicationOpts in proto field order")
}
