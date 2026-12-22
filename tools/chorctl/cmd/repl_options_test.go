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

package cmd

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func TestChangedReplOptions(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want map[string]bool
	}{
		{name: "no flags", args: nil, want: map[string]bool{}},
		{name: "bare flag is true", args: []string{"--tagging"}, want: map[string]bool{"tagging": true}},
		{
			name: "explicit values",
			args: []string{"--acl=false", "--preserve-acl-grants=true", "--versioning=false"},
			want: map[string]bool{"acl": false, "preserve-acl-grants": true, "versioning": false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			cmd := &cobra.Command{}
			vals := map[string]*bool{}
			addReplOptionFlags(cmd, vals)
			r.NoError(cmd.ParseFlags(tt.args))
			r.Equal(tt.want, changedReplOptions(cmd, vals))
		})
	}
}

func TestBuildAddReplOpts(t *testing.T) {
	tests := []struct {
		name     string
		set      map[string]bool
		schedule *string
		want     *pb.ReplicationOpts
	}{
		{name: "defaults send no opts", want: nil},
		{
			name:     "schedule only",
			schedule: proto.String("0 2 * * *"),
			want:     &pb.ReplicationOpts{Schedule: proto.String("0 2 * * *")},
		},
		{
			name: "some options",
			set:  map[string]bool{"tagging": false, "lifecycle": true},
			want: &pb.ReplicationOpts{Tagging: proto.Bool(false), Lifecycle: proto.Bool(true)},
		},
		{
			name: "dashed option name",
			set:  map[string]bool{"policy": true, "preserve-acl-grants": false},
			want: &pb.ReplicationOpts{Policy: proto.Bool(true), PreserveAclGrants: proto.Bool(false)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			got := buildAddReplOpts(tt.set, tt.schedule)
			r.True(proto.Equal(tt.want, got), "want %v, got %v", tt.want, got)
		})
	}
}

func TestMergeReplOptions(t *testing.T) {
	tests := []struct {
		name     string
		current  *pb.ReplicationOpts
		set      map[string]bool
		schedule *string
		unset    []string
		want     *pb.ReplicationOpts
	}{
		{
			name:    "nil current",
			current: nil,
			set:     map[string]bool{"acl": true},
			want:    &pb.ReplicationOpts{Acl: proto.Bool(true)},
		},
		{
			name: "keeps other options",
			current: &pb.ReplicationOpts{
				Versioning: proto.Bool(false),
				Tagging:    proto.Bool(false),
			},
			set: map[string]bool{"tagging": true},
			want: &pb.ReplicationOpts{
				Versioning: proto.Bool(false),
				Tagging:    proto.Bool(true),
			},
		},
		{
			name: "unset removes option",
			current: &pb.ReplicationOpts{
				Acl:    proto.Bool(false),
				Policy: proto.Bool(true),
			},
			set:   map[string]bool{"lifecycle": false},
			unset: []string{"acl"},
			want: &pb.ReplicationOpts{
				Policy:    proto.Bool(true),
				Lifecycle: proto.Bool(false),
			},
		},
		{
			name:    "unset of option not set is a no-op",
			current: &pb.ReplicationOpts{Tagging: proto.Bool(true)},
			unset:   []string{"preserve-acl-grants"},
			want:    &pb.ReplicationOpts{Tagging: proto.Bool(true)},
		},
		{
			name:    "keeps schedule",
			current: &pb.ReplicationOpts{Schedule: proto.String("0 2 * * *")},
			set:     map[string]bool{"acl": true},
			want:    &pb.ReplicationOpts{Acl: proto.Bool(true), Schedule: proto.String("0 2 * * *")},
		},
		{
			name:     "changes schedule and keeps options",
			current:  &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("0 2 * * *")},
			schedule: proto.String("30 3 * * 0"),
			want:     &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("30 3 * * 0")},
		},
		{
			name:    "unset removes schedule",
			current: &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("0 2 * * *")},
			unset:   []string{"schedule"},
			want:    &pb.ReplicationOpts{Tagging: proto.Bool(true)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var before *pb.ReplicationOpts
			if tt.current != nil {
				before = proto.Clone(tt.current).(*pb.ReplicationOpts)
			}
			got := mergeReplOptions(tt.current, tt.set, tt.schedule, tt.unset)
			r.True(proto.Equal(tt.want, got), "want %v, got %v", tt.want, got)
			r.True(proto.Equal(before, tt.current), "current opts must not be modified")
		})
	}
}

func TestValidateReplOptionsUpdate(t *testing.T) {
	tests := []struct {
		name     string
		set      map[string]bool
		schedule *string
		unset    []string
		wantErr  string
	}{
		{name: "set only", set: map[string]bool{"tagging": true}},
		{name: "unset only", unset: []string{"acl", "preserve-acl-grants"}},
		{name: "set and unset different options", set: map[string]bool{"acl": false}, unset: []string{"tagging"}},
		{name: "nothing to update", wantErr: "nothing to update"},
		{name: "unknown unset option", unset: []string{"foo"}, wantErr: `unknown option "foo"`},
		{name: "event source cannot be unset", unset: []string{"event-source"}, wantErr: `unknown option "event-source"`},
		{name: "same option set and unset", set: map[string]bool{"acl": true}, unset: []string{"acl"}, wantErr: `"acl" is both set`},
		{name: "schedule only", schedule: proto.String("0 2 * * *")},
		{name: "unset schedule", unset: []string{"schedule"}},
		{name: "schedule set and unset", schedule: proto.String("0 2 * * *"), unset: []string{"schedule"}, wantErr: `"schedule" is both set`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			err := validateReplOptionsUpdate(tt.set, tt.schedule, tt.unset)
			if tt.wantErr == "" {
				r.NoError(err)
				return
			}
			r.ErrorContains(err, tt.wantErr)
		})
	}
}
