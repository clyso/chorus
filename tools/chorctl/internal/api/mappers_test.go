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
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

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
		{
			name: "schedule is quoted",
			in:   &pb.ReplicationOpts{Acl: proto.Bool(true), Schedule: proto.String("0 2 * * 1,3")},
			want: `acl=true,schedule="0 2 * * 1,3"`,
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

func TestReplRow_FailedAndRestarted(t *testing.T) {
	tests := []struct {
		in            *pb.Replication
		name          string
		wantFailed    string
		wantRestarted string
	}{
		{name: "no failures, never restarted", in: &pb.Replication{}, wantFailed: "-", wantRestarted: "-"},
		{
			name:          "all failure kinds, restarted",
			in:            &pb.Replication{InitObjFailed: 2, InitListFailed: 1, EventsFailed: 3, RestartedAt: timestamppb.New(time.Now().Add(-5 * time.Minute))},
			wantFailed:    "objects=2,listings=1,events=3",
			wantRestarted: "5m",
		},
		{name: "only events failed", in: &pb.Replication{EventsFailed: 1}, wantFailed: "events=1", wantRestarted: "-"},
	}
	header := strings.Split(ReplHeader(), "\t")
	failedCol := slices.Index(header, "FAILED")
	restartedCol := slices.Index(header, "RESTARTED")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			r.NotEqual(-1, failedCol, "FAILED column in header")
			r.NotEqual(-1, restartedCol, "RESTARTED column in header")
			tt.in.Id = &pb.ReplicationID{User: "u", FromStorage: "a", ToStorage: "b"}
			row := strings.Split(ReplRow(tt.in), "\t")
			r.Len(row, len(header), "header and row column count")
			r.Equal(tt.wantFailed, row[failedCol])
			r.Equal(tt.wantRestarted, row[restartedCol])
		})
	}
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

func TestToProgress(t *testing.T) {
	tests := []struct {
		name string
		in   *pb.Replication
		want float64
	}{
		{name: "empty and init not done", in: &pb.Replication{}, want: 0},
		{name: "empty and init done", in: &pb.Replication{IsInitDone: true}, want: 1},
		{name: "half done", in: &pb.Replication{InitObjListed: 4, InitObjDone: 2}, want: 0.5},
		{name: "all counted done and init done", in: &pb.Replication{InitObjListed: 4, InitObjDone: 4, IsInitDone: true}, want: 1},
		{name: "all counted done but init not done", in: &pb.Replication{InitObjListed: 4, InitObjDone: 4}, want: 0.99},
		{name: "events pending after init done", in: &pb.Replication{InitObjListed: 2, InitObjDone: 2, Events: 2, EventsDone: 1, IsInitDone: true}, want: 0.75},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			r.Equal(tt.want, ToProgress(tt.in))
		})
	}
}

func TestReplRow_NotDoneUntilInitDone(t *testing.T) {
	r := require.New(t)
	row := ReplRow(&pb.Replication{Id: &pb.ReplicationID{User: "u", FromStorage: "a", ToStorage: "b"}, InitObjListed: 6000, InitObjDone: 6000})
	r.Contains(row, "[######### ]  99.0 %", "restarted replication with old counters is not shown as done")
}

func TestPrintReplStatus(t *testing.T) {
	setLocalTimeZone(t)
	id := &pb.ReplicationID{User: "u", FromStorage: "a", ToStorage: "b"}
	tests := []struct {
		in   *pb.Replication
		name string
		want string
	}{
		{
			name: "restarted with history",
			in: &pb.Replication{
				Id:             id,
				RestartedAt:    timestamppb.New(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)),
				InitDoneAt:     timestamppb.New(time.Date(2026, 6, 1, 0, 5, 0, 0, time.UTC)),
				RestartHistory: []string{"started_at: first", "started_at: second"},
			},
			want: "RESTARTED_AT:\t2026-06-01 01:00:00 CET\nINIT_DONE_AT:\t2026-06-01 01:05:00 CET\nRESTART_HISTORY:\tstarted_at: first\n\tstarted_at: second\n",
		},
		{
			name: "never restarted",
			in:   &pb.Replication{Id: id},
			want: "RESTARTED_AT:\t-\nINIT_DONE_AT:\t-\nRESTART_HISTORY:\t-\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var buf bytes.Buffer
			PrintReplStatus(&buf, tt.in)
			out := buf.String()
			for i, field := range ReplFields(tt.in) {
				r.Contains(out, ReplColumns[i]+":\t"+field+"\n", "list column")
			}
			r.True(strings.HasSuffix(out, tt.want), out)
		})
	}
}

func TestDateToStr(t *testing.T) {
	r := require.New(t)
	setLocalTimeZone(t)
	r.Equal("-", DateToStr(nil))
	r.Equal("2027-01-01 00:30:00 CET", DateToStr(timestamppb.New(time.Date(2026, 12, 31, 23, 30, 0, 0, time.UTC))))
}

func setLocalTimeZone(t *testing.T) {
	t.Helper()
	local := time.Local
	t.Cleanup(func() { time.Local = local })
	time.Local = time.FixedZone("CET", 3600)
}
