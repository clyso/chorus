/*
 * Copyright © 2026 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package cmd

import (
	"context"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func TestCLIConfirmsChanges(t *testing.T) {
	server, _ := newPolicyTestGateway(t, &policyTestServer{})
	repl := []string{"-f", "one", "-t", "two", "-u", "u1"}
	bucketRepl := append([]string{"-b", "b1"}, repl...)
	cases := []struct {
		want string
		args []string
	}{
		{args: append([]string{"repl", "add"}, repl...), want: "Replication u1:one->two created.\n"},
		{args: append([]string{"repl", "add", "--to-bucket", "b2"}, bucketRepl...), want: "Replication u1:one:b1->two:b2 created.\n"},
		{args: append([]string{"repl", "update", "--tagging"}, repl...), want: "Options of replication u1:one->two updated.\n"},
		{args: append([]string{"repl", "pause"}, bucketRepl...), want: "Replication u1:one:b1->two:b1 paused.\n"},
		{args: append([]string{"repl", "resume"}, repl...), want: "Replication u1:one->two resumed.\n"},
		{args: append([]string{"repl", "restart"}, repl...), want: "Replication u1:one->two restarted.\n"},
		{args: append([]string{"repl", "delete"}, repl...), want: "Replication u1:one->two deleted.\n"},
		{args: append([]string{"repl", "switch", "zero-downtime"}, repl...), want: "Zero-downtime switch for replication u1:one->two created.\n"},
		{args: append([]string{"repl", "switch", "downtime", "--start-on-init-done"}, repl...), want: "Downtime switch for replication u1:one->two created or updated.\n"},
		{args: append([]string{"repl", "switch", "delete"}, repl...), want: "Switch for replication u1:one->two deleted.\n"},
		{args: []string{"route", "add", "-u", "u1", "-s", "two"}, want: "Routing policy for user \"u1\" to storage \"two\" added.\n"},
		{args: []string{"route", "add", "-u", "u1", "-b", "b1", "-s", "two"}, want: "Routing policy for user \"u1\" and bucket \"b1\" to storage \"two\" added.\n"},
		{args: []string{"route", "delete", "-u", "u1"}, want: "Routing policy for user \"u1\" deleted.\n"},
		{args: []string{"route", "block", "-u", "u1", "-b", "b1"}, want: "Routing policy for user \"u1\" and bucket \"b1\" blocked.\n"},
		{args: []string{"route", "unblock", "-u", "u1"}, want: "Routing policy for user \"u1\" unblocked.\n"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, tc.args...)
			r.NoError(err, out)
			r.Equal(tc.want, out)
		})
	}
}

func TestCLIErrorFormat(t *testing.T) {
	notFound := status.New(codes.NotFound, "replication u1:one->two not found")
	notFound, err := notFound.WithDetails(&errdetails.RequestInfo{RequestId: "req-1"})
	require.NoError(t, err)
	internal, err := status.New(codes.Internal, "InternalError").WithDetails(&errdetails.RequestInfo{RequestId: "req-2"})
	require.NoError(t, err)
	server, _ := newPolicyTestGateway(t, &policyTestServer{err: notFound.Err()})
	internalServer, _ := newPolicyTestGateway(t, &policyTestServer{err: internal.Err()})

	cases := []struct {
		name    string
		address string
		want    string
		args    []string
		prefix  bool
	}{
		{
			name:    "server error",
			address: server.URL,
			args:    []string{"repl", "pause", "-f", "one", "-t", "two", "-u", "u1"},
			want:    "Error: replication u1:one->two not found\n",
		},
		{
			name:    "delete of a missing replication",
			address: server.URL,
			args:    []string{"repl", "delete", "-f", "one", "-t", "two", "-u", "u1"},
			want:    "Error: replication u1:one->two not found\n",
		},
		{
			name:    "internal server error names the trace ID",
			address: internalServer.URL,
			args:    []string{"repl", "pause", "-f", "one", "-t", "two", "-u", "u1"},
			want:    "Error: InternalError (see trace_id=req-2 in the worker log)\n",
		},
		{
			name:    "missing required flag",
			address: server.URL,
			args:    []string{"repl", "add", "-f", "one", "-t", "two"},
			want:    "Error: required flag(s) \"user\" not set\nRun 'chorctl repl add --help' for usage.\n",
		},
		{
			name:    "pre-run validation",
			address: server.URL,
			args:    []string{"repl", "pause", "-f", "one", "-t", "two", "-u", "u1", "--to-bucket", "b2"},
			want:    "Error: --from-bucket must be set when --to-bucket is set\nRun 'chorctl repl pause --help' for usage.\n",
		},
		{
			name:    "invalid event source",
			address: server.URL,
			args:    []string{"repl", "--event-source", "kafka"},
			want:    "Error: invalid --event-source \"kafka\": must be one of: proxy, s3-notification, webhook\nRun 'chorctl repl --help' for usage.\n",
		},
		{
			name:    "set-user without flags names the required ones",
			address: server.URL,
			args:    []string{"set-user"},
			want:    "Error: required flag(s) \"storage\", \"type\", \"user\" not set\nRun 'chorctl set-user --help' for usage.\n",
		},
		{
			name:    "set-user rejects swift flags for s3",
			address: server.URL,
			args:    []string{"set-user", "-s", "one", "-u", "u1", "-t", "s3", "--access-key", "a", "--secret-key", "b", "--swift-username", "x"},
			want:    "Error: --swift-* flags cannot be used with --type s3\nRun 'chorctl set-user --help' for usage.\n",
		},
		{
			name:    "set-user rejects s3 flags for swift",
			address: server.URL,
			args:    []string{"set-user", "-s", "one", "-u", "u1", "-t", "swift", "--swift-username", "x", "--swift-password", "y", "--access-key", "a"},
			want:    "Error: --access-key and --secret-key cannot be used with --type swift\nRun 'chorctl set-user --help' for usage.\n",
		},
		{
			name:    "diff location without storage",
			address: server.URL,
			args:    []string{"diff", "check", "bkt1", "bkt1", "-u", "u1"},
			want:    "Error: invalid location \"bkt1\": expected <storage>:<bucket>\nRun 'chorctl diff check --help' for usage.\n",
		},
		{
			name:    "diff fix source without storage",
			address: server.URL,
			args:    []string{"diff", "fix", "--source", "bkt1", "dst:bkt1"},
			want:    "Error: invalid location \"bkt1\": expected <storage>:<bucket>\nRun 'chorctl diff fix --help' for usage.\n",
		},
		{
			name:    "status of a missing replication",
			address: server.URL,
			args:    []string{"repl", "status", "-f", "one", "-t", "two", "-u", "u1"},
			want:    "Error: replication u1:one->two not found\n",
		},
		{
			name:    "invalid start-at",
			address: server.URL,
			args:    []string{"repl", "switch", "downtime", "-f", "one", "-t", "two", "-u", "u1", "--start-at", "tomorrow"},
			want:    "Error: invalid --start-at \"tomorrow\": use RFC3339 format, e.g. 2006-01-02T15:04:05Z\n",
		},
		{
			name:    "unknown flag",
			address: server.URL,
			args:    []string{"repl", "buckets", "--show-replicated"},
			want:    "Error: unknown flag: --show-replicated\nRun 'chorctl repl buckets --help' for usage.\n",
		},
		{
			name:    "unreachable server",
			address: "http://127.0.0.1:1",
			args:    []string{"repl"},
			want:    "Error: cannot reach chorus management API: Post \"http://127.0.0.1:1/replication\": ",
			prefix:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, tc.address, tc.args...)
			var exitErr *exec.ExitError
			r.ErrorAs(err, &exitErr, out)
			r.Equal(1, exitErr.ExitCode())
			if tc.prefix {
				r.True(strings.HasPrefix(out, tc.want), out)
				r.Equal(1, strings.Count(out, "\n"), out)
				return
			}
			r.Equal(tc.want, out)
		})
	}
}

func TestCLIErrorHints(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
		args []string
	}{
		{
			name: "routing blocked",
			err:  status.Error(codes.FailedPrecondition, "RoutingBlockedError"),
			args: []string{"repl", "add", "-f", "one", "-t", "two", "-u", "u1", "-b", "b1"},
			want: "Error: RoutingBlockedError\nHint: requests to this user or bucket are blocked by a running replication switch or a routing block, or the bucket is the destination of another replication; check `chorctl repl`, `chorctl repl switch` and `chorctl route`\n",
		},
		{
			name: "user replication with bucket replications",
			err:  status.Error(codes.InvalidArgument, "InvalidArg: unable to create user replication when there are existing bucket replications"),
			args: []string{"repl", "add", "-f", "one", "-t", "two", "-u", "u1"},
			want: "Error: unable to create user replication when there are existing bucket replications\nHint: delete the bucket replications of this user first; list them with `chorctl repl`\n",
		},
		{
			name: "downtime switch before init done",
			err:  status.Error(codes.InvalidArgument, "unable to validate: InvalidArg: cannot create downtime switch: init replication is not done"),
			args: []string{"repl", "switch", "downtime", "-f", "one", "-t", "two", "-u", "u1"},
			want: "Error: unable to validate: cannot create downtime switch: init replication is not done\nHint: wait for the initial replication to finish (resume the replication if it is paused), or use --start-on-init-done to start the switch when it is done\n",
		},
		{
			name: "zero-downtime switch of a paused replication",
			err:  status.Error(codes.InvalidArgument, "InvalidArg: cannot create zero-downtime switch: replication is paused"),
			args: []string{"repl", "switch", "zero-downtime", "-f", "one", "-t", "two", "-u", "u1"},
			want: "Error: cannot create zero-downtime switch: replication is paused\nHint: resume the replication first with `chorctl repl resume`\n",
		},
		{
			name: "schedule of a replication with a switch",
			err:  status.Error(codes.InvalidArgument, "InvalidArg: cannot set schedule: replication has a switch, delete it first"),
			args: []string{"repl", "update", "-f", "one", "-t", "two", "-u", "u1", "--schedule", "0 2 * * *"},
			want: "Error: cannot set schedule: replication has a switch, delete it first\nHint: delete the switch with `chorctl repl switch delete`\n",
		},
		{
			name: "switch of a replication with a schedule",
			err:  status.Error(codes.InvalidArgument, "InvalidArg: cannot create downtime switch: replication has a schedule, remove it first"),
			args: []string{"repl", "switch", "downtime", "-f", "one", "-t", "two", "-u", "u1"},
			want: "Error: cannot create downtime switch: replication has a schedule, remove it first\nHint: remove the schedule with `chorctl repl update --unset schedule`\n",
		},
		{
			name: "no hint for the same text with another code",
			err:  status.Error(codes.Internal, "RoutingBlockedError"),
			args: []string{"repl", "add", "-f", "one", "-t", "two", "-u", "u1"},
			want: "Error: RoutingBlockedError\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			server, _ := newPolicyTestGateway(t, &policyTestServer{err: tc.err})
			out, err := runTestChorctl(t, server.URL, tc.args...)
			var exitErr *exec.ExitError
			r.ErrorAs(err, &exitErr, out)
			r.Equal(1, exitErr.ExitCode())
			r.Equal(tc.want, out)
		})
	}
}

func TestCLIEventSourceValues(t *testing.T) {
	server, backend := newPolicyTestGateway(t, &policyTestServer{})
	for _, value := range []string{"webhook", "WEBHOOK", "Webhook"} {
		t.Run("list "+value, func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, "repl", "--event-source", value)
			r.NoError(err, out)
			req := backend.takeRequests()
			r.Len(req, 1)
			r.Equal(pb.EventSource_EVENT_SOURCE_WEBHOOK, req[0].(*pb.ListReplicationsRequest).GetFilter().GetEventSource())
		})
	}
	for _, value := range []string{"s3-notification", "S3_NOTIFICATION", "s3_notification"} {
		t.Run("add "+value, func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, "repl", "add", "-f", "one", "-t", "two", "-u", "u1", "--event-source", value)
			r.NoError(err, out)
			req := backend.takeRequests()
			r.Len(req, 1)
			r.Equal(pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION, req[0].(*pb.AddReplicationRequest).GetEventSource())
		})
	}
}

func TestCLIScheduleRequests(t *testing.T) {
	server, backend := newPolicyTestGateway(t, &policyTestServer{
		repl: &pb.Replication{Opts: &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("0 2 * * *")}},
	})
	cases := []struct {
		name string
		want *pb.ReplicationOpts
		args []string
	}{
		{
			name: "add",
			args: []string{"add", "--schedule", "0 2 * * *"},
			want: &pb.ReplicationOpts{Schedule: proto.String("0 2 * * *")},
		},
		{
			name: "add sends an empty schedule for the server to reject",
			args: []string{"add", "--schedule", ""},
			want: &pb.ReplicationOpts{Schedule: proto.String("")},
		},
		{
			name: "update changes schedule and keeps options",
			args: []string{"update", "--schedule", "30 3 * * 1,3"},
			want: &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("30 3 * * 1,3")},
		},
		{
			name: "update of another option keeps schedule",
			args: []string{"update", "--acl=false"},
			want: &pb.ReplicationOpts{Tagging: proto.Bool(true), Acl: proto.Bool(false), Schedule: proto.String("0 2 * * *")},
		},
		{
			name: "unset removes schedule and keeps options",
			args: []string{"update", "--unset", "schedule"},
			want: &pb.ReplicationOpts{Tagging: proto.Bool(true)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			args := append([]string{"repl"}, tc.args...)
			out, err := runTestChorctl(t, server.URL, append(args, "-f", "one", "-t", "two", "-u", "u1")...)
			r.NoError(err, out)
			reqs := backend.takeRequests()
			r.NotEmpty(reqs)
			got := reqs[len(reqs)-1].(interface{ GetOpts() *pb.ReplicationOpts }).GetOpts()
			r.True(proto.Equal(tc.want, got), "want %v, got %v", tc.want, got)
		})
	}
}

func TestCLISSERequests(t *testing.T) {
	none, copySource, always := pb.SSEMode_SSE_MODE_NONE.Enum(), pb.SSEMode_SSE_MODE_COPY.Enum(), pb.SSEMode_SSE_MODE_ALWAYS.Enum()
	acl := proto.Bool(true)
	cases := []struct {
		name    string
		args    []string
		current *pb.SSEMode
		want    *pb.ReplicationOpts
		wantErr string
	}{
		{name: "add none", args: []string{"add", "--sse", "none"}, want: &pb.ReplicationOpts{Sse: none}},
		{name: "add copy", args: []string{"add", "--sse", "copy"}, want: &pb.ReplicationOpts{Sse: copySource}},
		{name: "add without sse", args: []string{"add", "--acl"}, want: &pb.ReplicationOpts{Acl: acl}},
		{name: "update changes sse", args: []string{"update", "--sse", "always"}, current: copySource, want: &pb.ReplicationOpts{Sse: always}},
		{name: "update without sse keeps the value", args: []string{"update", "--acl"}, current: always, want: &pb.ReplicationOpts{Acl: acl, Sse: always}},
		{name: "update without sse keeps it unset", args: []string{"update", "--acl"}, want: &pb.ReplicationOpts{Acl: acl}},
		{name: "add unknown", args: []string{"add", "--sse", "off"}, wantErr: `invalid --sse "off": must be one of: none, copy, always`},
		{name: "update empty", args: []string{"update", "--sse="}, wantErr: `invalid --sse "": must be one of: none, copy, always`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			server, backend := newPolicyTestGateway(t, &policyTestServer{repl: &pb.Replication{Opts: &pb.ReplicationOpts{Sse: tc.current}}})
			args := append([]string{"repl"}, tc.args...)
			out, err := runTestChorctl(t, server.URL, append(args, "-f", "one", "-t", "two", "-u", "u1")...)
			reqs := backend.takeRequests()
			if tc.wantErr != "" {
				r.Error(err)
				r.Contains(out, tc.wantErr)
				r.Empty(reqs)
				return
			}
			r.NoError(err, out)
			r.NotEmpty(reqs)
			got := reqs[len(reqs)-1].(interface{ GetOpts() *pb.ReplicationOpts }).GetOpts()
			r.True(proto.Equal(tc.want, got), "want %v, got %v", tc.want, got)
		})
	}
}

func TestCLIListsHideInitHistory(t *testing.T) {
	server, backend := newPolicyTestGateway(t, &policyTestServer{})
	for _, args := range [][]string{{"repl"}, {"repl", "switch"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, args...)
			r.NoError(err, out)
			reqs := backend.takeRequests()
			r.Len(reqs, 1)
			r.True(reqs[0].(*pb.ListReplicationsRequest).HideInitHistory)
		})
	}
}

func TestCLIReplStatus(t *testing.T) {
	r := require.New(t)
	server, _ := newPolicyTestGateway(t, &policyTestServer{repl: &pb.Replication{
		Opts:        &pb.ReplicationOpts{Schedule: proto.String("0 2 * * *")},
		Mode:        pb.ReplicationMode_MODE_RESTORE,
		InitHistory: []string{"started_at: first", "started_at: second"},
	}})
	out, err := runTestChorctl(t, server.URL, "repl", "status", "-f", "one", "-t", "two", "-u", "u1", "-b", "b1")
	r.NoError(err, out)
	r.Regexp(`(?m)^NAME: +u1:one:b1->two:b1$`, out)
	r.Regexp(`(?m)^MODE: +restore$`, out)
	r.Regexp(`(?m)^OPTIONS: +schedule="0 2 \* \* \*"$`, out)
	r.Regexp(`(?m)^INIT_HISTORY: +started_at: first\n +started_at: second$`, out)
}

func TestCLIBackupRequests(t *testing.T) {
	server, backend := newPolicyTestGateway(t, &policyTestServer{})
	id := &pb.ReplicationID{User: "u1", FromStorage: "one", ToStorage: "two", FromBucket: proto.String("b1"), ToBucket: proto.String("b2")}
	for _, tc := range []struct {
		name string
		args []string
		want proto.Message
	}{
		{"restore", []string{"restore"}, &pb.RestoreReplicationRequest{Id: id}},
		{"forced restore", []string{"restore", "--force"}, &pb.RestoreReplicationRequest{Id: id, Force: true}},
		{"add a backup", []string{"add", "--backup"}, &pb.AddReplicationRequest{Id: id, Mode: pb.ReplicationMode_MODE_BACKUP}},
		{"end restore", []string{"end-restore"}, &pb.EndRestoreRequest{Id: id}},
		{"forced end restore", []string{"end-restore", "--force"}, &pb.EndRestoreRequest{Id: id, Force: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			args := append([]string{"repl"}, tc.args...)
			out, err := runTestChorctl(t, server.URL, append(args, "-f", "one", "-t", "two", "-u", "u1", "-b", "b1", "--to-bucket", "b2")...)
			r.NoError(err, out)
			reqs := backend.takeRequests()
			r.Len(reqs, 1)
			r.True(proto.Equal(tc.want, reqs[0]), "want %v, got %v", tc.want, reqs[0])
		})
	}
}

func TestCLIWorkerEndsWithNewline(t *testing.T) {
	r := require.New(t)
	server, _ := newPolicyTestGateway(t, &policyTestServer{})
	out, err := runTestChorctl(t, server.URL, "worker")
	r.NoError(err, out)
	r.Equal("\"v1\" (Built on \"today\" from Git SHA \"abc\")\n", out)
}

func newPolicyTestGateway(t *testing.T, backend *policyTestServer) (*httptest.Server, *policyTestServer) {
	t.Helper()
	mux := runtime.NewServeMux()
	require.NoError(t, pb.RegisterPolicyHandlerServer(t.Context(), mux, backend))
	require.NoError(t, pb.RegisterChorusHandlerServer(t.Context(), mux, chorusTestServer{}))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server, backend
}

type chorusTestServer struct {
	pb.UnimplementedChorusServer
}

func (chorusTestServer) GetAppVersion(context.Context, *emptypb.Empty) (*pb.GetAppVersionResponse, error) {
	return &pb.GetAppVersionResponse{Version: "v1", Date: "today", Commit: "abc"}, nil
}

type policyTestServer struct {
	pb.UnimplementedPolicyServer

	err      error
	repl     *pb.Replication
	requests []proto.Message
	mu       sync.Mutex
}

func (s *policyTestServer) empty(req proto.Message) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req)
	return &emptypb.Empty{}, s.err
}

func (s *policyTestServer) takeRequests() []proto.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	requests := s.requests
	s.requests = nil
	return requests
}

func (s *policyTestServer) AddReplication(_ context.Context, req *pb.AddReplicationRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) GetReplication(_ context.Context, req *pb.ReplicationID) (*pb.Replication, error) {
	_, err := s.empty(req)
	res := &pb.Replication{}
	proto.Merge(res, s.repl)
	res.Id = req
	return res, err
}

func (s *policyTestServer) ListReplications(_ context.Context, req *pb.ListReplicationsRequest) (*pb.ListReplicationsResponse, error) {
	_, err := s.empty(req)
	return &pb.ListReplicationsResponse{}, err
}

func (s *policyTestServer) PauseReplication(_ context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) ResumeReplication(_ context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) RestoreReplication(_ context.Context, req *pb.RestoreReplicationRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) EndRestore(_ context.Context, req *pb.EndRestoreRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) RestartReplication(_ context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) DeleteReplication(_ context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) UpdateReplicationOptions(_ context.Context, req *pb.UpdateReplicationOptionsRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) SwitchWithZeroDowntime(_ context.Context, req *pb.SwitchZeroDowntimeRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) SwitchWithDowntime(_ context.Context, req *pb.SwitchDowntimeRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) DeleteSwitch(_ context.Context, req *pb.ReplicationID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) AddRouting(_ context.Context, req *pb.AddRoutingRequest) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) DeleteRouting(_ context.Context, req *pb.RoutingID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) BlockRouting(_ context.Context, req *pb.RoutingID) (*emptypb.Empty, error) {
	return s.empty(req)
}

func (s *policyTestServer) UnblockRouting(_ context.Context, req *pb.RoutingID) (*emptypb.Empty, error) {
	return s.empty(req)
}
