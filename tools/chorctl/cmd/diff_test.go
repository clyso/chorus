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
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	testChorctlInvocation = "chorctl"

	diffTestSourceStorage     = "src"
	diffTestTargetStorage     = "dst"
	diffTestArchiveStorage    = "archive"
	diffTestBucket            = "one"
	diffTestUnavailableBucket = "two"
	diffTestPendingBucket     = "three"
	diffTestUser              = "alice"
	diffTestOtherUser         = "ignored"
	diffTestSource            = diffTestSourceStorage + ":" + diffTestBucket
	diffTestTarget            = diffTestTargetStorage + ":" + diffTestBucket
	diffTestPair              = diffTestSource + " " + diffTestTarget
	diffTestCompletedTasks    = 3
	diffTestPendingTasks      = 1

	diffTestAttemptsPerFailedTask = 26

	diffTestReportMissing   = "no saved diff report"
	diffTestStorageMissing  = "storage missing from config"
	diffTestInternalMessage = "InternalError"

	diffTestReportSummary = `CHECK
READY:        true
QUEUED:       4
COMPLETED:    4
ATTEMPTED:    1
FAILED:       0
CONSISTENT:   false
VERSIONED:    false
IGNORE SIZES: false
IGNORE ETAGS: false

FIX
READY:     false
QUEUED:    5
COMPLETED: 3
ATTEMPTED: 52
FAILED:    2
`
)

// Each invocation needs fresh Cobra state and may exit via os.Exit.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == testChorctlInvocation {
		rootCmd.SetArgs(os.Args[2:])
		Execute()
		return
	}
	os.Exit(m.Run())
}

func TestDiffCLIFlags(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	locations := diffTestLocations(diffTestBucket)
	backend := &diffTestServer{report: &pb.DiffCheck{Locations: locations, Ready: true, Consistent: true}}
	server, err := newDiffTestGateway(ctx, backend)
	r.NoError(err)
	t.Cleanup(server.Close)

	startLatest := &pb.StartDiffCheckRequest{Locations: locations, User: diffTestUser, CheckOnlyLastVersions: true}
	type flagCase struct {
		name string
		args []string
		want proto.Message
	}
	cases := []flagCase{
		{
			name: "version flag unset",
			args: []string{"diff", "check", diffTestSource, diffTestTarget, "-u", diffTestUser},
			want: &pb.StartDiffCheckRequest{Locations: locations, User: diffTestUser},
		},
		{
			name: "check current versions with short flag",
			args: []string{"diff", "check", diffTestSource, diffTestTarget, "-u", diffTestUser, "-l"},
			want: startLatest,
		},
		{
			name: "check current versions with long flag and leading user",
			args: []string{"--user", diffTestUser, "diff", "check", diffTestSource, diffTestTarget, "--last-versions-only"},
			want: startLatest,
		},
		{
			name: "fix uses the supplied source",
			args: []string{"diff", "fix", "--source", diffTestSource, diffTestTarget},
			want: &pb.StartDiffFixRequest{Locations: locations},
		},
		{
			name: "report ignores user",
			args: []string{"-u", diffTestOtherUser, "diff", "report", diffTestSource, diffTestTarget},
			want: &pb.DiffCheckRequest{Locations: locations},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, tc.args...)
			requests := backend.takeRequests()
			r.NoError(err, out)
			r.Len(requests, 1)
			r.True(proto.Equal(tc.want, requests[0]), "want %v, got %v", tc.want, requests[0])
		})
	}

	rejected := [][]string{
		{"diff", "fix", "-s", diffTestSource, diffTestTarget, "-u", diffTestUser},
		{"--user", diffTestUser, "diff", "fix", "--source", diffTestSource, diffTestTarget},
		{"diff", "fix", "--source", diffTestSource, diffTestTarget, "--user="},
	}
	for _, args := range rejected {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, args...)
			requests := backend.takeRequests()
			r.Error(err)
			r.Contains(out, "omit --user")
			r.Contains(out, "user saved by diff check")
			r.Empty(requests)
		})
	}

	t.Run("help and completion", func(t *testing.T) {
		r := require.New(t)
		fixHelp, err := runTestChorctl(t, server.URL, "diff", "fix", "--help")
		r.NoError(err, fixHelp)
		r.NotContains(fixHelp, "-u, --user")
		fixCompletion, err := runTestChorctl(t, server.URL, "__complete", "diff", "fix", "--u")
		r.NoError(err, fixCompletion)
		r.NotContains(fixCompletion, "--user\t")

		reportHelp, err := runTestChorctl(t, server.URL, "diff", "report", "--help")
		r.NoError(err, reportHelp)
		r.Contains(reportHelp, "-u, --user")
		reportCompletion, err := runTestChorctl(t, server.URL, "__complete", "diff", "report", "--u")
		r.NoError(err, reportCompletion)
		r.Contains(reportCompletion, "--user\t")
		r.Empty(backend.takeRequests())
	})
}

func TestDiffCLIList(t *testing.T) {
	locations := diffTestLocations(diffTestBucket)
	readyWithoutTasks := &pb.DiffCheck{Locations: locations, Ready: true, Consistent: true}
	completed := &pb.DiffCheck{
		Locations: locations, Ready: true, Consistent: true, Queued: diffTestCompletedTasks, Completed: diffTestCompletedTasks,
	}
	pending := &pb.DiffCheck{Locations: diffTestLocations(diffTestPendingBucket), Queued: diffTestPendingTasks}
	unavailable := &pb.DiffCheck{Locations: append(diffTestLocations(diffTestUnavailableBucket),
		&pb.MigrateLocation{Storage: diffTestArchiveStorage, Bucket: diffTestUnavailableBucket},
	)}

	type listCase struct {
		name   string
		checks []*pb.DiffCheck
		output string
	}
	cases := []listCase{
		{
			name:   "ready check with zero tasks",
			checks: []*pb.DiffCheck{readyWithoutTasks},
			output: `STORAGES             STATUS         QUEUED     COMPLETED     ATTEMPTED     FAILED
src:one, dst:one     consistent     0          0             0             0
`,
		},
		{
			name:   "mixed check statuses",
			checks: []*pb.DiffCheck{completed, pending, unavailable},
			output: `STORAGES                          STATUS                QUEUED     COMPLETED     ATTEMPTED     FAILED
src:one, dst:one                  consistent            3          3             0             0
src:three, dst:three              check in progress     1          0             0             0
src:two, dst:two, archive:two     unavailable           -          -             -             -
`,
		},
		{
			name: "failed attempts during checks and repairs",
			checks: []*pb.DiffCheck{
				{
					Locations: diffTestLocations("first"),
					Queued:    3,
					Completed: 2,
					Attempted: 1,
				},
				{
					Locations: diffTestLocations("again"),
					Queued:    3,
					Completed: 2,
					Attempted: 2,
				},
				{
					Locations: diffTestLocations("ended"),
					Queued:    3,
					Completed: 2,
					Attempted: diffTestAttemptsPerFailedTask,
					Failed:    1,
				},
				{
					Locations:  diffTestLocations("clean"),
					Queued:     3,
					Completed:  3,
					Attempted:  2,
					Ready:      true,
					Consistent: true,
				},
				{
					Locations:    diffTestLocations("mixed"),
					Queued:       3,
					Completed:    3,
					Ready:        true,
					FixQueued:    6,
					FixCompleted: 3,
					FixAttempted: 2 * diffTestAttemptsPerFailedTask,
					FixFailed:    2,
				},
				{
					Locations:    diffTestLocations("stuck"),
					Queued:       3,
					Completed:    3,
					Ready:        true,
					FixQueued:    5,
					FixCompleted: 3,
					FixAttempted: 2 * diffTestAttemptsPerFailedTask,
					FixFailed:    2,
				},
				{
					Locations:    diffTestLocations("fixed"),
					Queued:       3,
					Completed:    3,
					Ready:        true,
					FixQueued:    4,
					FixCompleted: 4,
					FixAttempted: 1,
					FixReady:     true,
				},
			},
			output: `STORAGES                 STATUS                QUEUED     COMPLETED     ATTEMPTED     FAILED
src:first, dst:first     check in progress     3          2             1             0
src:again, dst:again     check in progress     3          2             2             0
src:ended, dst:ended     check failed          3          2             26            1
src:clean, dst:clean     consistent            3          3             2             0
src:mixed, dst:mixed     fix in progress       6          3             52            2
src:stuck, dst:stuck     fix failed            5          3             52            2
src:fixed, dst:fixed     fixed                 4          4             1             0
`,
		},
		{
			name:   "only unavailable checks",
			checks: []*pb.DiffCheck{unavailable},
			output: `STORAGES                          STATUS          QUEUED     COMPLETED     ATTEMPTED     FAILED
src:two, dst:two, archive:two     unavailable     -          -             -             -
`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()

			backend := &diffTestServer{checks: tc.checks}
			server, err := newDiffTestGateway(ctx, backend)
			r.NoError(err)
			t.Cleanup(server.Close)

			out, err := runTestChorctl(t, server.URL, "diff")
			r.NoError(err, out)
			requests := backend.takeRequests()
			r.Len(requests, 1)
			r.IsType(&emptypb.Empty{}, requests[0])
			r.Equal(tc.output, out)
		})
	}
}

func TestDiffCLIReport(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	backend := &diffTestServer{
		report: &pb.DiffCheck{
			Queued:       4,
			Completed:    4,
			Attempted:    1,
			Ready:        true,
			FixQueued:    5,
			FixCompleted: 3,
			FixAttempted: 2 * diffTestAttemptsPerFailedTask,
			FixFailed:    2,
			Locations: []*pb.MigrateLocation{
				{
					Storage: diffTestTargetStorage,
					Bucket:  diffTestBucket,
				},
				{
					Storage: diffTestSourceStorage,
					Bucket:  diffTestBucket,
				},
				{
					Storage: diffTestSourceStorage,
					Bucket:  "two",
				},
			},
		},
		entries: []*pb.DiffCheckReportEntry{
			{
				Object: "notes.txt",
				Size:   21,
				Etag:   "abc",
				StorageEntries: []*pb.DiffCheckStorageEntry{
					{
						Storage: diffTestSourceStorage,
						Bucket:  diffTestBucket,
					},
				},
			},
			{
				Object: "shared.txt",
				Size:   6,
				Etag:   "def",
				StorageEntries: []*pb.DiffCheckStorageEntry{
					{
						Storage: diffTestSourceStorage,
						Bucket:  "two",
					},
					{
						Storage: diffTestTargetStorage,
						Bucket:  diffTestBucket,
					},
				},
			},
		},
	}
	server, err := newDiffTestGateway(ctx, backend)
	r.NoError(err)
	t.Cleanup(server.Close)

	out, err := runTestChorctl(t, server.URL, "diff", "report", diffTestSource, "src:two", diffTestTarget)
	r.NoError(err, out)
	r.Equal(diffTestReportSummary+`
PATH           SIZE      ETAG      dst:one     src:one     src:two
notes.txt      21        abc       X           ✓           X
shared.txt     6         def       ✓           X           ✓
`, out)

	brief, err := runTestChorctl(t, server.URL, "diff", "report", "--brief", diffTestSource, "src:two", diffTestTarget)
	r.NoError(err, brief)
	r.Equal(diffTestReportSummary, brief)
}

func TestDiffCLIErrors(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	fixFailure, err := status.New(codes.NotFound, codes.NotFound.String()).WithDetails(&errdetails.ErrorInfo{Reason: diffTestReportMissing})
	r.NoError(err)
	entriesFailure, err := status.New(codes.NotFound, codes.NotFound.String()).WithDetails(&errdetails.ErrorInfo{Reason: diffTestStorageMissing})
	r.NoError(err)
	backend := &diffTestServer{
		startErr:   status.Error(codes.AlreadyExists, codes.AlreadyExists.String()),
		fixErr:     fixFailure.Err(),
		entriesErr: entriesFailure.Err(),
		deleteErr:  status.Error(codes.Internal, diffTestInternalMessage),
		report:     &pb.DiffCheck{Locations: diffTestLocations(diffTestBucket), Ready: true},
	}
	server, err := newDiffTestGateway(ctx, backend)
	r.NoError(err)
	t.Cleanup(server.Close)

	type errorCase struct {
		name    string
		args    []string
		message string
		context string
	}
	cases := []errorCase{
		{
			name:    "duplicate check gives report and recheck commands",
			args:    []string{"diff", "check", diffTestSource, diffTestTarget, "-u", diffTestUser},
			message: "chorctl diff report " + diffTestPair,
			context: "chorctl diff recheck " + diffTestPair,
		},
		{
			name:    "fix explains missing report",
			args:    []string{"diff", "fix", "-s", diffTestSource, diffTestTarget},
			message: diffTestReportMissing,
			context: "start diff fix for " + diffTestPair,
		},
		{
			name:    "report entries explain missing storage",
			args:    []string{"diff", "report", diffTestSource, diffTestTarget},
			message: diffTestStorageMissing,
			context: "get diff report entries for " + diffTestPair,
		},
		{
			name:    "purge identifies the failed report",
			args:    []string{"diff", "purge", diffTestSource, diffTestTarget},
			message: diffTestInternalMessage,
			context: "purge diff report for " + diffTestPair,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			out, err := runTestChorctl(t, server.URL, tc.args...)
			r.Error(err)
			r.Contains(out, tc.message)
			r.Contains(out, tc.context)
		})
	}
}

func runTestChorctl(t *testing.T, address string, args ...string) (string, error) {
	t.Helper()
	// An explicit path keeps the subprocess from using the user's config.
	configFile := filepath.Join(t.TempDir(), "chorctl.yaml")
	flags := []string{testChorctlInvocation, "--config", configFile, "--address", address, "--insecure=false"}
	out, err := exec.CommandContext(t.Context(), os.Args[0], append(flags, args...)...).CombinedOutput()
	return string(out), err
}

func newDiffTestGateway(ctx context.Context, backend pb.DiffServer) (*httptest.Server, error) {
	mux := runtime.NewServeMux(runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{
		MarshalOptions: protojson.MarshalOptions{EmitUnpopulated: true},
	}))
	if err := pb.RegisterDiffHandlerServer(ctx, mux, backend); err != nil {
		return nil, err
	}
	return httptest.NewServer(mux), nil
}

func diffTestLocations(bucket string) []*pb.MigrateLocation {
	return []*pb.MigrateLocation{
		{Storage: diffTestSourceStorage, Bucket: bucket},
		{Storage: diffTestTargetStorage, Bucket: bucket},
	}
}

type diffTestServer struct {
	pb.UnimplementedDiffServer

	checks     []*pb.DiffCheck
	report     *pb.DiffCheck
	entries    []*pb.DiffCheckReportEntry
	startErr   error
	fixErr     error
	entriesErr error
	deleteErr  error

	mu       sync.Mutex
	requests []proto.Message
}

func (s *diffTestServer) Start(_ context.Context, req *pb.StartDiffCheckRequest) (*emptypb.Empty, error) {
	s.recordRequest(req)
	return &emptypb.Empty{}, s.startErr
}

func (s *diffTestServer) Fix(_ context.Context, req *pb.StartDiffFixRequest) (*emptypb.Empty, error) {
	s.recordRequest(req)
	return &emptypb.Empty{}, s.fixErr
}

func (s *diffTestServer) GetReport(_ context.Context, req *pb.DiffCheckRequest) (*pb.GetDiffCheckReportResponse, error) {
	s.recordRequest(req)
	return &pb.GetDiffCheckReportResponse{Check: s.report}, nil
}

func (s *diffTestServer) GetReportEntries(_ context.Context, req *pb.GetDiffCheckReportEntriesRequest) (*pb.GetDiffCheckReportEntriesResponse, error) {
	s.recordRequest(req)
	return &pb.GetDiffCheckReportEntriesResponse{
		Entries: s.entries,
	}, s.entriesErr
}

func (s *diffTestServer) DeleteReport(_ context.Context, req *pb.DiffCheckRequest) (*emptypb.Empty, error) {
	s.recordRequest(req)
	return &emptypb.Empty{}, s.deleteErr
}

func (s *diffTestServer) List(_ context.Context, req *emptypb.Empty) (*pb.ListDiffChecksResponse, error) {
	s.recordRequest(req)
	return &pb.ListDiffChecksResponse{Checks: s.checks}, nil
}

func (s *diffTestServer) recordRequest(req proto.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req)
}

func (s *diffTestServer) takeRequests() []proto.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	requests := s.requests
	s.requests = nil
	return requests
}
