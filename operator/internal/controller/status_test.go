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
package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func day(n int) time.Time {
	return time.Date(2026, 1, n, 1, 0, 0, 0, time.UTC)
}

func pastRun(mode string, startedAt time.Time, isDone bool, objectsFailed, listingsFailed int) string {
	doneAt := ""
	if isDone {
		doneAt = startedAt.Add(time.Hour).Format(time.RFC3339)
	}
	return fmt.Sprintf("mode: %s, started_at: %s, init_done_at: %s, init_obj_failed: %d, init_list_failed: %d",
		mode, startedAt.Format(time.RFC3339), doneAt, objectsFailed, listingsFailed)
}

// replicationInfo has a current run that was started on the given day and is not done.
func replicationInfo(startedAt int, history ...string) *pb.Replication {
	return &pb.Replication{
		Mode:          pb.ReplicationMode_MODE_BACKUP,
		CreatedAt:     timestamppb.New(day(1)),
		InitStartedAt: timestamppb.New(day(startedAt)),
		InitHistory:   history,
		Opts:          &pb.ReplicationOpts{},
	}
}

func doneInfo(startedAt int, history ...string) *pb.Replication {
	info := replicationInfo(startedAt, history...)
	info.IsInitDone = true
	info.InitDoneAt = timestamppb.New(day(startedAt).Add(time.Hour))
	return info
}

func TestUpdateRuns(t *testing.T) {
	failed := func(startedAt int, history ...string) *pb.Replication {
		info := doneInfo(startedAt, history...)
		info.InitObjFailed = 1
		return info
	}
	restored := doneInfo(5, pastRun("backup", day(3), true, 0, 0), pastRun("restore", day(4), true, 0, 0))
	restored.Mode = pb.ReplicationMode_MODE_RESTORE
	listingFailed := doneInfo(5)
	listingFailed.InitListFailed = 1
	// Restart removes the listing tasks before it starts the new run
	restarting := replicationInfo(5)
	restarting.IsInitDone = true

	tests := map[string]struct {
		info      *pb.Replication
		want      int
		wantState v1alpha1.RunState
	}{
		"current run":                  {info: doneInfo(5, pastRun("backup", day(4), true, 0, 0)), want: 5, wantState: v1alpha1.RunSucceeded},
		"current run is not done":      {info: replicationInfo(5, pastRun("backup", day(4), true, 0, 0)), want: 4, wantState: v1alpha1.RunRunning},
		"current run is restarted now": {info: restarting, wantState: v1alpha1.RunRunning},
		"failed and interrupted runs": {info: failed(6,
			pastRun("backup", day(2), true, 0, 0), pastRun("backup", day(3), true, 1, 0),
			pastRun("backup", day(4), true, 0, 1), pastRun("backup", day(5), false, 0, 0)), want: 2, wantState: v1alpha1.RunFailed},
		"restore runs":        {info: restored, want: 3, wantState: v1alpha1.RunSucceeded},
		"failed listing":      {info: listingFailed, wantState: v1alpha1.RunFailed},
		"missing replication": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			repl := &v1alpha1.Replication{Spec: v1alpha1.ReplicationSpec{Mode: v1alpha1.ModeBackup}}
			r.NoError(updateRuns(repl, tt.info))
			if tt.wantState == "" {
				r.Nil(repl.Status.CurrentRun)
			} else {
				r.Equal(tt.wantState, repl.Status.CurrentRun.State)
			}
			if tt.want == 0 {
				r.Nil(repl.Status.LastSuccessfulBackup)
				return
			}
			r.NotNil(repl.Status.LastSuccessfulBackup)
			r.Equal(day(tt.want), repl.Status.LastSuccessfulBackup.UTC())
		})
	}
}

func TestPastRuns(t *testing.T) {
	r := require.New(t)
	var history []string
	for i := 2; i < 20; i++ {
		history = append(history, pastRun("backup", day(i), true, 1, 2))
	}
	repl := &v1alpha1.Replication{Spec: v1alpha1.ReplicationSpec{Mode: v1alpha1.ModeBackup}}
	r.NoError(updateRuns(repl, doneInfo(20, history...)))
	r.Len(repl.Status.PastRuns, maxPastRuns)
	r.Equal(v1alpha1.Run{
		Mode: v1alpha1.RunBackup, StartedAt: metav1.NewTime(day(19)), DoneAt: new(metav1.NewTime(day(19).Add(time.Hour))),
		ObjectsFailed: 1, ListingsFailed: 2,
	}, repl.Status.PastRuns[0])
}

func TestParseRun_unknown_format(t *testing.T) {
	valid := pastRun("backup", day(1), true, 0, 0)
	_, err := parseRun(valid)
	require.NoError(t, err)
	for _, entry := range []string{
		"", valid + ", new: 1", strings.Replace(valid, "backup", "copy", 1), strings.Replace(valid, "2026-", "", 1), strings.Replace(valid, "T02", "", 1),
	} {
		_, err := parseRun(entry)
		require.Error(t, err, "%q", entry)
	}
}

type fakePolicy struct {
	pb.PolicyClient
	errs  map[string]codes.Code
	calls []string
	info  *pb.Replication
}

func (f *fakePolicy) call(name string) (*emptypb.Empty, error) {
	f.calls = append(f.calls, name)
	if code, ok := f.errs[name]; ok {
		return nil, status.Error(code, "failed by the test")
	}
	return &emptypb.Empty{}, nil
}

func (f *fakePolicy) RestoreReplication(_ context.Context, req *pb.RestoreReplicationRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	return f.call(fmt.Sprintf("restore force=%t", req.Force))
}

func (f *fakePolicy) EndRestore(_ context.Context, req *pb.EndRestoreRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	return f.call(fmt.Sprintf("end force=%t", req.Force))
}

func (f *fakePolicy) RestartReplication(context.Context, *pb.ReplicationID, ...grpc.CallOption) (*emptypb.Empty, error) {
	return f.call("restart")
}

func (f *fakePolicy) PauseReplication(context.Context, *pb.ReplicationID, ...grpc.CallOption) (*emptypb.Empty, error) {
	return f.call("pause")
}

func (f *fakePolicy) UpdateReplicationOptions(_ context.Context, req *pb.UpdateReplicationOptionsRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.info.Opts = req.Opts
	return f.call("update")
}

// GetReplication fails after the first other call.
func (f *fakePolicy) GetReplication(context.Context, *pb.ReplicationID, ...grpc.CallOption) (*pb.Replication, error) {
	if len(f.calls) > 0 {
		return nil, status.Error(codes.Unavailable, "failed by the test")
	}
	return f.info, nil
}

func TestSyncReplication_unknown_run_after_restart(t *testing.T) {
	r := require.New(t)
	policy := &fakePolicy{info: doneInfo(5)}
	reconciler := &ReplicationReconciler{Policy: policy}
	e := testEnv{namespace: "backups"}
	repl := e.newReplication("photos", "photos")
	r.NoError(reconciler.syncReplication(t.Context(), repl, credentials{}, false))
	r.Equal(v1alpha1.RunSucceeded, repl.Status.CurrentRun.State)

	repl.Annotations = map[string]string{restartAnnotation: "1"}
	err := reconciler.syncReplication(t.Context(), repl, credentials{}, false)
	r.Equal(codes.Unavailable, status.Code(err))
	r.Equal([]string{"restart"}, policy.calls)
	r.Equal("1", repl.Status.LastHandledRestart, "the run must not be started again")
	r.Nil(repl.Status.CurrentRun, "the previous run must not look like the new one")
	r.NotNil(repl.Status.LastSuccessfulBackup)
}

func TestSyncSettings_sse(t *testing.T) {
	r := require.New(t)
	info := doneInfo(5)
	info.Opts = &pb.ReplicationOpts{}
	policy := &fakePolicy{info: info}
	reconciler := &ReplicationReconciler{Policy: policy}
	repl := &v1alpha1.Replication{Spec: v1alpha1.ReplicationSpec{Options: &v1alpha1.ReplicationOptions{}}}
	for _, tt := range []struct {
		mode v1alpha1.SSEMode
		want *pb.SSEMode
	}{
		{v1alpha1.SSENone, pb.SSEMode_SSE_MODE_NONE.Enum()},
		{v1alpha1.SSECopy, pb.SSEMode_SSE_MODE_COPY.Enum()},
		{v1alpha1.SSEAlways, pb.SSEMode_SSE_MODE_ALWAYS.Enum()},
		{"", nil},
	} {
		policy.calls = nil
		repl.Spec.Options.SSE = tt.mode
		r.NoError(reconciler.syncSettings(t.Context(), repl, info))
		r.Equal(tt.want, info.Opts.Sse, "sse %q", tt.mode)
		r.NoError(reconciler.syncSettings(t.Context(), repl, info))
		r.Equal([]string{"update"}, policy.calls, "sse %q is updated only once", tt.mode)
	}
}

func TestApplySpec_run(t *testing.T) {
	restoring := func(listingsFailed int64) *pb.Replication {
		info := doneInfo(5)
		info.Mode = pb.ReplicationMode_MODE_RESTORE
		info.InitListFailed = listingsFailed
		return info
	}
	tests := map[string]struct {
		info        *pb.Replication
		restore     *v1alpha1.Restore
		restart     bool
		errs        map[string]codes.Code
		wantCalls   []string
		wantErr     codes.Code
		wantStarted bool
	}{
		"restore": {info: doneInfo(5), restore: &v1alpha1.Restore{Active: true, Force: true}, restart: true,
			wantCalls: []string{"restore force=true"}, wantStarted: true},
		"rejected restore": {info: doneInfo(5), restore: &v1alpha1.Restore{Active: true}, restart: true,
			errs: map[string]codes.Code{"restore force=false": codes.InvalidArgument}, wantErr: codes.InvalidArgument,
			wantCalls: []string{"restore force=false"}},
		"rejected restore with force": {info: doneInfo(5), restore: &v1alpha1.Restore{Active: true, Force: true},
			errs:    map[string]codes.Code{"restore force=true": codes.InvalidArgument, "pause": codes.ResourceExhausted},
			wantErr: codes.InvalidArgument, wantCalls: []string{"restore force=true", "pause"}},
		"inactive restore":           {info: doneInfo(5), restore: &v1alpha1.Restore{Force: true}},
		"failed run is not repeated": {info: restoring(1), restore: &v1alpha1.Restore{Active: true}},
		"force added to a restore":   {info: restoring(0), restore: &v1alpha1.Restore{Active: true, Force: true}},
		"end of a restore": {info: restoring(0), restore: &v1alpha1.Restore{Force: true},
			wantCalls: []string{"end force=false"}, wantStarted: true},
		"end of a restore with failures": {info: restoring(1),
			errs: map[string]codes.Code{"end force=false": codes.InvalidArgument}, wantErr: codes.InvalidArgument,
			wantCalls: []string{"end force=false"}},
		"restart of a restore with failures before its end": {info: restoring(1), restart: true,
			errs: map[string]codes.Code{"end force=false": codes.InvalidArgument}, wantErr: codes.InvalidArgument,
			wantCalls: []string{"end force=false", "restart"}, wantStarted: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			policy := &fakePolicy{errs: tt.errs}
			reconciler := &ReplicationReconciler{Policy: policy}
			repl := &v1alpha1.Replication{Spec: v1alpha1.ReplicationSpec{Mode: v1alpha1.ModeBackup, Restore: tt.restore}}
			if tt.restart {
				repl.Annotations = map[string]string{restartAnnotation: "1"}
			}
			isStarted, err := reconciler.applySpec(t.Context(), repl, tt.info, credentials{}, false)
			r.Equal(tt.wantErr, status.Code(err))
			r.Equal(tt.wantCalls, policy.calls)
			r.Equal(tt.wantStarted, isStarted)
		})
	}
}
