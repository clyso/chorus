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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	diffLocations   = `"locations":[{"storage":"src","bucket":"one"},{"storage":"dst","bucket":"one"}]`
	locationRequest = `{` + diffLocations + `}`
)

// Each invocation needs fresh Cobra state and may exit via logrus.Fatal.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "chorctl" {
		rootCmd.SetArgs(os.Args[2:])
		Execute()
		return
	}
	os.Exit(m.Run())
}

func newTestChorctl(t *testing.T, handler http.HandlerFunc) func(*testing.T, string) (string, error) {
	t.Helper()
	r := require.New(t)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	configFile := filepath.Join(t.TempDir(), "chorctl.yaml")
	r.NoError(os.WriteFile(configFile, []byte("{}\n"), 0600))

	return func(t *testing.T, command string) (string, error) {
		t.Helper()
		args := []string{"chorctl", "--config", configFile, "--address", server.URL, "--insecure=false"}
		cmd := exec.CommandContext(t.Context(), os.Args[0], append(args, strings.Fields(command)...)...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
}

func TestDiffCLIFlags(t *testing.T) {
	type request struct{ method, path, body string }
	requests := make(chan request, 1)
	run := newTestChorctl(t, func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
			return
		}
		select {
		case requests <- request{req.Method, req.URL.Path, string(body)}:
		default:
			t.Error("unexpected extra request to", req.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		if req.URL.Path == "/diff/report" {
			_, _ = io.WriteString(w, `{"check":{"ready":true,"consistent":true}}`)
		} else {
			_, _ = io.WriteString(w, "{}")
		}
	})

	for _, tc := range []struct{ args, path, body string }{
		{"diff check src:one dst:one -u alice", "/diff/start", `{` + diffLocations + `,"user":"alice"}`},
		{"diff check src:one dst:one -u alice -l", "/diff/start", `{` + diffLocations + `,"user":"alice","checkOnlyLastVersions":true}`},
		{"--user alice diff check src:one dst:one --last-versions-only", "/diff/start", `{` + diffLocations + `,"user":"alice","checkOnlyLastVersions":true}`},
		{"diff fix --source src:one dst:one", "/diff/fix", locationRequest},
		{"-u ignored diff report src:one dst:one", "/diff/report", locationRequest},
	} {
		t.Run(tc.args, func(t *testing.T) {
			r := require.New(t)
			out, err := run(t, tc.args)
			r.NoError(err, out)
			r.Len(requests, 1)
			req := <-requests
			r.Equal(http.MethodPost, req.method)
			r.Equal(tc.path, req.path)
			r.JSONEq(tc.body, req.body)
		})
	}

	for _, args := range []string{
		"diff fix -s src:one dst:one -u alice",
		"--user alice diff fix --source src:one dst:one",
		"diff fix --source src:one dst:one --user=",
	} {
		t.Run(args, func(t *testing.T) {
			r := require.New(t)
			out, err := run(t, args)
			r.Error(err)
			r.Contains(out, "omit --user")
			r.Contains(out, "user saved by diff check")
			r.Empty(requests)
		})
	}

	t.Run("help and completion", func(t *testing.T) {
		r := require.New(t)
		for _, sub := range []string{"fix", "report"} {
			help, err := run(t, "diff "+sub+" --help")
			r.NoError(err, help)
			completions, err := run(t, "__complete diff "+sub+" --u")
			r.NoError(err, completions)
			if sub == "fix" {
				r.NotContains(help, "-u, --user")
				r.NotContains(completions, "--user\t")
			} else {
				r.Contains(help, "-u, --user")
				r.Contains(completions, "--user\t")
			}
		}
		r.Empty(requests)
	})
}

func TestDiffCLIErrors(t *testing.T) {
	run := newTestChorctl(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/diff/start":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"code":6,"message":"AlreadyExists"}`)
		case "/diff/fix":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":5,"message":"NotFound","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"no saved diff report"}]}`)
		case "/diff/report":
			_, _ = io.WriteString(w, `{"check":{"ready":true}}`)
		case "/diff/report-entries":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":5,"message":"NotFound","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"storage missing from config"}]}`)
		case "/diff/delete":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"code":13,"message":"InternalError"}`)
		default:
			t.Error("unexpected request to", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})

	for _, tc := range []struct{ command, reason, context string }{
		{"diff check src:one dst:one -u alice", "chorctl diff report src:one dst:one", "chorctl diff recheck src:one dst:one"},
		{"diff fix -s src:one dst:one", "no saved diff report", "start diff fix for src:one dst:one"},
		{"diff report src:one dst:one", "storage missing from config", "get diff report entries for src:one dst:one"},
		{"diff purge src:one dst:one", "InternalError", "purge diff report for src:one dst:one"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			r := require.New(t)
			out, err := run(t, tc.command)
			r.Error(err)
			r.Contains(out, tc.reason)
			r.Contains(out, tc.context)
		})
	}
}
