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
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const maxPastRuns = 10

// historyEntry is the format of init_history in the Chorus API.
var historyEntry = regexp.MustCompile(
	`^mode: (migration|backup|restore), started_at: (\S+), init_done_at: (\S*), init_obj_failed: (\d+), init_list_failed: (\d+)$`)

var historyModes = map[string]v1alpha1.RunMode{
	"migration": v1alpha1.RunMigration,
	"backup":    v1alpha1.RunBackup,
	"restore":   v1alpha1.RunRestore,
}

func parseRun(entry string) (v1alpha1.Run, error) {
	unknown := func(err error) (v1alpha1.Run, error) {
		return v1alpha1.Run{}, &conditionError{reason: reasonChorusError, message: fmt.Sprintf(
			"unknown format of a past run in Chorus, the versions of the operator and Chorus must be the same: %q: %v", entry, err)}
	}
	fields := historyEntry.FindStringSubmatch(entry)
	if fields == nil {
		return unknown(fmt.Errorf("must match %s", historyEntry))
	}
	run := v1alpha1.Run{Mode: historyModes[fields[1]]}
	startedAt, err := time.Parse(time.RFC3339, fields[2])
	if err != nil {
		return unknown(err)
	}
	run.StartedAt = metav1.NewTime(startedAt)
	if fields[3] != "" {
		doneAt, err := time.Parse(time.RFC3339, fields[3])
		if err != nil {
			return unknown(err)
		}
		run.DoneAt = new(metav1.NewTime(doneAt))
	}
	if run.ObjectsFailed, err = strconv.ParseInt(fields[4], 10, 64); err != nil {
		return unknown(err)
	}
	if run.ListingsFailed, err = strconv.ParseInt(fields[5], 10, 64); err != nil {
		return unknown(err)
	}
	return run, nil
}

func currentRun(info *pb.Replication) v1alpha1.Run {
	run := v1alpha1.Run{
		Mode:           v1alpha1.RunMigration,
		StartedAt:      metav1.NewTime(info.InitStartedAt.AsTime().Truncate(time.Second)),
		ObjectsFailed:  info.InitObjFailed,
		ListingsFailed: info.InitListFailed,
	}
	switch info.Mode {
	case pb.ReplicationMode_MODE_BACKUP:
		run.Mode = v1alpha1.RunBackup
	case pb.ReplicationMode_MODE_RESTORE:
		run.Mode = v1alpha1.RunRestore
	}
	// not IsInitDone: it is also true for a moment while a run is being restarted
	if info.InitDoneAt != nil {
		run.DoneAt = new(metav1.NewTime(info.InitDoneAt.AsTime().Truncate(time.Second)))
	}
	return run
}

func runState(run v1alpha1.Run) v1alpha1.RunState {
	switch {
	case run.DoneAt == nil:
		return v1alpha1.RunRunning
	case run.ObjectsFailed == 0 && run.ListingsFailed == 0:
		return v1alpha1.RunSucceeded
	default:
		return v1alpha1.RunFailed
	}
}

func updateRuns(repl *v1alpha1.Replication, info *pb.Replication) error {
	if info == nil {
		repl.Status.CurrentRun = nil
		repl.Status.PastRuns = nil
		repl.Status.LastSuccessfulBackup = nil
		return nil
	}
	past := make([]v1alpha1.Run, len(info.InitHistory))
	for i, entry := range info.InitHistory {
		var err error
		if past[i], err = parseRun(entry); err != nil {
			return err
		}
	}
	slices.Reverse(past)
	current := currentRun(info)
	repl.Status.CurrentRun = &v1alpha1.CurrentRun{Run: current, State: runState(current), ObjectsPending: info.InitObjListed - info.InitObjDone}
	repl.Status.PastRuns = past[:min(len(past), maxPastRuns)]
	repl.Status.LastSuccessfulBackup = nil
	for _, run := range append([]v1alpha1.Run{current}, past...) {
		if run.Mode == v1alpha1.RunBackup && runState(run) == v1alpha1.RunSucceeded {
			repl.Status.LastSuccessfulBackup = &run.StartedAt
			break
		}
	}
	return nil
}
