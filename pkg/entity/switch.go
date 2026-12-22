// Copyright 2025 Clyso GmbH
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

package entity

import (
	"fmt"
	"time"

	"github.com/adhocore/gronx"
)

var (
	// TimeNow is a function to get current time
	// it is a variable so that it can be mocked in tests
	TimeNow = time.Now
)

type ReplicationSwitchStatus string

const (
	// StatusNotStarted means that switch donwntime is not started yet
	// Relevant only for downtime switches
	StatusNotStarted ReplicationSwitchStatus = "not_started"
	// StatusInProgress means that downtime is started, bucket is blocked until task queue is drained or timeout
	StatusInProgress ReplicationSwitchStatus = "in_progress"
	// StatusCheckInProgress means that task queue is drained and bucket is blocked until src and dst bucket contents will be checked
	// Relevant only for downtime switches
	StatusCheckInProgress ReplicationSwitchStatus = "check_in_progress"
	// StatusDone means that switch is successfully finished and data is routed to new bucket.
	StatusDone ReplicationSwitchStatus = "done"
	// StatusError means that switch was aborted due to error
	// Relevant only for downtime switches
	StatusError ReplicationSwitchStatus = "error"
	// StatusSkipped means that switch attempt was skipped because conditions were not met
	// Relevant only for downtime switches
	StatusSkipped ReplicationSwitchStatus = "skipped"
)

func (s *ReplicationSwitchStatus) UnmarshalBinary(data []byte) error {
	*s = ReplicationSwitchStatus(data)
	return nil
}

func (s ReplicationSwitchStatus) MarshalBinary() (data []byte, err error) {
	return []byte(s), nil
}

type ReplicationSwitchZeroDowntimeOpts struct {
	MultipartTTL time.Duration `redis:"multipartTTL,omitempty"`
}

type ReplicationSwitchDowntimeOpts struct {
	Cron                *string       `redis:"cron,omitempty"`
	StartAt             *time.Time    `redis:"startAt,omitempty"`
	MaxEventLag         *uint32       `redis:"maxEventLag,omitempty"`
	MaxDuration         time.Duration `redis:"maxDuration,omitempty"`
	StartOnInitDone     bool          `redis:"onInitDone"`
	SkipBucketCheck     bool          `redis:"skipBucketCheck,omitempty"`
	ContinueReplication bool          `redis:"continueReplication,omitempty"`
}

func (w *ReplicationSwitchDowntimeOpts) GetCron() (string, bool) {
	if w != nil && w.Cron != nil && *w.Cron != "" {
		return *w.Cron, true
	}
	return "", false
}

func (w *ReplicationSwitchDowntimeOpts) GetStartAt() (time.Time, bool) {
	if w != nil && w.StartAt != nil && !w.StartAt.IsZero() {
		return *w.StartAt, true
	}
	return time.Time{}, false
}

func (w *ReplicationSwitchDowntimeOpts) GetMaxEventLag() (uint32, bool) {
	if w != nil && w.MaxEventLag != nil {
		return *w.MaxEventLag, true
	}
	return 0, false
}

func (w *ReplicationSwitchDowntimeOpts) GetMaxDuration() (time.Duration, bool) {
	if w != nil && w.MaxDuration > 0 {
		return w.MaxDuration, true
	}
	return 0, false
}

// Contains all information about replication switch including its configuration and current status.
type ReplicationSwitchInfo struct {
	// Time of switch creation
	CreatedAt time.Time `redis:"createdAt"`
	// Time of last switch was in progress
	LastStartedAt *time.Time `redis:"startedAt,omitempty"`
	// Time of last switch was done
	DoneAt *time.Time `redis:"doneAt,omitempty"`
	// Options for downtime switch
	ReplicationSwitchDowntimeOpts
	// ID of replication policy of this switch
	ReplicationIDStr string `redis:"replicationID"`
	// Last status of switch
	LastStatus ReplicationSwitchStatus `redis:"lastStatus,omitempty"`
	// History of switch status changes
	History []string `redis:"-"`
	// Options for zero downtime switch
	ReplicationSwitchZeroDowntimeOpts
}

func (s *ReplicationSwitchInfo) ReplicationID() UniversalReplicationID {
	id, err := UniversalIDFromString(s.ReplicationIDStr)
	if err != nil {
		panic(fmt.Sprintf("invalid replication ID stored in switch info: %q", s.ReplicationIDStr))
	}
	return id
}

func (s *ReplicationSwitchInfo) SetReplicationID(id UniversalReplicationID) {
	s.ReplicationIDStr = id.AsString()
}

func (s *ReplicationSwitchInfo) Validate() error {
	if s.ReplicationIDStr == "" {
		return fmt.Errorf("replicationID is required")
	}
	replID := s.ReplicationID()
	if err := replID.Validate(); err != nil {
		return fmt.Errorf("invalid replicationID: %w", err)
	}
	if s.CreatedAt.IsZero() {
		return fmt.Errorf("createdAt is required")
	}
	return nil
}

func (s *ReplicationSwitchInfo) IsZeroDowntime() bool {
	return s.MultipartTTL > 0
}

func (s *ReplicationSwitchInfo) GetLastStartAt() (time.Time, bool) {
	if s != nil && s.LastStartedAt != nil && !s.LastStartedAt.IsZero() {
		return *s.LastStartedAt, true
	}
	return time.Time{}, false
}

func (s *ReplicationSwitchInfo) IsTimeToStart() (bool, error) {
	cron, cronSet := s.GetCron()
	startAt, startSet := s.GetStartAt()
	if !cronSet && !startSet {
		// start now
		return true, nil
	}
	// only cron or startAt can be set, not both
	if cronSet && startSet {
		return false, fmt.Errorf("only one of cron or startAt can be set")
	}
	// handle startAt:
	if startSet {
		return startAt.Before(TimeNow()), nil
	}

	// handle cron:
	// calculate next tick after last cron execution
	prevStart, hadStart := s.GetLastStartAt()
	if hadStart {
		// non-inclusive: skip the tick of the last start. gronx matches 5-field
		// expressions at minute precision, so prevStart+1s would hit the same tick.
		return isCronTickPassed(cron, prevStart)
	}
	// if it is first execution, calculate next tick from switch creation time
	// first tick at or after creation, with second precision: inclusive mode would
	// match the creation minute itself for 5-field expressions.
	return isCronTickPassed(cron, s.CreatedAt.Add(-time.Second))
}

// isCronTickPassed tells whether the first cron tick after the given time, not inclusive, is not in the future.
func isCronTickPassed(cron string, after time.Time) (bool, error) {
	nextTick, err := gronx.NextTickAfter(cron, after, false)
	if err != nil {
		return false, err
	}
	return nextTick.Compare(TimeNow()) <= 0, nil
}
