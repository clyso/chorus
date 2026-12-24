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

package entity

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReplicationStatusExtended_IsTimeToRestart(t *testing.T) {
	const daily = "0 1 * * *"
	day := func(d, hour int) time.Time { return time.Date(2026, 3, d, hour, 0, 0, 0, time.Local) }
	now := day(10, 12)
	TimeNow = func() time.Time { return now }
	t.Cleanup(func() { TimeNow = time.Now })

	tests := []struct {
		schedule    *string
		restartedAt *time.Time
		createdAt   time.Time
		name        string
		listing     int
		copying     int
		paused      bool
		archived    bool
		mode        ReplicationMode
		want        bool
		wantErr     bool
	}{
		{name: "no schedule", createdAt: day(1, 0)},
		{name: "tick passed since creation", schedule: new(daily), createdAt: day(10, 0), want: true},
		{name: "no tick since creation", schedule: new(daily), createdAt: day(10, 2)},
		{name: "created at the tick", schedule: new(daily), createdAt: day(10, 1)},
		{name: "no tick since restart", schedule: new(daily), createdAt: day(1, 0), restartedAt: new(day(10, 1))},
		{name: "tick passed since restart", schedule: new(daily), createdAt: day(1, 0), restartedAt: new(day(9, 1)), want: true},
		{name: "created after restart time", schedule: new(daily), createdAt: day(10, 2), restartedAt: new(day(1, 0))},
		{name: "paused", schedule: new(daily), createdAt: day(1, 0), paused: true},
		{name: "archived", schedule: new(daily), createdAt: day(1, 0), archived: true},
		{name: "restore mode", schedule: new(daily), createdAt: day(1, 0), mode: ModeRestore},
		{name: "listing", schedule: new(daily), createdAt: day(1, 0), listing: 1, copying: 1},
		{name: "only copy tasks left", schedule: new(daily), createdAt: day(1, 0), copying: 1, want: true},
		{name: "invalid cron", schedule: new("invalid"), createdAt: day(1, 0), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			status := ReplicationStatusExtended{
				ReplicationStatus:    &ReplicationStatus{Schedule: tt.schedule, CreatedAt: tt.createdAt, InitStartedAt: tt.restartedAt, IsArchived: tt.archived, Mode: tt.mode},
				IsPaused:             tt.paused,
				InitMigrationListing: QueueStats{Unprocessed: tt.listing},
				InitMigration:        QueueStats{Unprocessed: tt.copying},
			}
			got, err := status.IsTimeToRestart()
			r.Equal(tt.wantErr, err != nil)
			r.Equal(tt.want, got)
		})
	}
}
