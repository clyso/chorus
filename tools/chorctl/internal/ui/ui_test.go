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

package ui

import (
	"testing"

	"github.com/stretchr/testify/require"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func TestUpdateTable_ShowsFailedColumn(t *testing.T) {
	r := require.New(t)
	u := &UI{data: []*pb.Replication{{
		Id:            &pb.ReplicationID{User: "u", FromStorage: "a", ToStorage: "b"},
		InitObjFailed: 2,
	}}}
	u.updateTable(false)

	var titles []string
	for _, c := range u.table.Columns() {
		titles = append(titles, c.Title)
	}
	r.Equal([]string{"NAME", "PROGRESS", "OBJECTS", "EVENTS", "FAILED", "LAG", "PAUSED", "AGE"}, titles)
	r.Equal("objects=2", u.table.Rows()[0][4])
}
