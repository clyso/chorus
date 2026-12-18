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

package api

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStripSentinels(t *testing.T) {
	tests := []struct {
		msg  string
		want string
	}{
		{"InvalidArg: user is required", "user is required"},
		{"unable to add: NotFound: bucket b not found", "unable to add: bucket b not found"},
		{"unable to get: NotFound", "unable to get: NotFound"},
		{"NotFound", "NotFound"},
		{"bucket MyNotFound: x not found", "bucket MyNotFound: x not found"},
		{"object key NotFound: x", "object key NotFound: x"},
	}
	for _, tt := range tests {
		t.Run(tt.msg, func(t *testing.T) {
			require.New(t).Equal(tt.want, stripSentinels(tt.msg))
		})
	}
}
