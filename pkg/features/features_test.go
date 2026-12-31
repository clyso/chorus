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

package features

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

func TestGetters_ValueSetInCtxElseGlobalConfig(t *testing.T) {
	type feature struct {
		get func(context.Context) bool
		set func(context.Context, bool) context.Context
	}
	features := map[string]feature{
		"versioning":          {Versioning, SetVersioning},
		"tagging":             {Tagging, SetTagging},
		"acl":                 {ACL, SetACL},
		"lifecycle":           {Lifecycle, SetLifecycle},
		"policy":              {Policy, SetPolicy},
		"preserve_acl_grants": {PreserveACLGrants, SetPreserveACLGrants},
	}
	tests := []struct {
		set    *bool
		name   string
		global bool
		want   bool
	}{
		{name: "not set, global true", global: true, want: true},
		{name: "not set, global false", global: false, want: false},
		{name: "set false, global true", set: new(false), global: true, want: false},
		{name: "set true, global false", set: new(true), global: false, want: true},
	}
	t.Cleanup(func() { Set(nil) })
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			g := tt.global
			Set(&Config{Versioning: g, Tagging: g, ACL: g, Lifecycle: g, Policy: g, PreserveACLGrants: g})
			for name, f := range features {
				ctx := t.Context()
				if tt.set != nil {
					ctx = f.set(ctx, *tt.set)
				}
				r.Equal(tt.want, f.get(ctx), name)
				for otherName, other := range features {
					if otherName != name {
						r.Equal(g, other.get(ctx), "setting %s does not change %s", name, otherName)
					}
				}
			}
		})
	}
}

func TestSSE(t *testing.T) {
	r := require.New(t)
	t.Cleanup(func() { Set(nil) })
	Set(&Config{SSE: dom.SSEModeAlways})
	r.Equal(dom.SSEModeAlways, SSE(t.Context()))
	r.Equal(dom.SSEModeNone, SSE(SetSSE(t.Context(), dom.SSEModeNone)), "explicit none overrides the global config")
}
