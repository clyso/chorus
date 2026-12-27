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

package handler

import (
	"context"
	"testing"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

func TestSyncHandlers_SkipOffOptionBeforeRateLimitAndLock(t *testing.T) {
	t.Cleanup(func() { features.Set(nil) })
	cases := map[string]struct {
		global *features.Config
		ctx    func(context.Context) context.Context
	}{
		"global off": {
			global: &features.Config{Tagging: false, ACL: false},
			ctx:    func(ctx context.Context) context.Context { return ctx },
		},
		"global on, replication off": {
			global: &features.Config{Tagging: true, ACL: true},
			ctx: func(ctx context.Context) context.Context {
				return features.SetACL(features.SetTagging(ctx, false), false)
			},
		},
	}
	s := &svc{}
	handlers := map[string]func(context.Context, *asynq.Task, copy.Options) error{
		tasks.TypeBucketSyncTags: s.HandleBucketTags,
		tasks.TypeObjectSyncTags: s.HandleObjectTags,
		tasks.TypeBucketSyncACL:  s.HandleBucketACL,
		tasks.TypeObjectSyncACL:  s.HandleObjectACL,
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			features.Set(c.global)
			for taskType, handle := range handlers {
				t.Run(taskType, func(t *testing.T) {
					r := require.New(t)
					r.NotPanics(func() {
						r.NoError(handle(c.ctx(t.Context()), asynq.NewTask(taskType, []byte("{}")), copy.Options{}))
					}, "zero svc has no rate limiter, clients or lockers: a handler with its option off must return before using them")
				})
			}
		})
	}
}
