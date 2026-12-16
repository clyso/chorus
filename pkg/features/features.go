/*
 * Copyright © 2023 Clyso GmbH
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

package features

import "context"

type Config struct {
	Versioning        bool `yaml:"versioning"`
	Tagging           bool `yaml:"tagging"`
	ACL               bool `yaml:"acl"`
	Lifecycle         bool `yaml:"lifecycle"`
	Policy            bool `yaml:"policy"`
	PreserveACLGrants bool `yaml:"preserveACLGrants"`
}

var val *Config

func Set(c *Config) {
	val = c
}

type ctxKey int

const (
	versioningKey ctxKey = iota
	taggingKey
	aclKey
	lifecycleKey
	policyKey
	preserveACLGrantsKey
)

func get(ctx context.Context, key ctxKey, global bool) bool {
	if v, ok := ctx.Value(key).(bool); ok {
		return v
	}
	return global
}

func Versioning(ctx context.Context) bool {
	return get(ctx, versioningKey, val.Versioning)
}

func SetVersioning(ctx context.Context, v bool) context.Context {
	return context.WithValue(ctx, versioningKey, v)
}

func Tagging(ctx context.Context) bool {
	return get(ctx, taggingKey, val.Tagging)
}

func SetTagging(ctx context.Context, v bool) context.Context {
	return context.WithValue(ctx, taggingKey, v)
}

func ACL(ctx context.Context) bool {
	return get(ctx, aclKey, val.ACL)
}

func SetACL(ctx context.Context, v bool) context.Context {
	return context.WithValue(ctx, aclKey, v)
}

func Lifecycle(ctx context.Context) bool {
	return get(ctx, lifecycleKey, val.Lifecycle)
}

func SetLifecycle(ctx context.Context, v bool) context.Context {
	return context.WithValue(ctx, lifecycleKey, v)
}

func Policy(ctx context.Context) bool {
	return get(ctx, policyKey, val.Policy)
}

func SetPolicy(ctx context.Context, v bool) context.Context {
	return context.WithValue(ctx, policyKey, v)
}

func PreserveACLGrants(ctx context.Context) bool {
	return get(ctx, preserveACLGrantsKey, val.PreserveACLGrants)
}

func SetPreserveACLGrants(ctx context.Context, v bool) context.Context {
	return context.WithValue(ctx, preserveACLGrantsKey, v)
}
