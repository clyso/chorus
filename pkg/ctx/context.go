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

package ctx

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

type methodKey struct{}
type storTypeKey struct{}
type objectKey struct{}
type objectVerKey struct{}
type bucketKey struct{}
type storageKey struct{}
type flowKey struct{}
type traceKey struct{}
type userKey struct{}
type s3CredentialKey struct{}
type s3StreamKey struct{}
type routingPolicyKey struct{}
type replicationsKey struct{}
type replicationGenerationsKey struct{}
type inProgressZeroDowntimeKey struct{}
type replicationModeKey struct{}

type Flow string

const (
	Event     Flow = "event"
	Migration Flow = "migration"
	Api       Flow = "api"
)

func SetMethod(ctx context.Context, in s3.Method) context.Context {
	return context.WithValue(ctx, methodKey{}, in)
}

func GetMethod(ctx context.Context) s3.Method {
	res, _ := ctx.Value(methodKey{}).(s3.Method)
	return res
}

func SetSwiftMethod(ctx context.Context, in swift.Method) context.Context {
	return context.WithValue(ctx, methodKey{}, in)
}

func GetSwiftMethod(ctx context.Context) swift.Method {
	res, _ := ctx.Value(methodKey{}).(swift.Method)
	return res
}

func SetStorType(ctx context.Context, in dom.StorageType) context.Context {
	return context.WithValue(ctx, storTypeKey{}, in)
}

func GetStorType(ctx context.Context) dom.StorageType {
	res, _ := ctx.Value(storTypeKey{}).(dom.StorageType)
	return res
}

func SetObject(ctx context.Context, in string) context.Context {
	if in == "" {
		zerolog.Ctx(ctx).Warn().Msg("ignore: trying to set empty object to ctx")
		return ctx
	}
	if prev := GetObject(ctx); prev != "" {
		zerolog.Ctx(ctx).Warn().Msgf("cannot set object %s, ctx already contains object %s", in, prev)
		return ctx
	}
	return context.WithValue(ctx, objectKey{}, in)
}

func GetObject(ctx context.Context) string {
	res, _ := ctx.Value(objectKey{}).(string)
	return res
}

func SetObjectVer(ctx context.Context, in string) context.Context {
	if in == "" {
		return ctx
	}
	if prev := GetObjectVer(ctx); prev != "" {
		zerolog.Ctx(ctx).Warn().Msgf("cannot set object version %s, ctx already contains version %s", in, prev)
		return ctx
	}
	return context.WithValue(ctx, objectVerKey{}, in)
}

func GetObjectVer(ctx context.Context) string {
	res, _ := ctx.Value(objectVerKey{}).(string)
	return res
}

func SetBucket(ctx context.Context, in string) context.Context {
	if in == "" {
		zerolog.Ctx(ctx).Warn().Msg("ignore: trying to set empty bucket to ctx")
		return ctx
	}
	if prev := GetBucket(ctx); prev != "" && prev != in {
		zerolog.Ctx(ctx).Warn().Msgf("cannot set bucket %s, ctx already contains bucket %s", in, prev)
		return ctx
	}
	return context.WithValue(ctx, bucketKey{}, in)
}

func GetBucket(ctx context.Context) string {
	res, _ := ctx.Value(bucketKey{}).(string)
	return res
}

func SetStorage(ctx context.Context, in string) context.Context {
	if in == "" {
		zerolog.Ctx(ctx).Warn().Msg("ignore: trying to set empty storage to ctx")
		return ctx
	}
	if prev := GetStorage(ctx); prev != "" {
		zerolog.Ctx(ctx).Warn().Msgf("cannot set storage %s, ctx already contains storage %s", in, prev)
		return ctx
	}
	return context.WithValue(ctx, storageKey{}, in)
}

func GetStorage(ctx context.Context) string {
	res, _ := ctx.Value(storageKey{}).(string)
	return res
}

func SetFlow(ctx context.Context, in Flow) context.Context {
	return context.WithValue(ctx, flowKey{}, in)
}

func GetFlow(ctx context.Context) Flow {
	res, _ := ctx.Value(flowKey{}).(Flow)
	return res
}

func SetTraceID(ctx context.Context, in string) context.Context {
	return context.WithValue(ctx, traceKey{}, in)
}

func GetTraceID(ctx context.Context) string {
	res, _ := ctx.Value(traceKey{}).(string)
	return res
}

func SetUser(ctx context.Context, u string) context.Context {
	if u == "" {
		zerolog.Ctx(ctx).Warn().Msg("ignore: trying to set empty user to ctx")
		return ctx
	}
	if prev := GetUser(ctx); prev != "" && prev != u {
		zerolog.Ctx(ctx).Warn().Msgf("cannot set user %s, ctx already contains user %s", u, prev)
		return ctx
	}
	return context.WithValue(ctx, userKey{}, u)
}

func GetUser(ctx context.Context) string {
	k, _ := ctx.Value(userKey{}).(string)
	return k
}

func SetS3Credential(ctx context.Context, name string) context.Context {
	return context.WithValue(ctx, s3CredentialKey{}, name)
}

func GetS3Identity(ctx context.Context) s3.Identity {
	name, _ := ctx.Value(s3CredentialKey{}).(string)
	return s3.Identity{
		User:       GetUser(ctx),
		Credential: name,
	}
}

// S3StreamSigning lets the forwarder re-sign an upload and check its final
// frame even when middleware wraps the body. Keep the keys with the reader.
type S3StreamSigning struct {
	Resign   func(http.Header, string) error
	Complete func() bool
}

func SetS3StreamSigning(ctx context.Context, stream *s3.SignedStream) context.Context {
	return context.WithValue(ctx, s3StreamKey{}, &S3StreamSigning{
		Resign:   stream.Resign,
		Complete: stream.Complete,
	})
}

func GetS3StreamSigning(ctx context.Context) *S3StreamSigning {
	signing, _ := ctx.Value(s3StreamKey{}).(*S3StreamSigning)
	return signing
}

func GetRoutingPolicy(ctx context.Context) string {
	p, _ := ctx.Value(routingPolicyKey{}).(string)
	if p == "" {
		// should never happen. Panic to catch in e2e tests
		panic("policy is not set in context")
	}
	return p
}

func SetRoutingPolicy(ctx context.Context, p string) context.Context {
	if p == "" {
		// should never happen. Panic to catch in e2e tests
		panic("cannot set empty RouteToStorage to ctx")
	}
	if prev, _ := ctx.Value(routingPolicyKey{}).(string); prev != "" {
		// should never happen
		zerolog.Ctx(ctx).Error().Msgf("overwrite ctx routing policy with %s, ctx already contains policy %s", p, prev)
	}
	return context.WithValue(ctx, routingPolicyKey{}, p)
}

func GetReplications(ctx context.Context) []entity.UniversalReplicationID {
	r, _ := ctx.Value(replicationsKey{}).([]entity.UniversalReplicationID)
	return r
}

func SetReplications(ctx context.Context, r []entity.UniversalReplicationID) context.Context {
	return context.WithValue(ctx, replicationsKey{}, r)
}

func GetReplicationGeneration(ctx context.Context, id entity.UniversalReplicationID) int64 {
	return GetReplicationGenerations(ctx)[id]
}

func GetReplicationGenerations(ctx context.Context) map[entity.UniversalReplicationID]int64 {
	gens, _ := ctx.Value(replicationGenerationsKey{}).(map[entity.UniversalReplicationID]int64)
	return gens
}

func SetReplicationGenerations(ctx context.Context, gens map[entity.UniversalReplicationID]int64) context.Context {
	return context.WithValue(ctx, replicationGenerationsKey{}, gens)
}

func GetInProgressZeroDowntime(ctx context.Context) *entity.ReplicationSwitchInfo {
	r, _ := ctx.Value(inProgressZeroDowntimeKey{}).(*entity.ReplicationSwitchInfo)
	return r
}

func SetInProgressZeroDowntime(ctx context.Context, r entity.ReplicationSwitchInfo) context.Context {
	if r.MultipartTTL == 0 {
		panic("cannot set empty in progress zero downtime switch info to ctx")
	}
	return context.WithValue(ctx, inProgressZeroDowntimeKey{}, &r)
}

func GetReplicationMode(ctx context.Context) entity.ReplicationMode {
	mode, _ := ctx.Value(replicationModeKey{}).(entity.ReplicationMode)
	return mode
}

func SetReplicationMode(ctx context.Context, mode entity.ReplicationMode) context.Context {
	return context.WithValue(ctx, replicationModeKey{}, mode)
}
