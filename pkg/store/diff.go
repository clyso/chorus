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

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
)

const diffMatchSetPrefix = "cc:matched"

func TokensToEmptyStructConverter(tokens []string) (struct{}, error) {
	return struct{}{}, nil
}

func EmptyStructToTokensConverter(id struct{}) ([]string, error) {
	return []string{}, nil
}

func DiffIDToStringConverter(value entity.DiffID) (string, error) {
	bytes, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("unable to serialize diff id: %w", err)
	}
	return string(bytes), nil
}

func StringToDiffIDConverter(value string) (entity.DiffID, error) {
	var result entity.DiffID
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		var noVal entity.DiffID
		return noVal, fmt.Errorf("unable to deserialize diff id: %w", err)
	}
	return result, nil
}

type DiffIDStore struct {
	RedisIDKeySet[struct{}, entity.DiffID]
}

func NewDiffIDStore(client redis.Cmdable) *DiffIDStore {
	return &DiffIDStore{
		*NewRedisIDKeySet(client, "cc:id",
			EmptyStructToTokensConverter, TokensToEmptyStructConverter,
			DiffIDToStringConverter, StringToDiffIDConverter),
	}
}

func (r *DiffIDStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffIDStore {
	return NewDiffIDStore(exec.Get())
}

func TokensToDiffIDConverter(tokens []string) (entity.DiffID, error) {
	return StringToDiffIDConverter(tokens[0])
}

func DiffIDToTokensConverter(id entity.DiffID) ([]string, error) {
	token, err := DiffIDToStringConverter(id)
	if err != nil {
		return nil, err
	}
	return StringToSingleTokenConverter(token)
}

func DiffSettingsToStringConverter(value entity.DiffSettings) (string, error) {
	bytes, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("unable to serialize diff settings: %w", err)
	}
	return string(bytes), nil
}

func StringToDiffSettingsConverter(value string) (entity.DiffSettings, error) {
	var result entity.DiffSettings
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		var noVal entity.DiffSettings
		return noVal, fmt.Errorf("unable to deserialize diff set entry: %w", err)
	}
	return result, nil
}

type DiffSettingsStore struct {
	RedisIDKeyValue[entity.DiffID, entity.DiffSettings]
}

func NewDiffSettingsStore(client redis.Cmdable) *DiffSettingsStore {
	return &DiffSettingsStore{
		*NewRedisIDKeyValue(client, "cc:settings",
			DiffIDToTokensConverter, TokensToDiffIDConverter,
			DiffSettingsToStringConverter, StringToDiffSettingsConverter),
	}
}

func (r *DiffSettingsStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffSettingsStore {
	return NewDiffSettingsStore(exec.Get())
}

func TokensToDiffObjectIDConverter(tokens []string) (entity.DiffObjectID, error) {
	diffID, err := TokensToDiffIDConverter(tokens[:1])
	if err != nil {
		return entity.DiffObjectID{}, fmt.Errorf("unable to parse diff id: %w", err)
	}

	return entity.DiffObjectID{
		DiffID:  diffID,
		Storage: tokens[1],
		Bucket:  tokens[2],
		Prefix:  tokens[3],
	}, nil
}

func DiffObjectIDToTokensConverter(id entity.DiffObjectID) ([]string, error) {
	tokens, err := DiffIDToTokensConverter(id.DiffID)
	if err != nil {
		return nil, fmt.Errorf("unable to get diff id tokens: %w", err)
	}

	return []string{tokens[0], id.Storage, id.Bucket, id.Prefix}, nil
}

type DiffListStateStore struct {
	RedisIDKeyValue[entity.DiffObjectID, string]
}

func NewDiffListStateStore(client redis.Cmdable) *DiffListStateStore {
	return &DiffListStateStore{
		*NewRedisIDKeyValue(client, "cc:listed",
			DiffObjectIDToTokensConverter, TokensToDiffObjectIDConverter,
			StringValueConverter, StringValueConverter),
	}
}

func (r *DiffListStateStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffListStateStore {
	return NewDiffListStateStore(exec.Get())
}

var (
	// A retry may find a full row if storing the match or unlinking the row failed.
	luaAddToDiffSet = redis.NewScript(`local row, matches = KEYS[1], KEYS[2]
local entry, locations, member = ARGV[1], tonumber(ARGV[2]), ARGV[3]
local count = redis.call("SCARD", row)
if count == 0 and redis.call("SISMEMBER", matches, member) == 1 then
	return 0
end
local added = redis.call("SADD", row, entry)
if count + added == locations then
	redis.call("SADD", matches, member)
	redis.call("UNLINK", row)
end
return 0`)
)

func TokensToDiffSetIDConverter(tokens []string) (entity.DiffSetID, error) {
	diffID, err := TokensToDiffIDConverter(tokens[:1])
	if err != nil {
		return entity.DiffSetID{}, fmt.Errorf("unable to parse diff id: %w", err)
	}

	versionIdx, err := strconv.ParseUint(tokens[2], 10, 64)
	if err != nil {
		return entity.DiffSetID{}, fmt.Errorf("unable to parse version index: %w", err)
	}

	size, err := strconv.ParseUint(tokens[3], 10, 64)
	if err != nil {
		return entity.DiffSetID{}, fmt.Errorf("unable to parse size: %w", err)
	}

	return entity.DiffSetID{
		DiffID:       diffID,
		Object:       tokens[1],
		VersionIndex: versionIdx,
		Size:         size,
		Etag:         tokens[4],
	}, nil
}

func DiffSetIDToTokensConverter(id entity.DiffSetID) ([]string, error) {
	tokens, err := DiffIDToTokensConverter(id.DiffID)
	if err != nil {
		return nil, fmt.Errorf("unable to get diff id tokens: %w", err)
	}

	return []string{
		tokens[0],
		id.Object,
		strconv.FormatUint(id.VersionIndex, 10),
		strconv.FormatUint(id.Size, 10),
		id.Etag,
	}, nil
}

func DiffSetEntryToStringConverter(value entity.DiffSetEntry) (string, error) {
	bytes, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("unable to serialize diff set entry: %w", err)
	}
	return string(bytes), nil
}

func StringToDiffSetEntryConverter(value string) (entity.DiffSetEntry, error) {
	var result entity.DiffSetEntry
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		var noVal entity.DiffSetEntry
		return noVal, fmt.Errorf("unable to deserialize diff set entry: %w", err)
	}
	return result, nil
}

type DiffSetStore struct {
	RedisIDKeySet[entity.DiffSetID, entity.DiffSetEntry]
}

func NewDiffSetStore(client redis.Cmdable) *DiffSetStore {
	return &DiffSetStore{
		*NewRedisIDKeySet(client, "cc:set",
			DiffSetIDToTokensConverter, TokensToDiffSetIDConverter,
			DiffSetEntryToStringConverter, StringToDiffSetEntryConverter),
	}
}

func (r *DiffSetStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffSetStore {
	return NewDiffSetStore(exec.Get())
}

func (r *DiffSetStore) AddOp(ctx context.Context, id entity.DiffSetID, entry entity.DiffSetEntry, storageCount uint8) OperationStatus {
	tokens, err := r.tokenizeID(id)
	if err != nil {
		return NewRedisFailedOperationStatus(fmt.Errorf("unable to tokenize diff set id: %w", err))
	}
	r.EscapeParts(tokens)

	diffID := tokens[0]
	member := r.JoinParts(tokens[1:]...)
	keys := []string{
		r.JoinParts(r.keyPrefix, diffID, member),
		r.JoinParts(diffMatchSetPrefix, diffID),
	}

	serializedEntry, err := r.serializer.ConvertSingle(entry)
	if err != nil {
		return NewRedisFailedOperationStatus(fmt.Errorf("unable to serialize entry: %w", err))
	}

	cmd := luaAddToDiffSet.Eval(ctx, r.client, keys, serializedEntry, storageCount, member)

	collectFunc := func() error {
		if err := cmd.Err(); err != nil {
			return fmt.Errorf("unable to execute script: %w", err)
		}
		return nil
	}

	return NewRedisOperationStatus(collectFunc)
}

func (r *DiffSetStore) Add(ctx context.Context, id entity.DiffSetID, entry entity.DiffSetEntry, storageCount uint8) error {
	return r.AddOp(ctx, id, entry, storageCount).Get()
}

// DiffMatchSetStore keeps the escaped object, version index, size and ETag of each completed row per diff.
type DiffMatchSetStore struct {
	RedisIDKeySet[entity.DiffID, string]
}

func NewDiffMatchSetStore(client redis.Cmdable) *DiffMatchSetStore {
	return &DiffMatchSetStore{
		*NewRedisIDKeySet(client, diffMatchSetPrefix,
			DiffIDToTokensConverter, TokensToDiffIDConverter,
			StringValueConverter, StringValueConverter),
	}
}

func (r *DiffMatchSetStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffMatchSetStore {
	return NewDiffMatchSetStore(exec.Get())
}

func TokensToDiffFixIDConverter(tokens []string) (entity.DiffFixID, error) {
	if len(tokens) != 3 {
		return entity.DiffFixID{}, fmt.Errorf("%w: expected 3 diff fix ID fields, got %d", dom.ErrInternal, len(tokens))
	}

	diffID, err := TokensToDiffIDConverter(tokens[:1])
	if err != nil {
		return entity.DiffFixID{}, fmt.Errorf("unable to parse diff id: %w", err)
	}

	return entity.NewDiffFixID(diffID, entity.NewDiffLocation(tokens[1], tokens[2])), nil
}

func DiffFixIDToTokensConverter(id entity.DiffFixID) ([]string, error) {
	tokens, err := DiffIDToTokensConverter(id.DiffID)
	if err != nil {
		return nil, fmt.Errorf("unable to get diff id tokens: %w", err)
	}

	return []string{
		tokens[0],
		id.Destination.Storage,
		id.Destination.Bucket,
	}, nil
}

func DiffFixCopyObjectToStringConverter(value entity.DiffFixCopyObject) (string, error) {
	bytes, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("unable to serialize diff set entry: %w", err)
	}
	return string(bytes), nil
}

func StringDiffFixCopyObjectConverter(value string) (entity.DiffFixCopyObject, error) {
	var result entity.DiffFixCopyObject
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		var noVal entity.DiffFixCopyObject
		return noVal, fmt.Errorf("unable to deserialize diff set entry: %w", err)
	}
	return result, nil
}

type DiffFixCopySetStore struct {
	RedisIDKeySet[entity.DiffFixID, entity.DiffFixCopyObject]
}

func NewDiffFixCopySetStore(client redis.Cmdable) *DiffFixCopySetStore {
	return &DiffFixCopySetStore{
		*NewRedisIDKeySet(client, "cc:fixcopyset",
			DiffFixIDToTokensConverter, TokensToDiffFixIDConverter,
			DiffFixCopyObjectToStringConverter, StringDiffFixCopyObjectConverter),
	}
}

func (r *DiffFixCopySetStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffFixCopySetStore {
	return NewDiffFixCopySetStore(exec.Get())
}

type DiffFixRemoveSetStore struct {
	RedisIDKeySet[entity.DiffFixID, string]
}

func NewDiffFixRemoveSetStore(client redis.Cmdable) *DiffFixRemoveSetStore {
	return &DiffFixRemoveSetStore{
		*NewRedisIDKeySet(client, "cc:fixremoveset",
			DiffFixIDToTokensConverter, TokensToDiffFixIDConverter,
			StringValueConverter, StringValueConverter),
	}
}

func (r *DiffFixRemoveSetStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffFixRemoveSetStore {
	return NewDiffFixRemoveSetStore(exec.Get())
}

func tokensToDiffFixVersionID(tokens []string) (entity.DiffFixVersionID, error) {
	if len(tokens) != 4 {
		return entity.DiffFixVersionID{}, fmt.Errorf("%w: expected 4 diff fix version ID fields, got %d", dom.ErrInternal, len(tokens))
	}

	report, err := TokensToDiffIDConverter(tokens[:1])
	if err != nil {
		return entity.DiffFixVersionID{}, fmt.Errorf("unable to parse diff ID: %w", err)
	}
	object, err := TokensToObjectVersionIDConverter(tokens[1:])
	if err != nil {
		return entity.DiffFixVersionID{}, fmt.Errorf("unable to parse versioned object ID: %w", err)
	}
	return entity.NewDiffFixVersionID(report, object), nil
}

func diffFixVersionIDToTokens(id entity.DiffFixVersionID) ([]string, error) {
	report, err := DiffIDToTokensConverter(id.DiffID)
	if err != nil {
		return nil, fmt.Errorf("unable to get diff ID tokens: %w", err)
	}
	object, err := ObjectVersionIDToTokensConverter(id.ObjectID)
	if err != nil {
		return nil, fmt.Errorf("unable to get versioned object ID tokens: %w", err)
	}
	return append(report, object...), nil
}

type DiffFixVersionInfoStore struct {
	RedisIDKeyList[entity.DiffFixVersionID, entity.ObjectVersionInfo]
}

func NewDiffFixVersionInfoStore(client redis.Cmdable) *DiffFixVersionInfoStore {
	return &DiffFixVersionInfoStore{
		*NewRedisIDKeyList(client, "cc:fixversions",
			diffFixVersionIDToTokens, tokensToDiffFixVersionID,
			ObjectVersionInfoToStringConverter, StringToObjectVersionInfoConverter),
	}
}

func (r *DiffFixVersionInfoStore) WithExecutor(exec Executor[redis.Pipeliner]) *DiffFixVersionInfoStore {
	return NewDiffFixVersionInfoStore(exec.Get())
}
