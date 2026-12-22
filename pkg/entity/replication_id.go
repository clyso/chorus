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
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/clyso/chorus/pkg/dom"
)

func UniversalFromUserReplication(policy UserReplicationPolicy) UniversalReplicationID {
	return UniversalReplicationID{
		user:        policy.User,
		fromStorage: policy.FromStorage,
		toStorage:   policy.ToStorage,
		fromBucket:  "",
		toBucket:    "",
	}
}

func UniversalFromBucketReplication(id BucketReplicationPolicy) UniversalReplicationID {
	return UniversalReplicationID{
		user:        id.User,
		fromStorage: id.FromStorage,
		toStorage:   id.ToStorage,
		fromBucket:  id.FromBucket,
		toBucket:    id.ToBucket,
	}
}

type UniversalReplicationID struct {
	user        string
	fromStorage string
	toStorage   string
	fromBucket  string
	toBucket    string
}

func (r *UniversalReplicationID) Validate() error {
	if r.IsEmpty() {
		return fmt.Errorf("%w: empty replication ID", dom.ErrInvalidArg)
	}
	bucketID, ok := r.AsBucketID()
	if ok {
		return bucketID.Validate()
	}
	userID, ok := r.AsUserID()
	if ok {
		return userID.Validate()
	}
	return fmt.Errorf("%w: from bucket is required when to bucket is set", dom.ErrInvalidArg)
}

func (r *UniversalReplicationID) FromStorage() string {
	if r.fromStorage == "" {
		// should never happen
		panic(fmt.Sprintf("trying to access empty replication ID: %#v", *r))
	}
	return r.fromStorage
}

func (r *UniversalReplicationID) ToStorage() string {
	if r.toStorage == "" {
		// should never happen
		panic(fmt.Sprintf("trying to access empty replication ID: %#v", *r))
	}
	return r.toStorage
}

func (r *UniversalReplicationID) User() string {
	if r.user == "" {
		// should never happen
		panic(fmt.Sprintf("replication user is empty for replication ID %#v", *r))
	}
	return r.user
}

func (r *UniversalReplicationID) FromToBuckets(taskBucket string) (from, to string) {
	if r.fromBucket == "" {
		// user replication
		return taskBucket, taskBucket
	}
	if r.toBucket == "" {
		// should never happen
		panic(fmt.Sprintf("trying to access empty replication ID: %#v", *r))
	}
	if taskBucket != r.fromBucket && taskBucket != r.toBucket {
		// should never happen
		panic(fmt.Sprintf("task bucket %q does not match replication buckets %q-%q", taskBucket, r.fromBucket, r.toBucket))
	}
	// bucket replication
	return r.fromBucket, r.toBucket
}

func (r *UniversalReplicationID) IsEmpty() bool {
	return r == nil || r.user == "" || r.fromStorage == "" || r.toStorage == ""
}

func (r *UniversalReplicationID) AsBucketID() (BucketReplicationPolicy, bool) {
	if r.IsEmpty() {
		return BucketReplicationPolicy{}, false
	}
	if r.fromBucket == "" {
		// user replication
		return BucketReplicationPolicy{}, false
	}
	// bucket replication
	return BucketReplicationPolicy{
		User:        r.user,
		FromStorage: r.fromStorage,
		ToStorage:   r.toStorage,
		FromBucket:  r.fromBucket,
		ToBucket:    r.toBucket,
	}, true
}

func (r *UniversalReplicationID) AsUserID() (UserReplicationPolicy, bool) {
	if r.IsEmpty() {
		return UserReplicationPolicy{}, false
	}
	if r.fromBucket != "" || r.toBucket != "" {
		// bucket replication
		return UserReplicationPolicy{}, false
	}
	// user replication
	return UserReplicationPolicy{
		User:        r.user,
		FromStorage: r.fromStorage,
		ToStorage:   r.toStorage,
	}, true
}

// Returns a new UniversalReplicationID with swapped source and destination
func (r *UniversalReplicationID) Swap() UniversalReplicationID {
	return UniversalReplicationID{
		user:        r.user,
		fromStorage: r.toStorage,
		toStorage:   r.fromStorage,
		fromBucket:  r.toBucket,
		toBucket:    r.fromBucket,
	}
}

// AsTokens returns the unescaped replication fields in their serialized order.
func (r *UniversalReplicationID) AsTokens() []string {
	if r.IsEmpty() {
		return nil
	}

	parts := []string{
		r.user,
		r.fromStorage,
		r.toStorage,
	}
	if r.fromBucket != "" {
		parts = append(parts, r.fromBucket, r.toBucket)
	}
	return parts
}

func (r *UniversalReplicationID) AsString() string {
	parts := r.AsTokens()
	for i, part := range parts {
		parts[i] = url.QueryEscape(part)
	}
	return strings.Join(parts, ":")
}

func UniversalIDFromString(s string) (UniversalReplicationID, error) {
	parts := strings.Split(s, ":")
	if len(parts) != 3 && len(parts) != 5 {
		return UniversalReplicationID{}, fmt.Errorf("%w: invalid replication ID %q", dom.ErrInternal, s)
	}

	for i, part := range parts {
		value, err := url.QueryUnescape(part)
		if err != nil {
			return UniversalReplicationID{}, fmt.Errorf("%w: unable to decode replication ID part %d: %w", dom.ErrInternal, i, err)
		}
		parts[i] = value
	}

	id := UniversalReplicationID{
		user:        parts[0],
		fromStorage: parts[1],
		toStorage:   parts[2],
	}
	if len(parts) == 5 {
		id.fromBucket = parts[3]
		id.toBucket = parts[4]
	}
	return id, nil
}

func (r UniversalReplicationID) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.AsString())
}

func (r *UniversalReplicationID) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	id, err := UniversalIDFromString(s)
	if err != nil {
		return err
	}
	*r = id
	return nil
}
