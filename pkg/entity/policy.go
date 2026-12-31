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
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	FormatChorusV1 = "chorus-v1"
	FormatAuto     = "auto"
)

type Cipher string

const (
	CipherAES256GCMHKDF       Cipher = "aes-256-gcm-hkdf"
	CipherAES128GCMHKDF       Cipher = "aes-128-gcm-hkdf"
	CipherAES256CTRHMACSHA256 Cipher = "aes-256-ctr-hmac-sha256"
	CipherAES128CTRHMACSHA256 Cipher = "aes-128-ctr-hmac-sha256"
	CipherChaCha20Poly1305    Cipher = "chacha20-poly1305"
	CipherXChaCha20Poly1305   Cipher = "xchacha20-poly1305"

	DefaultCipher = CipherAES256GCMHKDF
)

type BucketReplicationPolicyID struct {
	User       string
	FromBucket string
}

func NewBucketReplicationPolicyID(user string, fromBucket string) BucketReplicationPolicyID {
	return BucketReplicationPolicyID{
		User:       user,
		FromBucket: fromBucket,
	}
}

type BucketReplicationPolicyDestination struct {
	ToStorage string
	ToBucket  string
}

type UserReplicationPolicy struct {
	User        string
	FromStorage string
	ToStorage   string
}

type ReplicationOptions struct {
	Encryption *ReplicationEncryption

	// A nil option uses the value from the worker's features config.
	Versioning        *bool
	Tagging           *bool
	ACL               *bool
	Lifecycle         *bool
	Policy            *bool
	PreserveACLGrants *bool
	SSE               *dom.SSEMode
	// Cron expression. Nil means no scheduled restarts.
	Schedule    *string
	AgentURL    string
	EventSource dom.EventSource
	// Set on creation only: ModeMigration or ModeBackup.
	Mode ReplicationMode
}

type ReplicationEncryption struct {
	Format string
	Cipher Cipher `json:",omitzero"`

	KeyReference   string `json:",omitzero"`
	TransitMount   string `json:",omitzero"`
	SeedSalt       string `json:",omitzero"`
	Salt           string `json:",omitzero"`
	Sealed         string `json:",omitzero"`
	WrappedNameKey string `json:",omitzero"`

	Decrypt        bool
	Transit        bool `json:",omitzero"`
	DeriveKey      bool `json:",omitzero"`
	ObfuscateNames bool `json:",omitzero"`
}

func (e ReplicationEncryption) Decrypting(mode ReplicationMode) bool {
	return e.Decrypt || mode == ModeRestore
}

func (e ReplicationEncryption) ValidateOptions(mode ReplicationMode, versioning, lifecycle, policy bool) error {
	if e.Decrypt && mode != ModeMigration {
		return fmt.Errorf("%w: a backup requires encryption, use restore to decrypt it", dom.ErrInvalidArg)
	}
	if versioning {
		return fmt.Errorf("%w: versioning must be false when encrypting or decrypting objects", dom.ErrInvalidArg)
	}
	if mode == ModeMigration && e.ObfuscateNames && (lifecycle || policy) {
		return fmt.Errorf("%w: lifecycle and policy must be false when obfuscating object names", dom.ErrInvalidArg)
	}
	return nil
}

func (e ReplicationEncryption) ValidFormat() bool {
	if e.Decrypt {
		return e.Format == FormatAuto
	}
	return e.Format == FormatChorusV1
}

func (e ReplicationEncryption) MarshalBinary() ([]byte, error) {
	return json.Marshal(e)
}

func (e *ReplicationEncryption) UnmarshalBinary(data []byte) error {
	if err := json.Unmarshal(data, e, json.RejectUnknownMembers(true)); err != nil || !e.ValidFormat() {
		return fmt.Errorf("%w: invalid replication encryption settings", dom.ErrInternal)
	}
	return nil
}

func (p UserReplicationPolicy) LookupID() string {
	return p.User
}

func (p UserReplicationPolicy) RoutingID() string {
	return p.User
}

func (p UserReplicationPolicy) Validate() error {
	if p.User == "" {
		return fmt.Errorf("%w: user is required", dom.ErrInvalidArg)
	}
	if p.FromStorage == "" {
		return fmt.Errorf("%w: from storage is required", dom.ErrInvalidArg)
	}
	if p.ToStorage == "" {
		return fmt.Errorf("%w: to storage is required", dom.ErrInvalidArg)
	}
	if p.FromStorage == p.ToStorage {
		return fmt.Errorf("%w: from/to storages should differ", dom.ErrInvalidArg)
	}
	return nil
}

func NewUserReplicationPolicy(user string, fromStorage string, toStorage string) UserReplicationPolicy {
	return UserReplicationPolicy{
		User:        user,
		FromStorage: fromStorage,
		ToStorage:   toStorage,
	}
}

type BucketRoutingPolicyID struct {
	User   string
	Bucket string
}

func NewBucketRoutingPolicyID(user string, bucket string) BucketRoutingPolicyID {
	return BucketRoutingPolicyID{
		User:   user,
		Bucket: bucket,
	}
}

// ReplicationMode is stored in Redis as a number, so the values must not change.
type ReplicationMode uint8

const (
	// ModeMigration is also the mode of a status without the field.
	ModeMigration ReplicationMode = 0
	ModeBackup    ReplicationMode = 1
	// ModeRestore is the mode of a backup whose initial replication copies from destination to source.
	ModeRestore ReplicationMode = 2
)

func (m ReplicationMode) String() string {
	switch m {
	case ModeBackup:
		return "backup"
	case ModeRestore:
		return "restore"
	default:
		return "migration"
	}
}

// MarshalBinary is used by the Redis client, which does not write custom number types.
func (m ReplicationMode) MarshalBinary() ([]byte, error) {
	return strconv.AppendUint(nil, uint64(m), 10), nil
}

type ReplicationStatus struct {
	CreatedAt time.Time `redis:"created_at"`

	Encryption *ReplicationEncryption `redis:"encryption,omitempty" json:"-"`

	ArchivedAt *time.Time `redis:"archived_at,omitempty"`
	// Nil or before CreatedAt in the first run of the initial replication, see RunStartedAt.
	InitStartedAt *time.Time `redis:"init_started_at,omitempty"`
	// When the initial replication was found done, which can be later than it was done.
	InitDoneAt *time.Time `redis:"init_done_at,omitempty"`

	Versioning        *bool `redis:"versioning,omitempty"`
	Tagging           *bool `redis:"tagging,omitempty"`
	ACL               *bool `redis:"acl,omitempty"`
	Lifecycle         *bool `redis:"lifecycle,omitempty"`
	Policy            *bool `redis:"policy,omitempty"`
	PreserveACLGrants *bool `redis:"preserve_acl_grants,omitempty"`

	SSE *dom.SSEMode `redis:"sse,omitempty"`

	Schedule *string `redis:"schedule,omitempty"`

	// Options belongs to status to store in the same hash in Redis.
	// Embedded stucts are not supported by redis tag parser.
	// TODO: add other replication options here, like copy origin timestamp, etc.
	AgentURL     string `redis:"agent_url,omitempty"`
	EventSource  string `redis:"event_source,omitempty"`
	DisableProxy bool   `redis:"disable_proxy,omitempty"`

	IsArchived bool `redis:"archived"`
	// A migration never changes its mode, a backup only changes between ModeBackup and ModeRestore.
	Mode ReplicationMode `redis:"mode"`

	// Tasks dropped after their last failed attempt, per replication queue.
	InitListFailed int64 `redis:"init_list_failed"`
	InitObjFailed  int64 `redis:"init_obj_failed"`
	EventsFailed   int64 `redis:"events_failed"`
}

func StatusFromOptions(opts ReplicationOptions) ReplicationStatus {
	// TODO: add other replication options here, like copy origin timestamp, etc.
	return ReplicationStatus{
		Encryption:        opts.Encryption,
		AgentURL:          opts.AgentURL,
		EventSource:       string(opts.EventSource),
		Versioning:        opts.Versioning,
		Tagging:           opts.Tagging,
		ACL:               opts.ACL,
		Lifecycle:         opts.Lifecycle,
		Policy:            opts.Policy,
		PreserveACLGrants: opts.PreserveACLGrants,
		SSE:               opts.SSE,
		Schedule:          opts.Schedule,
		Mode:              opts.Mode,
	}
}

func (r *ReplicationStatus) RunStartedAt() time.Time {
	if r.InitStartedAt != nil && r.InitStartedAt.After(r.CreatedAt) {
		return *r.InitStartedAt
	}
	return r.CreatedAt
}

// IsBackup is also true while the backup is in restore mode.
func (r *ReplicationStatus) IsBackup() bool {
	return r.Mode != ModeMigration
}

type ReplicationStatusExtended struct {
	*ReplicationStatus

	Switch *ReplicationSwitchInfo `redis:"-"`

	// True if at least one of the queues is paused by a user.
	IsPaused bool
	// Aggregated stats for initial migration list buckets/object tasks.
	InitMigrationListing QueueStats
	// Aggregated stats for initial migration queues.
	InitMigration QueueStats
	// Aggregated stats for event migration queues.
	EventMigration QueueStats
}

func (r *ReplicationStatusExtended) InitDone() bool {
	// all listing tasks done and all listed objects processed
	return r.InitMigrationListing.Unprocessed == 0 && r.InitMigration.Unprocessed == 0
}

func (r *ReplicationStatusExtended) IsTimeToRestart() (bool, error) {
	if r.Schedule == nil || r.IsArchived || r.IsPaused || r.Mode == ModeRestore {
		return false, nil
	}
	if r.InitMigrationListing.Unprocessed != 0 {
		// restart drops the listing progress: a listing longer than the cron interval would never finish
		return false, nil
	}
	return isCronTickPassed(*r.Schedule, r.RunStartedAt())
}

func (r *ReplicationStatusExtended) Latency() time.Duration {
	if r.InitDone() {
		return r.EventMigration.Latency
	}
	return r.InitMigration.Latency
}

type QueueStats struct {
	// Number of tasks left. Includes, new, in_progress, and retried tasks.
	Unprocessed int
	// Total number of processed tasks, including the ones dropped after their last failed attempt.
	Done int
	// Age of the oldest pending task in the queue.
	Latency time.Duration
	// Approx bytes used by the queue and its tasks in Redis.
	MemoryUsage int64
}

type BucketReplicationPolicy struct {
	User        string
	FromStorage string
	FromBucket  string
	ToStorage   string
	ToBucket    string
}

func (p BucketReplicationPolicy) LookupID() BucketReplicationPolicyID {
	return BucketReplicationPolicyID{
		User:       p.User,
		FromBucket: p.FromBucket,
	}
}

func (p BucketReplicationPolicy) Destination() BucketReplicationPolicyDestination {
	return BucketReplicationPolicyDestination{
		ToStorage: p.ToStorage,
		ToBucket:  p.ToBucket,
	}
}

func (p BucketReplicationPolicy) RoutingID() BucketRoutingPolicyID {
	return BucketRoutingPolicyID{
		User:   p.User,
		Bucket: p.FromBucket,
	}
}

func (p BucketReplicationPolicy) Validate() error {
	errs := make([]error, 0)
	if p.User == "" {
		err := fmt.Errorf("%w: user is required", dom.ErrInvalidArg)
		errs = append(errs, err)
	}
	if p.FromStorage == "" {
		err := fmt.Errorf("%w: from storage is required", dom.ErrInvalidArg)
		errs = append(errs, err)
	}
	if p.FromBucket == "" {
		err := fmt.Errorf("%w: from bucket is required", dom.ErrInvalidArg)
		errs = append(errs, err)
	}
	if p.ToStorage == "" {
		err := fmt.Errorf("%w: to storage is required", dom.ErrInvalidArg)
		errs = append(errs, err)
	}
	if p.ToBucket == "" {
		err := fmt.Errorf("%w: to bucket is required", dom.ErrInvalidArg)
		errs = append(errs, err)
	}
	if p.FromStorage == p.ToStorage && p.FromBucket == p.ToBucket {
		err := fmt.Errorf("%w: from/to storages and/or buckets should differ", dom.ErrInvalidArg)
		errs = append(errs, err)
	}

	if len(errs) != 0 {
		return errors.Join(errs...)
	}
	return nil
}

func NewBucketReplicationPolicy(user string, fromStorage string, fromBucket string, toStorage string, toBucket string) BucketReplicationPolicy {
	return BucketReplicationPolicy{
		User:        user,
		FromStorage: fromStorage,
		FromBucket:  fromBucket,
		ToStorage:   toStorage,
		ToBucket:    toBucket,
	}
}
