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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Replication copies one bucket, or all buckets of an S3 account, to another
// storage with Chorus. Do not change its replication or credentials with the
// Chorus API or CLI.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Bucket",type=string,JSONPath=`.spec.from.bucket`
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.status.currentRun.mode`
// +kubebuilder:printcolumn:name="Run",type=string,JSONPath=`.status.currentRun.state`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Last Backup",type=date,JSONPath=`.status.lastSuccessfulBackup`
// +kubebuilder:printcolumn:name="From",type=string,JSONPath=`.spec.from.storage`,priority=1
// +kubebuilder:printcolumn:name="To",type=string,JSONPath=`.spec.to.storage`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Replication struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec ReplicationSpec `json:"spec"`
	// +optional
	Status ReplicationStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ReplicationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Replication `json:"items"`
}

// ReplicationSpec is immutable, except schedule, paused, options and restore.
// +kubebuilder:validation:XValidation:rule="self.from.storage != self.to.storage",message="from and to must be different storages"
// +kubebuilder:validation:XValidation:rule="!has(self.restore) || self.mode == 'Backup'",message="restore is only possible in mode Backup"
// +kubebuilder:validation:XValidation:rule="!has(self.to.bucket) || has(self.from.bucket)",message="to.bucket is only possible together with from.bucket"
type ReplicationSpec struct {
	// Mode is Backup to be able to restore the data later, or Migration to move
	// it.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="mode is immutable: delete the resource and create it again, but not during a restore. The copied data stays"
	Mode ReplicationMode `json:"mode"`

	// From is the source of the replication and the target of a restore.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="from is immutable: delete the resource and create it again, but not during a restore. The copied data stays"
	From Source `json:"from"`

	// To is the destination of the replication.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="to is immutable: delete the resource and create it again, but not during a restore. The copied data stays"
	To Destination `json:"to"`

	// Schedule is a cron expression, e.g. "0 1 * * *". The replication is
	// restarted on this schedule. If omitted, it runs once and is restarted only
	// by the annotation chorus.clyso.com/restart. Times are in the time zone of
	// the Chorus worker. A schedule added to an old replication can restart it
	// right away. Scheduled times missed while the replication is paused or the
	// source is still being listed result in one restart.
	// +optional
	Schedule *Schedule `json:"schedule,omitempty"`

	// Paused stops the replication until it is set to false. A restore, its end
	// and a restart also wait for it.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// Options choose what is copied besides object data. An omitted option uses
	// the value from `features` in the Chorus worker config, which is `features`
	// in the Helm values. The defaults below apply if it is not set there either.
	// +optional
	Options *ReplicationOptions `json:"options,omitempty"`

	// Restore copies the backup back to the source. Only possible in mode Backup.
	// +optional
	Restore *Restore `json:"restore,omitempty"`
}

// +kubebuilder:validation:Enum=Backup;Migration
type ReplicationMode string

const (
	ModeBackup    ReplicationMode = "Backup"
	ModeMigration ReplicationMode = "Migration"
)

// BucketName has 3 to 63 letters, digits, dots, hyphens, underscores or colons,
// and starts and ends with a letter or digit. It must not be an IP address or
// contain '..', '.-' or '-.'.
// +kubebuilder:validation:MinLength=3
// +kubebuilder:validation:MaxLength=63
// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._:-]*[A-Za-z0-9]$`
// +kubebuilder:validation:XValidation:rule="!self.contains('..') && !self.contains('.-') && !self.contains('-.')",message="bucket name must not contain '..', '.-' or '-.'"
// +kubebuilder:validation:XValidation:rule="!self.matches('^([0-9]+[.]){3}[0-9]+$')",message="bucket name must not be an IP address"
type BucketName string

// Schedule is a cron expression or a tag such as "@daily". Chorus checks what is
// not checked here: reversed ranges such as 22-6, and the values of expressions
// with 6 or 7 fields. If it rejects the schedule, the reason is in the status.
// +kubebuilder:validation:MaxLength=100
// +kubebuilder:validation:XValidation:rule=`self.matches('^((?i)@(yearly|annually|monthly|weekly|daily|hourly|always|(5|10|15|30)minutes|everysecond|everyother(second|minute|hour|day|month|year))|[^\\s@][^\\s]*( [^\\s]+){4,6})$')`,message="schedule must be a cron expression with 5 to 7 fields separated by single spaces, e.g. '0 1 * * *', or a known tag, e.g. '@daily'"
// +kubebuilder:validation:XValidation:rule=`!self.matches('^[^ ]+( [^ ]+){4}$') || self.split(' ')[0].split(',').all(v, v.matches('^([?]|([*]|[0-5]?[0-9](-[0-5]?[0-9])?)(/0*[1-9][0-9]*)?)$'))`,message="the 1st field of schedule must be a minute, 0-59"
// +kubebuilder:validation:XValidation:rule=`!self.matches('^[^ ]+( [^ ]+){4}$') || self.split(' ')[1].split(',').all(v, v.matches('^([?]|([*]|([01]?[0-9]|2[0-3])(-([01]?[0-9]|2[0-3]))?)(/0*[1-9][0-9]*)?)$'))`,message="the 2nd field of schedule must be an hour, 0-23"
// +kubebuilder:validation:XValidation:rule=`!self.matches('^[^ ]+( [^ ]+){4}$') || self.split(' ')[2].split(',').all(v, v.matches('(?i)^([?]|L|(0?[1-9]|[12][0-9]|3[01])W|([*]|(0?[1-9]|[12][0-9]|3[01])(-(0?[1-9]|[12][0-9]|3[01]))?)(/0*[1-9][0-9]*)?)$'))`,message="the 3rd field of schedule must be a day of the month, 1-31"
// +kubebuilder:validation:XValidation:rule=`!self.matches('^[^ ]+( [^ ]+){4}$') || self.split(' ')[3].split(',').all(v, v.matches('(?i)^([?]|([*]|(0?[1-9]|1[0-2]|JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)(-(0?[1-9]|1[0-2]|JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC))?)(/0*[1-9][0-9]*)?)$'))`,message="the 4th field of schedule must be a month, 1-12 or JAN-DEC"
// +kubebuilder:validation:XValidation:rule=`!self.matches('^[^ ]+( [^ ]+){4}$') || self.split(' ')[4].split(',').all(v, v.matches('(?i)^([?]|(0?[0-7]|SUN|MON|TUE|WED|THU|FRI|SAT)(L|#0?[1-5])|([*]|(0?[0-7]|SUN|MON|TUE|WED|THU|FRI|SAT)(-(0?[0-7]|SUN|MON|TUE|WED|THU|FRI|SAT))?)(/0*[1-9][0-9]*)?)$'))`,message="the 5th field of schedule must be a day of the week, 0-7 or SUN-SAT"
type Schedule string

// StorageAccess is a storage and the credentials to access it.
type StorageAccess struct {
	// Storage is the name of an S3 storage in the Chorus config.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[^:]+$`
	Storage string `json:"storage"`

	// +required
	Credentials Credentials `json:"credentials"`
}

type Source struct {
	StorageAccess `json:",inline"`

	// Bucket to replicate. If omitted, all buckets that the source credentials
	// can list are replicated, including buckets created later.
	// +optional
	Bucket BucketName `json:"bucket,omitempty"`
}

type Destination struct {
	StorageAccess `json:",inline"`

	// Bucket is the name of the bucket on the destination. Only possible together
	// with from.bucket. Default: the same name. Replications with other storages or
	// credentials must not use the same bucket: this is not checked, and they would
	// overwrite each other.
	// +optional
	Bucket BucketName `json:"bucket,omitempty"`
}

// Credentials are references to an S3 key pair, never the values.
type Credentials struct {
	// +required
	AccessKeyID CredentialSource `json:"accessKeyID"`
	// +required
	SecretAccessKey CredentialSource `json:"secretAccessKey"`
}

// CredentialSource is where to read a value from.
// +kubebuilder:validation:ExactlyOneOf=fromSecret;fromVault
type CredentialSource struct {
	// FromSecret reads the value from a Secret in the namespace of the
	// Replication.
	// +optional
	FromSecret *SecretKeyReference `json:"fromSecret,omitempty"`
	// FromVault reads the value from Vault or OpenBao.
	// +optional
	FromVault *VaultReference `json:"fromVault,omitempty"`
}

type SecretKeyReference struct {
	// Name of the Secret.
	// +required
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`
	// Key in the data of the Secret.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key"`
}

// VaultReference has the parts of the Chorus credential reference
// `${provider:key:selector}`. In key and selector, a backslash escapes the
// special characters `\`, `:`, `.`, `{` and `}`.
type VaultReference struct {
	// Provider is a name from credentialProviders in the Chorus worker config.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[^:{}\s]([^:{}]*[^:{}\s])?$`
	Provider string `json:"provider"`
	// Key is the path of the secret in the mount of the provider, e.g.
	// "backups/account-a".
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^/?([^\\:{}/]|\\[\\:.{}])+(/([^\\:{}/]|\\[\\:.{}])+)*$`
	// +kubebuilder:validation:XValidation:rule=`!self.split('/').exists(s, s.replace('\\.', '.') in ['.', '..'])`,message="key must not contain the path segments '.' and '..'"
	Key string `json:"key"`
	// Selector is the field of the secret, e.g. "secret-key". A dot selects a
	// nested field.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^([^\\:.{}]|\\[\\:.{}])+(\.([^\\:.{}]|\\[\\:.{}])+)*$`
	Selector string `json:"selector"`
}

// ReplicationOptions choose what is copied besides object data.
type ReplicationOptions struct {
	// Versioning copies the versioning setting of the buckets and all object
	// versions. If false, only the latest version of each object is copied. A
	// change affects only buckets replicated afterwards. Default: false.
	// +optional
	Versioning *bool `json:"versioning,omitempty"`
	// Tagging copies object and bucket tags. Default: true.
	// +optional
	Tagging *bool `json:"tagging,omitempty"`
	// ACL copies object and bucket ACLs. Default: true.
	// +optional
	ACL *bool `json:"acl,omitempty"`
	// Lifecycle copies the bucket lifecycle configuration. A change affects only
	// buckets replicated afterwards. Default: false.
	// +optional
	Lifecycle *bool `json:"lifecycle,omitempty"`
	// Policy copies the bucket policy. A change affects only buckets replicated
	// afterwards. Default: false.
	// +optional
	Policy *bool `json:"policy,omitempty"`
	// PreserveACLGrants copies ACL grants unchanged. If false, grants to the
	// source owner become grants to the destination owner. Used only when ACLs
	// are copied. Default: false.
	// +optional
	PreserveACLGrants *bool `json:"preserveACLGrants,omitempty"`
	// SSE is the server-side encryption of the destination buckets, done by the
	// storage. None does not set it. Copy copies the default encryption of the
	// source bucket, SSE-S3 or SSE-KMS with the same key ID. If the destination
	// cannot use it, objects are copied without it and the Chorus worker logs a
	// warning. Always enables SSE-S3 (AES256) on every destination bucket. If the
	// destination cannot use it, the bucket fails before existing objects are
	// copied. Default encryption that a destination bucket already has is never
	// changed.
	// With Copy and Always, a backup also saves the default encryption of the
	// source bucket for a restore. A change applies from the next run of a bucket,
	// and objects that are already copied stay as they are. Default:
	// features.sse of the Chorus worker, which is none if not configured.
	// +optional
	SSE SSEMode `json:"sse,omitempty"`
}

// +kubebuilder:validation:Enum=None;Copy;Always
type SSEMode string

const (
	SSENone   SSEMode = "None"
	SSECopy   SSEMode = "Copy"
	SSEAlways SSEMode = "Always"
)

type Restore struct {
	// Active copies the backup back to the source as long as it is true. Setting
	// it to false ends the restore and starts a new backup run: check the restored
	// data before. Do not keep it true afterwards: if Chorus loses its Redis data,
	// a restore with force runs again and overwrites newer data, and without force
	// there are no backups until active is false. False is the same as no restore.
	// +required
	Active bool `json:"active"`
	// Force deletes unfinished backup tasks, which otherwise block the start of
	// the restore, e.g. if the source is lost. It is also needed if Chorus does
	// not have the replication, e.g. for a new resource or after a loss of its
	// Redis data. Chorus then first starts a backup, which can overwrite the
	// existing one: delete or empty the source buckets before.
	// Used only when the restore starts. Default: false.
	// +optional
	Force bool `json:"force,omitempty"`
}

type ReplicationStatus struct {
	// ObservedGeneration is the generation of the spec that the status is based
	// on.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// User is the Chorus user of the replication, for example in logs and in the
	// web UI. Replications of a namespace with the same storages and credential
	// references have the same user.
	// +optional
	User string `json:"user,omitempty"`

	// CurrentRun is the last started run, also after it is done.
	// +optional
	CurrentRun *CurrentRun `json:"currentRun,omitempty"`

	// PastRuns are the runs before the current one, the latest first.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=10
	PastRuns []Run `json:"pastRuns,omitempty"`

	// LastSuccessfulBackup is when the last finished backup run without failures
	// started. Later changes may be missing in the backup. It is calculated from
	// the runs that Chorus knows, so it is not set after the Redis data of Chorus
	// is lost, until the next successful run.
	// +optional
	LastSuccessfulBackup *metav1.Time `json:"lastSuccessfulBackup,omitempty"`

	// LastHandledRestart is the last value of the annotation
	// chorus.clyso.com/restart that is handled: a run was started after it was set.
	// +optional
	LastHandledRestart string `json:"lastHandledRestart,omitempty"`

	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:validation:Enum=Backup;Migration;Restore
type RunMode string

const (
	RunBackup    RunMode = "Backup"
	RunMigration RunMode = "Migration"
	RunRestore   RunMode = "Restore"
)

// Run copies all data that exists when it starts.
type Run struct {
	// Mode is Restore for a run that copies a backup back to the source.
	// +required
	Mode RunMode `json:"mode"`
	// +required
	StartedAt metav1.Time `json:"startedAt"`
	// DoneAt is when the run was found done. It is not set if the run is not done
	// or was interrupted.
	// +optional
	DoneAt *metav1.Time `json:"doneAt,omitempty"`
	// ObjectsFailed is the number of objects that could not be copied. The
	// errors are in the Chorus worker log.
	// +required
	ObjectsFailed int64 `json:"objectsFailed"`
	// ListingsFailed is the number of buckets that could not be created or, with
	// option sse Always, not be set up for server-side encryption, and of object
	// listings that could not be completed. In mode Restore, also of buckets
	// whose settings could not be restored. The errors are in the Chorus worker
	// log.
	// +required
	ListingsFailed int64 `json:"listingsFailed"`
}

// +kubebuilder:validation:Enum=Running;Succeeded;Failed
type RunState string

const (
	// RunRunning is a run that is not done, also while the replication is paused.
	RunRunning RunState = "Running"
	// RunSucceeded is a run that is done without failures.
	RunSucceeded RunState = "Succeeded"
	// RunFailed is a run that is done, but objects or listings failed.
	RunFailed RunState = "Failed"
)

type CurrentRun struct {
	Run `json:",inline"`

	// State is Running until doneAt is set, also while the replication is paused.
	// Then it is Succeeded if objectsFailed and listingsFailed are 0, otherwise
	// Failed.
	// +required
	State RunState `json:"state"`
	// ObjectsPending is the approximate number of objects that are found but not
	// processed yet. It can grow while the source is still being listed.
	// +required
	ObjectsPending int64 `json:"objectsPending"`
}
