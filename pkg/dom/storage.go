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

package dom

type StorageType string

const (
	S3    StorageType = "S3"
	Swift StorageType = "SWIFT"
)

type EventSource string

const (
	EventSourceProxy          EventSource = "proxy"
	EventSourceS3Notification EventSource = "s3_notification"
	EventSourceWebhook        EventSource = "webhook"
)

// SSEMode selects the server-side encryption of destination buckets.
type SSEMode string

const (
	SSEModeNone SSEMode = "none"
	// SSEModeCopy copies the default encryption of the source bucket, best effort.
	SSEModeCopy SSEMode = "copy"
	// SSEModeAlways requires SSE-S3 on every destination bucket.
	SSEModeAlways SSEMode = "always"
)

// MarshalBinary is used by the Redis client, which does not write custom string types.
func (m SSEMode) MarshalBinary() ([]byte, error) {
	return []byte(m), nil
}
