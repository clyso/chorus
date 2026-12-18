/*
 * Copyright © 2025 Clyso GmbH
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

package cmd

import (
	"context"
	"fmt"
	"strings"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"
)

// newPolicyClient creates a management API client and returns a Policy client.
// The caller is responsible for closing the connection.
func newPolicyClient(ctx context.Context) (*api.Conn, pb.PolicyClient) {
	conn, err := api.Connect(ctx, address, insecureTLS)
	if err != nil {
		api.Fatal(err.Error())
	}
	return conn, pb.NewPolicyClient(conn)
}

// buildReplicationID constructs a ReplicationID from common CLI flags.
// Semantics follow proto/chorus/policy.proto:
//   - user-level replication: user/from/to set, fromBucket/toBucket empty
//   - bucket-level replication: user/from/to and fromBucket set, toBucket optional
func buildReplicationID(user, from, to, fromBucket, toBucket string) *pb.ReplicationID {
	id := &pb.ReplicationID{
		User:        user,
		FromStorage: from,
		ToStorage:   to,
	}
	if fromBucket != "" {
		id.FromBucket = &fromBucket
	}
	// if to-bucket is not set, default to from-bucket for bucket-level policies
	if toBucket != "" {
		id.ToBucket = &toBucket
	} else if fromBucket != "" {
		b := fromBucket
		id.ToBucket = &b
	}
	return id
}

var eventSources = []struct {
	name  string
	value pb.EventSource
}{
	{"proxy", pb.EventSource_EVENT_SOURCE_PROXY},
	{"s3-notification", pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION},
	{"webhook", pb.EventSource_EVENT_SOURCE_WEBHOOK},
}

func eventSourceValues() string {
	names := make([]string, 0, len(eventSources))
	for _, es := range eventSources {
		names = append(names, es.name)
	}
	return strings.Join(names, ", ")
}

func parseEventSource(s string) (pb.EventSource, error) {
	name := strings.ReplaceAll(strings.ToLower(s), "_", "-")
	for _, es := range eventSources {
		if es.name == name {
			return es.value, nil
		}
	}
	return 0, fmt.Errorf("invalid --event-source %q: must be one of: %s", s, eventSourceValues())
}

func routingName(user, bucket string) string {
	if bucket == "" {
		return fmt.Sprintf("user %q", user)
	}
	return fmt.Sprintf("user %q and bucket %q", user, bucket)
}
