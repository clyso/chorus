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

package cmd

import (
	"context"
	"fmt"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"
)

var (
	raFrom           string
	raTo             string
	raUser           string
	raEventSource    string
	raEventSourceVal = pb.EventSource_EVENT_SOURCE_PROXY
	raFromBucket     string
	raToBucket       string
	raOpts           = map[string]*bool{}
	raSchedule       string
	raBackup         bool
)

// addCmd represents the add command
var addCmd = &cobra.Command{
	Use:   "add",
	Short: "create replication policy",
	Long: `Create replication policy.

User-level replication (all existing and future buckets for a user):
  chorctl repl add --from main --to follower --user admin

Bucket-level replication (single bucket, same name on both storages):
  chorctl repl add --from main --to follower --user admin --from-bucket bucket1

Bucket-level replication (different destination bucket name):
  chorctl repl add --from main --to follower --user admin --from-bucket src-bucket --to-bucket dest-bucket

S3 notification event source (worker creates SNS topic + bucket notification):
  chorctl repl add --from main --to follower --user admin --from-bucket bucket1 --event-source s3-notification

External webhook event source (e.g. Swift access log exporter):
  chorctl repl add --from main --to follower --user admin --event-source webhook

Replication options (versioning, tagging, acl, lifecycle, policy, preserve-acl-grants):
an option that is not set uses the worker's default from its features config.
Copy tags but not ACLs:
  chorctl repl add --from main --to follower --user admin --tagging --acl=false

Restart the replication every day at 02:00 (worker's local time):
  chorctl repl add --from main --to follower --user admin --schedule "0 2 * * *"

Backup: lifecycle, policy, owner and ACL of the source buckets are saved in the
destination buckets but not applied to them. Cannot be changed later, and a
backup cannot be switched:
  chorctl repl add --from main --to follower --user admin --backup --lifecycle --policy`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if raToBucket != "" && raFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		if raEventSource != "" {
			var err error
			raEventSourceVal, err = parseEventSource(raEventSource)
			return err
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		id := buildReplicationID(raUser, raFrom, raTo, raFromBucket, raToBucket)
		mode := pb.ReplicationMode_MODE_MIGRATION
		if raBackup {
			mode = pb.ReplicationMode_MODE_BACKUP
		}
		req := &pb.AddReplicationRequest{
			Id:          id,
			Opts:        buildAddReplOpts(changedReplOptions(cmd, raOpts), changedSchedule(cmd, raSchedule)),
			EventSource: raEventSourceVal,
			Mode:        mode,
		}

		_, err := client.AddReplication(ctx, req)
		if err != nil {
			api.PrintGrpcError(err)
		}
		fmt.Printf("Replication %s created.\n", api.ReplIDToString(id))
	},
}

func init() {
	replCmd.AddCommand(addCmd)
	addCmd.Flags().StringVarP(&raFrom, "from", "f", "", "source storage name")
	addCmd.Flags().StringVarP(&raTo, "to", "t", "", "destination storage name")
	addCmd.Flags().StringVarP(&raUser, "user", "u", "", "replication user")
	addCmd.Flags().StringVar(&raEventSource, "event-source", "", "event source: "+eventSourceValues())
	addCmd.Flags().StringVarP(&raFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	addCmd.Flags().StringVar(&raToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")
	addCmd.Flags().BoolVar(&raBackup, "backup", false, "create a backup: save bucket settings that can break the backup instead of applying them")
	addReplOptionFlags(addCmd, raOpts)
	addScheduleFlag(addCmd, &raSchedule)

	if err := addCmd.MarkFlagRequired("from"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := addCmd.MarkFlagRequired("to"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := addCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
