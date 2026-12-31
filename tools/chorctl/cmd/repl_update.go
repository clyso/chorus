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
	ruFrom       string
	ruTo         string
	ruUser       string
	ruFromBucket string
	ruToBucket   string
	ruUnset      []string
	ruOpts       = map[string]*bool{}
	ruSchedule   string
	ruSSE        string
	ruSSEVal     *pb.SSEMode
)

var updateCmd = &cobra.Command{
	Use:   "update",
	Short: "change options of a replication policy",
	Long: `Change options of a replication policy.

Only the options given are changed, the others keep their current value.
An option that is not set uses the worker's default from its features config.
Options: versioning, tagging, acl, lifecycle, policy, preserve-acl-grants, sse.
Versioning, lifecycle, policy and sse are applied when a bucket starts
replicating, so a change affects buckets replicated afterwards, and other
buckets after repl restart. For sse, objects already copied stay as they are.
Without a schedule, the replication is restarted only by repl restart. A new
schedule restarts it right away if a scheduled time has passed since it was
created or last restarted.
The event source cannot be changed.

Copy tags and stop copying ACLs:
  chorctl repl update --from main --to follower --user admin --from-bucket bucket1 --tagging --acl=false

Use the worker's defaults again for tagging and acl:
  chorctl repl update --from main --to follower --user admin --from-bucket bucket1 --unset tagging,acl

Restart the replication every Sunday at 03:30 (worker's local time):
  chorctl repl update --from main --to follower --user admin --from-bucket bucket1 --schedule "30 3 * * 0"

Remove the schedule:
  chorctl repl update --from main --to follower --user admin --from-bucket bucket1 --unset schedule

Enable server-side encryption (SSE-S3) on every destination bucket:
  chorctl repl update --from main --to follower --user admin --from-bucket bucket1 --sse always`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if ruToBucket != "" && ruFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		var err error
		ruSSEVal, err = changedSSE(cmd, ruSSE)
		if err != nil {
			return err
		}
		return validateReplOptionsUpdate(changedReplOptions(cmd, ruOpts), changedSchedule(cmd, ruSchedule), ruSSEVal, ruUnset)
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		id := buildReplicationID(ruUser, ruFrom, ruTo, ruFromBucket, ruToBucket)
		current, err := client.GetReplication(ctx, id)
		if err != nil {
			api.PrintGrpcError(err)
		}
		_, err = client.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{
			Id:   id,
			Opts: mergeReplOptions(current.Opts, changedReplOptions(cmd, ruOpts), changedSchedule(cmd, ruSchedule), ruSSEVal, ruUnset),
		})
		if err != nil {
			api.PrintGrpcError(err)
		}
		fmt.Printf("Options of replication %s updated.\n", api.ReplIDToString(id))
	},
}

func init() {
	replCmd.AddCommand(updateCmd)
	updateCmd.Flags().StringVarP(&ruFrom, "from", "f", "", "source storage name")
	updateCmd.Flags().StringVarP(&ruTo, "to", "t", "", "destination storage name")
	updateCmd.Flags().StringVarP(&ruUser, "user", "u", "", "replication user")
	updateCmd.Flags().StringVarP(&ruFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	updateCmd.Flags().StringVar(&ruToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")
	addReplOptionFlags(updateCmd, ruOpts)
	addScheduleFlag(updateCmd, &ruSchedule)
	addSSEFlag(updateCmd, &ruSSE)
	updateCmd.Flags().StringSliceVar(&ruUnset, "unset", nil, "options to return to the worker's default; schedule is removed; repeatable or comma-separated")

	if err := updateCmd.MarkFlagRequired("from"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := updateCmd.MarkFlagRequired("to"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := updateCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
