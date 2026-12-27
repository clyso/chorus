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

package cmd

import (
	"context"
	"fmt"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	"github.com/clyso/chorus/tools/chorctl/internal/api"
)

var (
	rsFrom       string
	rsTo         string
	rsUser       string
	rsFromBucket string
	rsToBucket   string
)

// restartCmd represents the restart command
var restartCmd = &cobra.Command{
	Use:   "restart",
	Short: "restart the initial replication of a replication policy",
	Long: `Restart the initial replication of a replication policy.

Wait for pending copies to finish before restarting.
Chorus lists the source again and copies missing or changed objects.
Objects deleted from the source stay on the destination. A user-level
policy also picks up buckets created since it was added. In restore mode,
the restore runs again.

A migration with encryption or decryption copies every current object
again. An encrypted backup or restore verifies and reuses unchanged
objects.

A paused or archived policy, or one with a switch in progress, cannot be
restarted; resume a paused policy first.

User-level policy:
  chorctl repl restart --from main --to follower --user admin

Bucket-level policy:
  chorctl repl restart --from main --to follower --user admin --from-bucket bucket1`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if rsToBucket != "" && rsFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		id := buildReplicationID(rsUser, rsFrom, rsTo, rsFromBucket, rsToBucket)
		_, err := client.RestartReplication(ctx, id)
		if err != nil {
			api.PrintGrpcError(err)
		}
		fmt.Printf("Replication %s restarted.\n", api.ReplIDToString(id))
	},
}

func init() {
	replCmd.AddCommand(restartCmd)
	restartCmd.Flags().StringVarP(&rsFrom, "from", "f", "", "source storage name")
	restartCmd.Flags().StringVarP(&rsTo, "to", "t", "", "destination storage name")
	restartCmd.Flags().StringVarP(&rsUser, "user", "u", "", "replication user")
	restartCmd.Flags().StringVarP(&rsFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	restartCmd.Flags().StringVar(&rsToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")

	if err := restartCmd.MarkFlagRequired("from"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := restartCmd.MarkFlagRequired("to"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := restartCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
