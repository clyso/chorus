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
	"os"
	"text/tabwriter"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	"github.com/clyso/chorus/tools/chorctl/internal/api"
)

var (
	rstFrom       string
	rstTo         string
	rstUser       string
	rstFromBucket string
	rstToBucket   string
)

var replStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "show one replication policy with its restart history",
	Long: `Show one replication policy with its restart history.

INIT_DONE_AT is not set until the worker finds the initial replication done,
which can be some time after it is. RESTART_HISTORY has one line per past
restart, the oldest first, describing the initial replication that the restart
replaced.

User-level policy:
  chorctl repl status --from main --to follower --user admin

Bucket-level policy:
  chorctl repl status --from main --to follower --user admin --from-bucket bucket1`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if rstToBucket != "" && rstFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		id := buildReplicationID(rstUser, rstFrom, rstTo, rstFromBucket, rstToBucket)
		res, err := client.GetReplication(ctx, id)
		if err != nil {
			api.PrintGrpcError(err)
		}
		w := tabwriter.NewWriter(os.Stdout, 10, 1, 5, ' ', 0)
		api.PrintReplStatus(w, res)
		w.Flush()
	},
}

func init() {
	replCmd.AddCommand(replStatusCmd)
	replStatusCmd.Flags().StringVarP(&rstFrom, "from", "f", "", "source storage name")
	replStatusCmd.Flags().StringVarP(&rstTo, "to", "t", "", "destination storage name")
	replStatusCmd.Flags().StringVarP(&rstUser, "user", "u", "", "replication user")
	replStatusCmd.Flags().StringVarP(&rstFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	replStatusCmd.Flags().StringVar(&rstToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")

	if err := replStatusCmd.MarkFlagRequired("from"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := replStatusCmd.MarkFlagRequired("to"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := replStatusCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
