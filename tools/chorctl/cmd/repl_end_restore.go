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
	rerFrom       string
	rerTo         string
	rerUser       string
	rerFromBucket string
	rerToBucket   string
	rerForce      bool
)

var endRestoreCmd = &cobra.Command{
	Use:   "end-restore",
	Short: "end a restore and continue the backup",
	Long: `End a restore and continue the backup.

The policy goes back to backup and copies the source to the backup again. Check
the restored data first. An encrypted backup resumes with its original
encryption and object name settings.

The restore must be finished and have no failures. Use --force to cancel a
running restore or to accept failures.

User-level policy:
  chorctl repl end-restore --from main --to follower --user admin

Bucket-level policy:
  chorctl repl end-restore --from main --to follower --user admin --from-bucket bucket1`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if rerToBucket != "" && rerFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		id := buildReplicationID(rerUser, rerFrom, rerTo, rerFromBucket, rerToBucket)
		_, err := client.EndRestore(ctx, &pb.EndRestoreRequest{Id: id, Force: rerForce})
		if err != nil {
			api.PrintGrpcError(err)
		}
		fmt.Printf("Restore of replication %s ended.\n", api.ReplIDToString(id))
	},
}

func init() {
	replCmd.AddCommand(endRestoreCmd)
	endRestoreCmd.Flags().StringVarP(&rerFrom, "from", "f", "", "source storage name")
	endRestoreCmd.Flags().StringVarP(&rerTo, "to", "t", "", "destination storage name")
	endRestoreCmd.Flags().StringVarP(&rerUser, "user", "u", "", "replication user")
	endRestoreCmd.Flags().StringVarP(&rerFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	endRestoreCmd.Flags().StringVar(&rerToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")
	endRestoreCmd.Flags().BoolVar(&rerForce, "force", false, "cancel an unfinished restore or accept its failures; object versions that were not restored can be permanently deleted from the backup")

	if err := endRestoreCmd.MarkFlagRequired("from"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := endRestoreCmd.MarkFlagRequired("to"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := endRestoreCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
