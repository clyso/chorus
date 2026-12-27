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
	rrsFrom       string
	rrsTo         string
	rrsUser       string
	rrsFromBucket string
	rrsToBucket   string
	rrsForce      bool
)

var restoreCmd = &cobra.Command{
	Use:   "restore",
	Short: "copy a backup back to its source",
	Long: `Copy a backup back to its source.

The policy must be a backup. Missing source buckets are created, different
objects are overwritten, and objects that the backup does not have stay on the
source. Bucket settings saved in the backup are restored after the objects.
An encrypted backup uses the key or passphrase configured by "repl add".
Keep the original bucket arguments. Worker detects each object's format,
cipher and original name.

The policy stays in restore mode, where changes of the source are not backed up,
until "chorctl repl end-restore" is called.

User-level policy:
  chorctl repl restore --from main --to follower --user admin

Bucket-level policy:
  chorctl repl restore --from main --to follower --user admin --from-bucket bucket1`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if rrsToBucket != "" && rrsFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		id := buildReplicationID(rrsUser, rrsFrom, rrsTo, rrsFromBucket, rrsToBucket)
		_, err := client.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id, Force: rrsForce})
		if err != nil {
			api.PrintGrpcError(err)
		}
		fmt.Printf("Replication %s started to restore.\n", api.ReplIDToString(id))
	},
}

func init() {
	replCmd.AddCommand(restoreCmd)
	restoreCmd.Flags().StringVarP(&rrsFrom, "from", "f", "", "source storage name")
	restoreCmd.Flags().StringVarP(&rrsTo, "to", "t", "", "destination storage name")
	restoreCmd.Flags().StringVarP(&rrsUser, "user", "u", "", "replication user")
	restoreCmd.Flags().StringVarP(&rrsFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	restoreCmd.Flags().StringVar(&rrsToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")
	restoreCmd.Flags().BoolVar(&rrsForce, "force", false, "delete unfinished tasks of the backup")

	if err := restoreCmd.MarkFlagRequired("from"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := restoreCmd.MarkFlagRequired("to"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := restoreCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
