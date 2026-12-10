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

	"github.com/sirupsen/logrus"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"

	"github.com/spf13/cobra"
)

var diffPurgeCmd = &cobra.Command{
	Use:   "purge",
	Short: "delete result of diff check",
	Long: `Remove the saved diff report using the original storage and bucket names,
including storages that have been removed from the configuration.

Example:
chorctl diff purge oldstorage:bucket newstorage:altbucket`,
	Args: cobra.MinimumNArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		locations := make([]*pb.MigrateLocation, 0, len(args))
		for _, arg := range args {
			storage, bucket, found := strings.Cut(arg, ":")
			if !found {
				logrus.WithField("arg", arg).Fatal("unable to get storage and bucket parts")
			}
			locations = append(locations, &pb.MigrateLocation{
				Storage: storage,
				Bucket:  bucket,
			})
		}

		conn, err := api.Connect(ctx, address, insecureTLS)
		if err != nil {
			logrus.WithError(err).WithField("address", address).Fatal("unable to connect to api")
		}
		defer conn.Close()

		client := pb.NewDiffClient(conn)
		_, err = client.DeleteReport(ctx, &pb.DiffCheckRequest{Locations: locations})
		if err != nil {
			api.PrintGrpcError(fmt.Errorf("unable to purge diff report for %s: %w", strings.Join(args, " "), err))
		} else {
			fmt.Println("Diff check", args, "deleted.")
		}
	},
}

func init() {
	diffCmd.AddCommand(diffPurgeCmd)
}
