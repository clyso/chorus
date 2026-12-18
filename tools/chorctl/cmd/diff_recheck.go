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
	"strings"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"

	"github.com/spf13/cobra"
)

var diffRecheckCmd = &cobra.Command{
	Use:   "recheck",
	Short: "rerun diff check",
	Long: `Remove all stored data related to diff check and restart diff check with same settings.

Example:
chorctl diff recheck oldstorage:bucket newstorage:altbucket`,
	Args: cobra.MatchAll(cobra.MinimumNArgs(2), locationArgs),
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		locations, _ := parseLocations(args...)

		conn, err := api.Connect(ctx, address, insecureTLS)
		if err != nil {
			api.Fatal(err.Error())
		}
		defer conn.Close()

		client := pb.NewDiffClient(conn)
		_, err = client.Restart(ctx, &pb.DiffCheckRequest{Locations: locations})
		if err != nil {
			api.PrintGrpcError(fmt.Errorf("unable to restart diff check for %s: %w", strings.Join(args, " "), err))
		} else {
			fmt.Println("Diff check", args, "restarted.")
		}
	},
}

func init() {
	diffCmd.AddCommand(diffRecheckCmd)
}
