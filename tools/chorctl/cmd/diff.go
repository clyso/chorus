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
	"os"
	"strings"
	"text/tabwriter"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"

	"github.com/spf13/cobra"
)

var diffCmd = &cobra.Command{
	Use:     "diff",
	Aliases: []string{"consistency"},
	Short:   "list diff checks",
	Long: `Get a list of diff checks run by chorus instance.
	
Example:
chorctl diff`,
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, err := api.Connect(ctx, address, insecureTLS)
		if err != nil {
			api.Fatal(err.Error())
		}
		defer conn.Close()

		client := pb.NewDiffClient(conn)
		res, err := client.List(ctx, &emptypb.Empty{})
		if err != nil {
			api.PrintGrpcError(err)
		}

		// io.Writer, minwidth, tabwidth, padding int, padchar byte, flags uint
		w := tabwriter.NewWriter(os.Stdout, 10, 1, 5, ' ', 0)
		fmt.Fprintln(w, api.DiffHeader())
		for _, check := range res.Checks {
			fmt.Fprintln(w, api.DiffRow(check))
		}
		w.Flush()
	},
}

func parseLocations(args ...string) ([]*pb.MigrateLocation, error) {
	locations := make([]*pb.MigrateLocation, 0, len(args))
	for _, arg := range args {
		storage, bucket, found := strings.Cut(arg, ":")
		if !found {
			return nil, fmt.Errorf("invalid location %q: expected <storage>:<bucket>", arg)
		}
		locations = append(locations, &pb.MigrateLocation{Storage: storage, Bucket: bucket})
	}
	return locations, nil
}

func locationArgs(_ *cobra.Command, args []string) error {
	_, err := parseLocations(args...)
	return err
}

func init() {
	rootCmd.AddCommand(diffCmd)
}
