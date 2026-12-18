/*
 * Copyright © 2024 Clyso GmbH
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
	"github.com/spf13/cobra"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"
)

var (
	suStorage       string
	suUser          string
	suAlias         string
	suType          string
	suAccessKey     string
	suSecretKey     string
	suSwiftUsername string
	suSwiftPassword string
	suSwiftDomain   string
	suSwiftTenant   string
)

var setUserCmd = &cobra.Command{
	Use:   "set-user",
	Short: "Set user credentials for a storage",
	Long: `Set user credentials for a storage.

For S3 storage type:
  chorctl set-user --storage main --user admin --type s3 --access-key AKID --secret-key SECRET

For an S3 caller using the admin replication policy
  chorctl set-user --storage main --user admin --alias replication --type s3 --access-key AKID --secret-key SECRET

For Swift storage type:
  chorctl set-user --storage main --user admin --type swift --swift-username user --swift-password pass --swift-domain default --swift-tenant tenant`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		// Cobra checks required flags only after PreRunE.
		if err := cmd.ValidateRequiredFlags(); err != nil {
			return err
		}
		if suType != "s3" && suType != "swift" {
			return fmt.Errorf("--type must be either 's3' or 'swift'")
		}
		if cmd.Flags().Changed("alias") {
			if suType != "s3" {
				return fmt.Errorf("--alias requires --type s3")
			}
			if strings.TrimSpace(suAlias) == "" {
				return fmt.Errorf("--alias must name a credential")
			}
		}

		changed := func(names ...string) bool {
			for _, n := range names {
				if cmd.Flags().Changed(n) {
					return true
				}
			}
			return false
		}
		if suType == "s3" {
			if changed("swift-username", "swift-password", "swift-domain", "swift-tenant") {
				return fmt.Errorf("--swift-* flags cannot be used with --type s3")
			}
			if suAccessKey == "" || suSecretKey == "" {
				return fmt.Errorf("--access-key and --secret-key are required for S3 credentials")
			}
		}
		if suType == "swift" {
			if changed("access-key", "secret-key") {
				return fmt.Errorf("--access-key and --secret-key cannot be used with --type swift")
			}
			if suSwiftUsername == "" || suSwiftPassword == "" {
				return fmt.Errorf("--swift-username and --swift-password are required for Swift credentials")
			}
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		conn, err := api.Connect(ctx, address, insecureTLS)
		if err != nil {
			api.Fatal(err.Error())
		}
		defer conn.Close()
		client := pb.NewChorusClient(conn)

		req := &pb.SetUserCredentialsRequest{
			Storage: suStorage,
			User:    suUser,
		}

		if suType == "s3" {
			pair := &pb.S3Credential{
				AccessKey: suAccessKey,
				SecretKey: suSecretKey,
			}
			if suAlias == "" {
				req.S3Cred = pair
			} else {
				// Older Workers must see no ordinary pair to write for this user.
				req.S3AliasCred = &pb.S3AliasCredential{
					Alias:       suAlias,
					Credentials: pair,
				}
			}
		} else {
			req.SwiftCred = &pb.SwiftCredential{
				Username:   suSwiftUsername,
				Password:   suSwiftPassword,
				DomainName: suSwiftDomain,
				TenantName: suSwiftTenant,
			}
		}

		_, err = client.SetUserCredentials(ctx, req)
		if err != nil {
			api.PrintGrpcError(err)
		}
		if suAlias != "" {
			fmt.Printf("Credentials set successfully for alias %q of user %q in storage %q\n", suAlias, suUser, suStorage)
			return
		}
		fmt.Printf("Credentials set successfully for user %q in storage %q\n", suUser, suStorage)
	},
}

func init() {
	rootCmd.AddCommand(setUserCmd)

	setUserCmd.Flags().StringVarP(&suStorage, "storage", "s", "", "storage name")
	setUserCmd.Flags().StringVarP(&suUser, "user", "u", "", "user name")
	setUserCmd.Flags().StringVar(&suAlias, "alias", "", "S3 credential name for a Proxy caller sharing this user's policy")
	setUserCmd.Flags().StringVarP(&suType, "type", "t", "", "credential type: 's3' or 'swift'")
	setUserCmd.Flags().StringVar(&suAccessKey, "access-key", "", "S3 access key")
	setUserCmd.Flags().StringVar(&suSecretKey, "secret-key", "", "S3 secret key")
	setUserCmd.Flags().StringVar(&suSwiftUsername, "swift-username", "", "Swift username")
	setUserCmd.Flags().StringVar(&suSwiftPassword, "swift-password", "", "Swift password")
	setUserCmd.Flags().StringVar(&suSwiftDomain, "swift-domain", "", "Swift domain name")
	setUserCmd.Flags().StringVar(&suSwiftTenant, "swift-tenant", "", "Swift tenant name")

	if err := setUserCmd.MarkFlagRequired("storage"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := setUserCmd.MarkFlagRequired("user"); err != nil {
		logrus.WithError(err).Fatal()
	}
	if err := setUserCmd.MarkFlagRequired("type"); err != nil {
		logrus.WithError(err).Fatal()
	}
}
