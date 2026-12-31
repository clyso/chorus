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
	"errors"
	"fmt"
	"os"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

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
	raSSE            string
	raSSEVal         *pb.SSEMode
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

Replication options (versioning, tagging, acl, lifecycle, policy, preserve-acl-grants, sse):
an option that is not set uses the worker's default from its features config.
Copy tags but not ACLs:
  chorctl repl add --from main --to follower --user admin --tagging --acl=false

Restart the replication every day at 02:00 (worker's local time):
  chorctl repl add --from main --to follower --user admin --schedule "0 2 * * *"

Server-side encryption (SSE): Chorus sets the default encryption of the
destination buckets, and the storage encrypts new objects. S3 only. Chorus never
changes the default encryption that a destination bucket already has.
  none    do not set it
  copy    copy it from the source bucket; if the destination cannot use it,
          objects are copied without it and the worker logs a warning
  always  enable SSE-S3 (AES256) on every destination bucket; if the destination
          cannot use it, the bucket fails before existing objects are copied
  chorctl repl add --from main --to follower --user admin --sse copy

Backup: lifecycle, policy, owner and ACL of the source buckets are saved in the
destination buckets but not applied to them. Cannot be changed later, and a
backup cannot be switched:
  chorctl repl add --from main --to follower --user admin --backup --lifecycle --policy

Client-side encryption by Chorus is independent of --sse.
Encryption is optional for current S3 objects. Choose one key or passphrase
flag when adding the replication. Set --versioning=false if the worker copies
all versions by default. Object names stay visible unless you add --obfuscate-names.
For a migration with hidden names, disable --lifecycle and --policy.
A decrypting migration leaves restored objects in place when the encrypted
source objects are deleted.

Encrypt a backup, restore it using the same key and return to backup.
Check repl status and wait for each operation to finish before starting the next.
  chorctl repl add -f main -t follower -u admin -b data --backup --versioning=false --encrypt-with-key '${files:/encrypted-backup.key}' --obfuscate-names
  chorctl repl restore -f main -t follower -u admin -b data
  chorctl repl end-restore -f main -t follower -u admin -b data

Read the same 32-byte key from a file and Vault KV. Both must supply identical bytes.
  chorctl repl add -f main -t follower -u admin -b data --encrypt-with-key '${files:/encrypted-backup.key}'
  chorctl repl add -f follower -t main -u recovery -b data --to-bucket recovered --decrypt-with-key '${accounts:/backups/east:key}'

Derive a key from a passphrase. Use exactly the same bytes in both directions.
  chorctl repl add -f main -t follower -u admin -b data --obfuscate-names --encrypt-with-seed '${files:/encrypted-backup.passphrase}'
  chorctl repl add -f follower -t main -u recovery -b data --to-bucket recovered --decrypt-with-seed '${accounts:/backups/east:password}'

Use a Vault Transit key to wrap the data key. The worker encrypts each object.
  chorctl repl add -f main -t follower -u admin -b data --encrypt-with-key '${backupKeys:/keys/encrypted-backup:name}' --transit --cipher xchacha20-poly1305
  chorctl repl add -f follower -t main -u recovery -b data --to-bucket recovered --decrypt-with-key '${backupKeys:/keys/encrypted-backup:name}' --transit

Literal keys and passphrases can appear in shell history and require
storage.dynamicCredentials.masterPassword on the worker. Public test values only.
  chorctl repl add -f main -t follower -u admin -b data --encrypt-with-key 'example-only-key-32-bytes-long!!'
  chorctl repl add -f follower -t main -u recovery -b data --to-bucket recovered --decrypt-with-key 'example-only-key-32-bytes-long!!'
  chorctl repl add -f main -t follower -u admin -b data --encrypt-with-seed 'public example only'
  chorctl repl add -f follower -t main -u recovery -b data --to-bucket recovered --decrypt-with-seed 'public example only'`,
	PreRunE: func(cmd *cobra.Command, args []string) error {
		if len(args) != 0 {
			return fmt.Errorf("repl add accepts flags only")
		}
		if err := validateEncryptionFlags(cmd, os.Args[1:]); err != nil {
			return err
		}
		if raToBucket != "" && raFromBucket == "" {
			return fmt.Errorf("--from-bucket must be set when --to-bucket is set")
		}
		var err error
		raSSEVal, err = changedSSE(cmd, raSSE)
		if err != nil {
			return err
		}
		if raEventSource != "" {
			raEventSourceVal, err = parseEventSource(raEventSource)
			return err
		}
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		id := buildReplicationID(raUser, raFrom, raTo, raFromBucket, raToBucket)
		mode := pb.ReplicationMode_MODE_MIGRATION
		if raBackup {
			mode = pb.ReplicationMode_MODE_BACKUP
		}
		req := &pb.AddReplicationRequest{
			Id:          id,
			Opts:        buildAddReplOpts(changedReplOptions(cmd, raOpts), changedSchedule(cmd, raSchedule), raSSEVal),
			EventSource: raEventSourceVal,
			Mode:        mode,
		}
		if err := setReplicationEncryption(cmd, req); err != nil {
			return err
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, client := newPolicyClient(ctx)
		defer conn.Close()

		_, err := client.AddReplication(ctx, req)
		if err != nil {
			api.PrintGrpcError(err)
		}
		fmt.Printf("Replication %s created.\n", api.ReplIDToString(id))
		return nil
	},
}

func init() {
	replCmd.AddCommand(addCmd)
	// Flag parsing errors can quote a mistyped key before PreRunE runs.
	addCmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		if missing, ok := errors.AsType[*pflag.ValueRequiredError](err); ok {
			return fmt.Errorf("missing value for --%s", missing.GetFlag().Name)
		}
		if invalid, ok := errors.AsType[*pflag.InvalidValueError](err); ok {
			return fmt.Errorf("invalid value for --%s", invalid.GetFlag().Name)
		}
		return fmt.Errorf("invalid flags for repl add")
	})
	addCmd.Flags().StringVarP(&raFrom, "from", "f", "", "source storage name")
	addCmd.Flags().StringVarP(&raTo, "to", "t", "", "destination storage name")
	addCmd.Flags().StringVarP(&raUser, "user", "u", "", "replication user")
	addCmd.Flags().StringVar(&raEventSource, "event-source", "", "event source: "+eventSourceValues())
	addCmd.Flags().StringVarP(&raFromBucket, "from-bucket", "b", "", "source bucket name; omit for user-level policies")
	addCmd.Flags().StringVar(&raToBucket, "to-bucket", "", "destination bucket name; defaults to from-bucket for bucket-level policies")
	addCmd.Flags().BoolVar(&raBackup, "backup", false, "create a backup: save bucket settings that can break the backup instead of applying them")
	addReplOptionFlags(addCmd, raOpts)
	addScheduleFlag(addCmd, &raSchedule)
	addSSEFlag(addCmd, &raSSE)
	addEncryptionFlags(addCmd)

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
