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
	"cmp"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	"github.com/clyso/chorus/pkg/entity"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"
)

const (
	scheduleOption        = "schedule"
	sseOption             = "sse"
	encryptWithKeyOption  = "encrypt-with-key"
	decryptWithKeyOption  = "decrypt-with-key"
	encryptWithSeedOption = "encrypt-with-seed"
	decryptWithSeedOption = "decrypt-with-seed"
	transitOption         = "transit"
	cipherOption          = "cipher"
	obfuscateNamesOption  = "obfuscate-names"
)

func addReplOptionFlags(cmd *cobra.Command, vals map[string]*bool) {
	for _, o := range api.ReplOptions {
		v := new(bool)
		vals[o.Name] = v
		cmd.Flags().BoolVar(v, o.Name, false, o.Usage)
	}
}

func changedReplOptions(cmd *cobra.Command, vals map[string]*bool) map[string]bool {
	res := map[string]bool{}
	for name, v := range vals {
		if cmd.Flags().Changed(name) {
			res[name] = *v
		}
	}
	return res
}

func addScheduleFlag(cmd *cobra.Command, val *string) {
	cmd.Flags().StringVar(val, scheduleOption, "", `restart the replication on this cron schedule, e.g. "0 2 * * *", in the worker's local time zone`)
}

func changedSchedule(cmd *cobra.Command, val string) *string {
	if !cmd.Flags().Changed(scheduleOption) {
		return nil
	}
	return &val
}

func addSSEFlag(cmd *cobra.Command, val *string) {
	cmd.Flags().StringVar(val, sseOption, "", "server-side encryption (SSE) of destination buckets, S3 only: "+api.SSEModeValues())
}

func changedSSE(cmd *cobra.Command, val string) (*pb.SSEMode, error) {
	if !cmd.Flags().Changed(sseOption) {
		return nil, nil
	}
	mode, ok := api.ParseSSEMode(val)
	if !ok {
		return nil, fmt.Errorf("invalid --%s %q: must be one of: %s", sseOption, val, api.SSEModeValues())
	}
	return &mode, nil
}

func replOptionByName(name string) (api.ReplOption, bool) {
	for _, o := range api.ReplOptions {
		if o.Name == name {
			return o, true
		}
	}
	return api.ReplOption{}, false
}

func replOptionNames() string {
	names := make([]string, 0, len(api.ReplOptions)+2)
	for _, o := range api.ReplOptions {
		names = append(names, o.Name)
	}
	names = append(names, scheduleOption, sseOption)
	return strings.Join(names, ", ")
}

func validateReplOptionsUpdate(set map[string]bool, schedule *string, sse *pb.SSEMode, unset []string) error {
	for _, name := range unset {
		if _, ok := replOptionByName(name); !ok && name != scheduleOption && name != sseOption {
			return fmt.Errorf("--unset: unknown option %q, must be one of: %s", name, replOptionNames())
		}
		if _, ok := set[name]; ok || (name == scheduleOption && schedule != nil) || (name == sseOption && sse != nil) {
			return fmt.Errorf("option %q is both set with --%s and in --unset", name, name)
		}
	}
	if len(set) == 0 && schedule == nil && sse == nil && len(unset) == 0 {
		return fmt.Errorf("nothing to update: set at least one option flag or --unset")
	}
	return nil
}

func addEncryptionFlags(cmd *cobra.Command) {
	f := cmd.Flags()
	f.String(encryptWithKeyOption, "", "encrypt with a 32-byte key or credential reference")
	f.String(decryptWithKeyOption, "", "decrypt with a 32-byte key or credential reference")
	f.String(encryptWithSeedOption, "", "encrypt with a passphrase or credential reference")
	f.String(decryptWithSeedOption, "", "decrypt with a passphrase or credential reference")
	cmd.MarkFlagsMutuallyExclusive(encryptWithKeyOption, decryptWithKeyOption, encryptWithSeedOption, decryptWithSeedOption)

	f.Bool(transitOption, false, "use the referenced Vault Transit key to wrap or unwrap object keys")
	f.Bool(obfuscateNamesOption, false, "hide object names when encrypting, detected automatically on decryption")

	ciphers := []string{
		string(entity.CipherAES256GCMHKDF),
		string(entity.CipherAES128GCMHKDF),
		string(entity.CipherAES256CTRHMACSHA256),
		string(entity.CipherAES128CTRHMACSHA256),
		string(entity.CipherChaCha20Poly1305),
		string(entity.CipherXChaCha20Poly1305),
	}
	f.String(cipherOption, string(entity.DefaultCipher), "encryption cipher ("+strings.Join(ciphers, ", ")+")")
}

// A missing string value can swallow an encryption flag. Repeating the
// preceding flag then hides the mistake from Cobra's parsed values.
func validateEncryptionFlags(cmd *cobra.Command, args []string) error {
	flags := cmd.Flags()
	seen := map[string]struct{}{}
	for i, arg := range args {
		flag, _, inline := strings.Cut(arg, "=")
		name := strings.TrimLeftFunc(flag, func(r rune) bool { return unicode.Is(unicode.Dash, r) })
		if name == flag {
			continue
		}
		switch name {
		case encryptWithKeyOption, decryptWithKeyOption, encryptWithSeedOption, decryptWithSeedOption,
			cipherOption, transitOption, obfuscateNamesOption:
		default:
			continue
		}

		if flag != "--"+name {
			return fmt.Errorf("use --%s with two hyphens", name)
		}
		if _, ok := seen[name]; ok {
			return fmt.Errorf("specify --%s only once", name)
		}
		seen[name] = struct{}{}

		if !flags.Changed(name) {
			return fmt.Errorf("missing value before --%s", name)
		}
		if !inline && cmd.Flag(name).NoOptDefVal == "" &&
			i+1 < len(args) && strings.HasPrefix(args[i+1], "-") {
			return fmt.Errorf("missing value for --%s, use --%s=VALUE if it starts with a dash", name, name)
		}
	}
	return nil
}

func setReplicationEncryption(cmd *cobra.Command, req *pb.AddReplicationRequest) error {
	flags := cmd.Flags()
	changedString := func(name string) *string {
		if !flags.Changed(name) {
			return nil
		}
		return new(cmd.Flag(name).Value.String())
	}

	opts := req.Opts
	if opts == nil {
		opts = &pb.ReplicationOpts{}
	}

	encrypt := cmp.Or(changedString(encryptWithKeyOption), changedString(encryptWithSeedOption))
	decrypt := cmp.Or(changedString(decryptWithKeyOption), changedString(decryptWithSeedOption))
	writerOptions := flags.Changed(cipherOption) || flags.Changed(obfuscateNamesOption)
	switch {
	case encrypt != nil:
		opts.EncryptionMode = pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum()
		opts.KeyMaterial = encrypt
	case decrypt != nil:
		if req.Mode == pb.ReplicationMode_MODE_BACKUP {
			return fmt.Errorf("--backup cannot be combined with a decryption flag, use repl restore to decrypt a backup")
		}
		if writerOptions {
			return fmt.Errorf("--cipher and --obfuscate-names apply only to encryption")
		}
		opts.EncryptionMode = pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT.Enum()
		opts.KeyMaterial = decrypt
	case writerOptions || flags.Changed(transitOption):
		return fmt.Errorf("choose --encrypt-with-key, --decrypt-with-key, --encrypt-with-seed or --decrypt-with-seed")
	default:
		return nil
	}

	if opts.GetKeyMaterial() == "" {
		return fmt.Errorf("supply a nonempty key, passphrase or credential reference")
	}
	for _, name := range []string{
		"from-bucket",
		"to-bucket",
	} {
		if bucket := changedString(name); bucket != nil && *bucket == "" {
			return fmt.Errorf("--%s requires a bucket name", name)
		}
	}

	transit, _ := flags.GetBool(transitOption)
	switch {
	case flags.Changed(encryptWithSeedOption) || flags.Changed(decryptWithSeedOption):
		if transit {
			return fmt.Errorf("--transit requires --encrypt-with-key or --decrypt-with-key")
		}
		opts.KeyKind = pb.KeyKind_KEY_KIND_SEED.Enum()
	case transit:
		opts.KeyKind = pb.KeyKind_KEY_KIND_TRANSIT.Enum()
	default:
		opts.KeyKind = pb.KeyKind_KEY_KIND_RAW.Enum()
	}

	opts.Cipher = changedString(cipherOption)
	if flags.Changed(obfuscateNamesOption) {
		hide, _ := flags.GetBool(obfuscateNamesOption)
		opts.ObfuscateNames = &hide
	}

	if opts.Cipher != nil && *opts.Cipher == "" {
		return fmt.Errorf("--cipher requires a cipher name")
	}

	req.Opts = opts
	return nil
}

func buildAddReplOpts(set map[string]bool, schedule *string, sse *pb.SSEMode) *pb.ReplicationOpts {
	if len(set) == 0 && schedule == nil && sse == nil {
		return nil
	}
	opts := &pb.ReplicationOpts{}
	applyReplOptions(opts, set, schedule, sse, nil)
	return opts
}

// The update API replaces all options, so options not mentioned must be sent with their current value.
func mergeReplOptions(current *pb.ReplicationOpts, set map[string]bool, schedule *string, sse *pb.SSEMode, unset []string) *pb.ReplicationOpts {
	res := &pb.ReplicationOpts{}
	if current != nil {
		res = proto.Clone(current).(*pb.ReplicationOpts)
	}
	applyReplOptions(res, set, schedule, sse, unset)
	return res
}

func applyReplOptions(opts *pb.ReplicationOpts, set map[string]bool, schedule *string, sse *pb.SSEMode, unset []string) {
	for _, o := range api.ReplOptions {
		if val, ok := set[o.Name]; ok {
			*o.Field(opts) = proto.Bool(val)
		}
		if slices.Contains(unset, o.Name) {
			*o.Field(opts) = nil
		}
	}
	if schedule != nil {
		opts.Schedule = schedule
	}
	if slices.Contains(unset, scheduleOption) {
		opts.Schedule = nil
	}
	if sse != nil {
		opts.Sse = sse
	}
	if slices.Contains(unset, sseOption) {
		opts.Sse = nil
	}
}
