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
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	replRawKey     = "example-only-key-32-bytes-long!!"
	replPassphrase = "  test phrase: café = demo  "
	replTransitKey = "${backupKeys:/keys/encrypted-backup:name}"
)

func TestChangedReplOptions(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want map[string]bool
	}{
		{name: "no flags", args: nil, want: map[string]bool{}},
		{name: "bare flag is true", args: []string{"--tagging"}, want: map[string]bool{"tagging": true}},
		{
			name: "explicit values",
			args: []string{"--acl=false", "--preserve-acl-grants=true", "--versioning=false"},
			want: map[string]bool{"acl": false, "preserve-acl-grants": true, "versioning": false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			cmd := &cobra.Command{}
			vals := map[string]*bool{}
			addReplOptionFlags(cmd, vals)
			r.NoError(cmd.ParseFlags(tt.args))
			r.Equal(tt.want, changedReplOptions(cmd, vals))
		})
	}
}

func TestBuildAddReplOpts(t *testing.T) {
	tests := []struct {
		name     string
		set      map[string]bool
		schedule *string
		sse      *pb.SSEMode
		want     *pb.ReplicationOpts
	}{
		{name: "defaults send no opts", want: nil},
		{
			name:     "schedule only",
			schedule: proto.String("0 2 * * *"),
			want:     &pb.ReplicationOpts{Schedule: proto.String("0 2 * * *")},
		},
		{
			name: "some options",
			set:  map[string]bool{"tagging": false, "lifecycle": true},
			want: &pb.ReplicationOpts{Tagging: proto.Bool(false), Lifecycle: proto.Bool(true)},
		},
		{
			name: "sse only",
			sse:  pb.SSEMode_SSE_MODE_NONE.Enum(),
			want: &pb.ReplicationOpts{Sse: pb.SSEMode_SSE_MODE_NONE.Enum()},
		},
		{
			name: "dashed option name",
			set:  map[string]bool{"policy": true, "preserve-acl-grants": false},
			want: &pb.ReplicationOpts{Policy: proto.Bool(true), PreserveAclGrants: proto.Bool(false)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			got := buildAddReplOpts(tt.set, tt.schedule, tt.sse)
			r.True(proto.Equal(tt.want, got), "want %v, got %v", tt.want, got)
		})
	}
}

func TestMergeReplOptions(t *testing.T) {
	tests := []struct {
		name     string
		current  *pb.ReplicationOpts
		set      map[string]bool
		schedule *string
		sse      *pb.SSEMode
		unset    []string
		want     *pb.ReplicationOpts
	}{
		{
			name:    "nil current",
			current: nil,
			set:     map[string]bool{"acl": true},
			want:    &pb.ReplicationOpts{Acl: proto.Bool(true)},
		},
		{
			name: "keeps other options",
			current: &pb.ReplicationOpts{
				Versioning: proto.Bool(false),
				Tagging:    proto.Bool(false),
			},
			set: map[string]bool{"tagging": true},
			want: &pb.ReplicationOpts{
				Versioning: proto.Bool(false),
				Tagging:    proto.Bool(true),
			},
		},
		{
			name: "unset removes option",
			current: &pb.ReplicationOpts{
				Acl:    proto.Bool(false),
				Policy: proto.Bool(true),
			},
			set:   map[string]bool{"lifecycle": false},
			unset: []string{"acl"},
			want: &pb.ReplicationOpts{
				Policy:    proto.Bool(true),
				Lifecycle: proto.Bool(false),
			},
		},
		{
			name:    "unset of option not set is a no-op",
			current: &pb.ReplicationOpts{Tagging: proto.Bool(true)},
			unset:   []string{"preserve-acl-grants"},
			want:    &pb.ReplicationOpts{Tagging: proto.Bool(true)},
		},
		{
			name:    "keeps schedule",
			current: &pb.ReplicationOpts{Schedule: proto.String("0 2 * * *")},
			set:     map[string]bool{"acl": true},
			want:    &pb.ReplicationOpts{Acl: proto.Bool(true), Schedule: proto.String("0 2 * * *")},
		},
		{
			name:     "changes schedule and keeps options",
			current:  &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("0 2 * * *")},
			schedule: proto.String("30 3 * * 0"),
			want:     &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("30 3 * * 0")},
		},
		{
			name:    "unset removes schedule",
			current: &pb.ReplicationOpts{Tagging: proto.Bool(true), Schedule: proto.String("0 2 * * *")},
			unset:   []string{"schedule"},
			want:    &pb.ReplicationOpts{Tagging: proto.Bool(true)},
		},
		{
			name:    "unset removes sse",
			current: &pb.ReplicationOpts{Tagging: proto.Bool(true), Sse: pb.SSEMode_SSE_MODE_COPY.Enum()},
			unset:   []string{"sse"},
			want:    &pb.ReplicationOpts{Tagging: proto.Bool(true)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var before *pb.ReplicationOpts
			if tt.current != nil {
				before = proto.Clone(tt.current).(*pb.ReplicationOpts)
			}
			got := mergeReplOptions(tt.current, tt.set, tt.schedule, tt.sse, tt.unset)
			r.True(proto.Equal(tt.want, got), "want %v, got %v", tt.want, got)
			r.True(proto.Equal(before, tt.current), "current opts must not be modified")
		})
	}
}

func TestValidateReplOptionsUpdate(t *testing.T) {
	tests := []struct {
		name     string
		set      map[string]bool
		schedule *string
		sse      *pb.SSEMode
		unset    []string
		wantErr  string
	}{
		{name: "set only", set: map[string]bool{"tagging": true}},
		{name: "unset only", unset: []string{"acl", "preserve-acl-grants"}},
		{name: "set and unset different options", set: map[string]bool{"acl": false}, unset: []string{"tagging"}},
		{name: "nothing to update", wantErr: "nothing to update"},
		{name: "unknown unset option", unset: []string{"foo"}, wantErr: `unknown option "foo"`},
		{name: "event source cannot be unset", unset: []string{"event-source"}, wantErr: `unknown option "event-source"`},
		{name: "same option set and unset", set: map[string]bool{"acl": true}, unset: []string{"acl"}, wantErr: `"acl" is both set`},
		{name: "schedule only", schedule: proto.String("0 2 * * *")},
		{name: "unset schedule", unset: []string{"schedule"}},
		{name: "schedule set and unset", schedule: proto.String("0 2 * * *"), unset: []string{"schedule"}, wantErr: `"schedule" is both set`},
		{name: "sse only", sse: pb.SSEMode_SSE_MODE_NONE.Enum()},
		{name: "sse set and unset", sse: pb.SSEMode_SSE_MODE_COPY.Enum(), unset: []string{"sse"}, wantErr: `"sse" is both set`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			err := validateReplOptionsUpdate(tt.set, tt.schedule, tt.sse, tt.unset)
			if tt.wantErr == "" {
				r.NoError(err)
				return
			}
			r.ErrorContains(err, tt.wantErr)
		})
	}
}

func TestCLIReplicationEncryption(t *testing.T) {
	r := require.New(t)
	saved := &pb.Replication{
		EncryptionMode: pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum(),
		Cipher:         new("chacha20-poly1305"),
		KeyKind:        pb.KeyKind_KEY_KIND_TRANSIT.Enum(),
		Names:          new("obfuscated"),
		Opts: &pb.ReplicationOpts{
			Tagging:  new(false),
			Schedule: new("0 2 * * *"),
		},
	}
	server, backend := newPolicyTestGateway(t, &policyTestServer{repl: saved})
	out, err := runTestChorctl(t, server.URL, "repl", "add", "--help")
	r.NoError(err, out)
	r.Contains(out, "--obfuscate-names")
	r.Empty(backend.takeRequests())

	id := &pb.ReplicationID{
		User:        "admin",
		FromStorage: "main",
		ToStorage:   "follower",
	}
	add := func(flags ...string) *pb.AddReplicationRequest {
		t.Helper()
		args := strings.Fields("repl add -f main -t follower -u admin")
		out, err := runTestChorctl(t, server.URL, append(args, flags...)...)
		r.NoError(err)
		requests := backend.takeRequests()
		r.Len(requests, 1)
		req := requests[0].(*pb.AddReplicationRequest)
		if key := req.Opts.GetKeyMaterial(); key != "" {
			r.NotContains(out, key)
		}
		return req
	}
	r.True(proto.Equal(&pb.AddReplicationRequest{Id: id}, add()), "ordinary add must omit all encryption fields")

	backup := add("--backup", "--encrypt-with-seed", replPassphrase, "--obfuscate-names")
	r.Equal(pb.ReplicationMode_MODE_BACKUP, backup.Mode)
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT, backup.GetOpts().GetEncryptionMode())
	r.True(backup.GetOpts().GetObfuscateNames())

	t.Log("Encrypt all buckets on a schedule and hide object names")
	request := add("--encrypt-with-key", replTransitKey, "--transit", "--obfuscate-names",
		"--cipher", "chacha20-poly1305", "--tagging=false", "--schedule", "0 2 * * *")
	r.True(proto.Equal(&pb.AddReplicationRequest{
		Id: id,
		Opts: &pb.ReplicationOpts{
			Tagging:        saved.Opts.Tagging,
			Schedule:       saved.Opts.Schedule,
			EncryptionMode: saved.EncryptionMode,
			KeyMaterial:    new(replTransitKey),
			KeyKind:        saved.KeyKind,
			Cipher:         saved.Cipher,
			ObfuscateNames: new(true),
		},
	}, request), "encryption and schedule must be sent in the same options")

	t.Log("Remove the schedule without sending the encryption settings")
	out, err = runTestChorctl(t, server.URL, "repl", "update", "-f", "main", "-t", "follower", "-u", "admin", "--unset", "schedule")
	r.NoError(err, out)
	requests := backend.takeRequests()
	r.Len(requests, 2)
	r.True(proto.Equal(&pb.UpdateReplicationOptionsRequest{
		Id:   id,
		Opts: &pb.ReplicationOpts{Tagging: new(false)},
	}, requests[1]))

	t.Log("A raw key can be a literal or an existing file or KV reference")
	for _, source := range []string{
		"${files:/encrypted-backup.key}",
		"${accounts:/backups/east:key}",
		replRawKey,
	} {
		request := add("--encrypt-with-key", source).Opts
		r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT, request.GetEncryptionMode())
		r.Equal(source, request.GetKeyMaterial())
		r.Equal(pb.KeyKind_KEY_KIND_RAW, request.GetKeyKind())
		r.Nil(request.ObfuscateNames)
		r.Nil(request.Cipher)
	}

	t.Log("Passphrases preserve whitespace and can be exactly 32 bytes")
	for _, source := range []string{
		"format",
		replPassphrase,
		replRawKey,
		"${files:/encrypted-backup.passphrase}",
		"${accounts:/backups/east:password}",
	} {
		request := add("--encrypt-with-seed", source, "--obfuscate-names=false").Opts
		r.Equal(source, request.GetKeyMaterial())
		r.Equal(pb.KeyKind_KEY_KIND_SEED, request.GetKeyKind())
		r.Equal(new(false), request.ObfuscateNames)
	}

	t.Log("Recovery leaves the name mode and cipher unset")
	recovery := add("--from-bucket", "photos-archive", "--to-bucket", "photos-recovered", "--decrypt-with-key", replRawKey).Opts
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT, recovery.GetEncryptionMode())
	r.Equal(pb.KeyKind_KEY_KIND_RAW, recovery.GetKeyKind())
	r.Equal(replRawKey, recovery.GetKeyMaterial())
	r.Nil(recovery.ObfuscateNames)
	r.Nil(recovery.Cipher)
	recovery = add("--decrypt-with-seed=--private.key").Opts
	r.Equal(pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT, recovery.GetEncryptionMode())
	r.Equal(pb.KeyKind_KEY_KIND_SEED, recovery.GetKeyKind())
	r.Equal("--private.key", recovery.GetKeyMaterial())
}

func TestCLIRejectsInvalidReplicationKey(t *testing.T) {
	r := require.New(t)
	server, backend := newPolicyTestGateway(t, &policyTestServer{})
	out, err := runTestChorctl(t, server.URL, "repl", "add", "--tagging=private.key")
	r.Error(err)
	r.Contains(out, "--tagging")
	r.NotContains(out, "private.key")
	out, err = runTestChorctl(t, server.URL, "repl", "add", "--to")
	r.Error(err)
	r.Contains(out, "--to")
	r.Empty(backend.takeRequests())
	for _, flags := range []string{
		"--to-bucket --obfuscate-names --to-bucket photos-archive",
		"--to-bucket --decrypt-with-key=private.key",
		"--to-bucket --encrypt-with-seed=private.key --to-bucket photos-archive",
		"--config –decrypt-with-seed=private.key",
		"--config -encrypt-with-key=private.key",
		"-- encrypt-with-key private.key",
		"–encrypt-with-key private.key",
		"--from-bucket= --to-bucket= --encrypt-with-key=private.key",
		"--to-bucket= --decrypt-with-key=private.key",
		"--obfuscate-names",
		"--obfuscate-names=false",
		"--obfuscate-names=private.key",
		"--decrypt-with-key=private.key --obfuscate-names=false",
		"--encrypt-with-key=private.key --obfuscate-name",
		"--encrypt-with-key=private.key --obfuscate-names --obfuscate-names=false",
		"--transit=private.key",
		"--encrypt-with-seed --tagging=false",
		"--decrypt-with-seed --acl=false",
		"--transit",
		"--cipher=chacha20-poly1305",
		"--encrypt-with-key=private.key --cipher=",
		"--decrypt-with-key=private.key --cipher=aes-256-gcm-hkdf",
		"--backup --decrypt-with-key=private.key",
		"--backup --decrypt-with-seed=private.key",
		"--decrypt-with-key=private.key --encrypt-with-key=private.key",
		"--encrypt-with-seed=private.key --encrypt-with-key=private.key",
		"--encrypt-with-seed=private.key --transit",
		"--decrypt-with-seed=private.key --transit",
		"--encrypt-with-key=",
		"--decrypt-with-seed=",
		"--encrypt-with-seed=one --encrypt-with-seed=private.key",
	} {
		t.Run(flags, func(t *testing.T) {
			r := require.New(t)
			args := strings.Fields("repl add --from main --to follower --user admin --from-bucket photos --to-bucket photos-archive")
			out, err := runTestChorctl(t, server.URL, append(args, strings.Fields(flags)...)...)
			r.Zero(len(backend.takeRequests()), "invalid flags must not send a request")
			r.Error(err, out)
			r.Contains(out, "Run 'chorctl repl add --help'")
			r.NotContains(out, "private.key")
		})
	}
}
