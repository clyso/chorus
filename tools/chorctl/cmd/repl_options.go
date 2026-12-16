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
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/tools/chorctl/internal/api"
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

func replOptionByName(name string) (api.ReplOption, bool) {
	for _, o := range api.ReplOptions {
		if o.Name == name {
			return o, true
		}
	}
	return api.ReplOption{}, false
}

func replOptionNames() string {
	names := make([]string, 0, len(api.ReplOptions))
	for _, o := range api.ReplOptions {
		names = append(names, o.Name)
	}
	return strings.Join(names, ", ")
}

func validateReplOptionsUpdate(set map[string]bool, unset []string) error {
	for _, name := range unset {
		if _, ok := replOptionByName(name); !ok {
			return fmt.Errorf("--unset: unknown option %q, must be one of: %s", name, replOptionNames())
		}
		if _, ok := set[name]; ok {
			return fmt.Errorf("option %q is both set with --%s and in --unset", name, name)
		}
	}
	if len(set) == 0 && len(unset) == 0 {
		return fmt.Errorf("nothing to update: set at least one option flag or --unset")
	}
	return nil
}

func buildAddReplOpts(set map[string]bool) *pb.ReplicationOpts {
	if len(set) == 0 {
		return nil
	}
	opts := &pb.ReplicationOpts{}
	applyReplOptions(opts, set, nil)
	return opts
}

// The update API replaces all options, so options not mentioned must be sent with their current value.
func mergeReplOptions(current *pb.ReplicationOpts, set map[string]bool, unset []string) *pb.ReplicationOpts {
	res := &pb.ReplicationOpts{}
	if current != nil {
		res = proto.Clone(current).(*pb.ReplicationOpts)
	}
	applyReplOptions(res, set, unset)
	return res
}

func applyReplOptions(opts *pb.ReplicationOpts, set map[string]bool, unset []string) {
	for _, o := range api.ReplOptions {
		if val, ok := set[o.Name]; ok {
			*o.Field(opts) = proto.Bool(val)
		}
		if slices.Contains(unset, o.Name) {
			*o.Field(opts) = nil
		}
	}
}
