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
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestReplRestart_RequiredFlags(t *testing.T) {
	r := require.New(t)
	r.Same(replCmd, restartCmd.Parent(), "restart is a repl subcommand")
	for _, name := range []string{"from", "to", "user"} {
		f := restartCmd.Flags().Lookup(name)
		r.NotNil(f, "flag %q", name)
		r.Contains(f.Annotations, cobra.BashCompOneRequiredFlag, "flag %q must be required", name)
	}
}

func TestReplRestart_ToBucketRequiresFromBucket(t *testing.T) {
	r := require.New(t)
	t.Cleanup(func() { rsFromBucket, rsToBucket = "", "" })
	rsFromBucket, rsToBucket = "", "b2"
	r.Error(restartCmd.PreRunE(restartCmd, nil))
	rsFromBucket = "b1"
	r.NoError(restartCmd.PreRunE(restartCmd, nil))
}
