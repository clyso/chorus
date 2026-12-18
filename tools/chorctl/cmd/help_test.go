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
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestHelpExamplesUseExistingCommandsAndFlags(t *testing.T) {
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		for _, example := range helpExamples(t, c.Long) {
			t.Run(example, func(t *testing.T) {
				r := require.New(t)
				target, rest, err := rootCmd.Find(strings.Fields(example)[1:])
				r.NoError(err)
				r.NoError(target.ParseFlags(rest))
				args := target.Flags().Args()
				r.False(target.HasSubCommands() && len(args) > 0, "%q has no subcommand %q", target.CommandPath(), args)
				r.NoError(target.ValidateArgs(args))
			})
		}
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(rootCmd)
}

func helpExamples(t *testing.T, help string) []string {
	var res []string
	cur := ""
	for line := range strings.Lines(help) {
		line = strings.TrimSuffix(line, "\n")
		require.False(t, strings.HasSuffix(line, "\\ "), "backslash followed by a space breaks the line continuation: %q", line)
		trimmed := strings.TrimSpace(line)
		if cur == "" && !strings.HasPrefix(trimmed, "chorctl ") {
			continue
		}
		cur += " " + strings.TrimSuffix(trimmed, "\\")
		if !strings.HasSuffix(trimmed, "\\") {
			res = append(res, strings.TrimSpace(cur))
			cur = ""
		}
	}
	return res
}
