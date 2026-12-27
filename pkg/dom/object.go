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

package dom

import "slices"

type Object struct {
	Bucket  string
	Name    string
	Version string
}

// ObjectACL contains the original owner and grants saved with a backup.
type ObjectACL struct {
	Owner  string        `json:"owner,omitempty"`
	Grants []ObjectGrant `json:"acl,omitempty"`
}

// ObjectGrant has one of User, Group and Email.
type ObjectGrant struct {
	User       string `json:"u,omitempty"`
	Group      string `json:"g,omitempty"`
	Email      string `json:"m,omitempty"`
	Permission string `json:"p"`
}

// RestoredAs retains the original grants and keeps the copy readable by
// its new owner when the destination cannot preserve ownership.
func (v ObjectACL) RestoredAs(owner string) ObjectACL {
	if owner == "" || owner == v.Owner {
		return v
	}
	v.Owner = owner
	grant := ObjectGrant{
		User:       owner,
		Permission: "FULL_CONTROL",
	}
	if !slices.Contains(v.Grants, grant) {
		v.Grants = append(slices.Clone(v.Grants), grant)
	}
	return v
}

func (v ObjectACL) Equal(other ObjectACL) bool {
	return v.Owner == other.Owner && hasGrants(v.Grants, other.Grants) && hasGrants(other.Grants, v.Grants)
}

func hasGrants(all, required []ObjectGrant) bool {
	for _, grant := range required {
		if !slices.Contains(all, grant) {
			return false
		}
	}
	return true
}
