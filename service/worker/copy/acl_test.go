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

package copy

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

const (
	sourceOwnerID  = "source-owner"
	targetOwnerID  = "target-owner"
	otherGranteeID = "another-user"
	groupURI       = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"
)

func TestMinIOPlaceholderACL(t *testing.T) {
	r := require.New(t)
	owner := &types.Owner{}
	grants := []types.Grant{{
		Grantee:    &types.Grantee{Type: types.TypeCanonicalUser},
		Permission: types.PermissionFullControl,
	}}

	r.True(IsMinIOPlaceholderACL(owner, grants))
	r.False(IsMinIOPlaceholderACL(nil, nil))

	grants[0].Grantee.ID = aws.String(otherGranteeID)
	r.False(IsMinIOPlaceholderACL(owner, grants), "a real grant needs an owner mapping")
}

func TestACLVersionID(t *testing.T) {
	r := require.New(t)
	object := File{Name: "object"}
	r.Nil(object.versionID(), "a current-version request must omit the version query")

	object.Version = "version-1"
	r.Equal(object.Version, aws.ToString(object.versionID()))
}

func TestMapOwnersACL(t *testing.T) {
	source := &types.Owner{ID: aws.String(sourceOwnerID)}
	target := &types.Owner{ID: aws.String(targetOwnerID)}
	grants := []types.Grant{
		{
			Grantee: &types.Grantee{
				ID:   source.ID,
				Type: types.TypeCanonicalUser,
			},
			Permission: types.PermissionFullControl,
		},
		{
			Grantee: &types.Grantee{
				ID:   aws.String(otherGranteeID),
				Type: types.TypeCanonicalUser,
			},
			Permission: types.PermissionRead,
		},
		{
			Grantee: &types.Grantee{
				Type: types.TypeGroup,
				URI:  aws.String(groupURI),
			},
			Permission: types.PermissionReadAcp,
		},
	}

	t.Run("remap only the owner grant without changing the source", func(t *testing.T) {
		r := require.New(t)
		policy, err := MapOwnersACL(source, grants, target, false)
		r.NoError(err)
		r.Equal(target, policy.Owner)
		r.Len(policy.Grants, len(grants))
		r.Equal(targetOwnerID, aws.ToString(policy.Grants[0].Grantee.ID))
		r.Equal(types.PermissionFullControl, policy.Grants[0].Permission)
		r.Equal(grants[1:], policy.Grants[1:])
		r.Equal(sourceOwnerID, aws.ToString(grants[0].Grantee.ID))
	})

	t.Run("preserve grants while changing ownership", func(t *testing.T) {
		r := require.New(t)
		policy, err := MapOwnersACL(source, grants, target, true)
		r.NoError(err)
		r.Equal(target, policy.Owner)
		r.Equal(grants, policy.Grants)
	})

	t.Run("a group grant has no canonical owner ID to remap", func(t *testing.T) {
		r := require.New(t)
		policy, err := MapOwnersACL(nil, grants[2:], nil, false)
		r.NoError(err)
		r.Equal(grants[2:], policy.Grants)
	})

	t.Run("incomplete user ACL cannot be safely remapped", func(t *testing.T) {
		r := require.New(t)
		_, err := MapOwnersACL(nil, grants, target, false)
		r.Error(err)
		_, err = MapOwnersACL(source, grants, &types.Owner{}, false)
		r.Error(err)
		_, err = MapOwnersACL(source, []types.Grant{{}}, target, false)
		r.Error(err)
	})

	t.Run("canonical user grants require an ID even in preserve mode", func(t *testing.T) {
		r := require.New(t)
		grantee := &types.Grantee{Type: types.TypeCanonicalUser}
		grants := []types.Grant{{
			Grantee:    grantee,
			Permission: types.PermissionRead,
		}}

		_, err := MapOwnersACL(source, grants, target, false)
		r.Error(err)

		grantee.ID = aws.String("")
		_, err = MapOwnersACL(source, grants, target, true)
		r.Error(err)
	})
}
