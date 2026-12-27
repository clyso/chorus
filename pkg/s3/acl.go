// Copyright 2025 Clyso GmbH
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

package s3

import (
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/clyso/chorus/pkg/dom"
)

// The bucket and object handlers map ACLs to the destination owner.
// Backup and restore can send grants on creation when the headers fit.

const (
	RGWOwnerQueryParam   = "rgwx-uid"
	RGWVersionQueryParam = "rgwx-version-id"
	MetadataPrefix       = "x-amz-meta-"

	// RGW's default 16 KiB request limit also covers signed header names and other headers.
	RGWMetadataLimit = 8 << 10
)

var grantHeaderNames = map[types.Permission]string{
	types.PermissionFullControl: "x-amz-grant-full-control",
	types.PermissionRead:        "x-amz-grant-read",
	types.PermissionWrite:       "x-amz-grant-write",
	types.PermissionReadAcp:     "x-amz-grant-read-acp",
	types.PermissionWriteAcp:    "x-amz-grant-write-acp",
}

// IsMinIOPlaceholderACL recognizes the synthetic FULL_CONTROL response returned
// by MinIO's bucket and object ACL handlers. It has no owner or user to transfer.
func IsMinIOPlaceholderACL(owner *types.Owner, grants []types.Grant) bool {
	if owner != nil && aws.ToString(owner.ID) != "" {
		return false
	}
	if len(grants) != 1 || grants[0].Permission != types.PermissionFullControl {
		return false
	}

	grantee := grants[0].Grantee
	return grantee != nil && grantee.Type == types.TypeCanonicalUser && aws.ToString(grantee.ID) == ""
}

// MapOwnersACL transfers ownership to the destination while retaining grants for
// other users and groups. Preserve mode also retains the source owner's grant.
func MapOwnersACL(source *types.Owner, grants []types.Grant, destination *types.Owner, preserve bool) (*types.AccessControlPolicy, error) {
	if len(grants) == 0 && (source == nil || aws.ToString(source.ID) == "") {
		return nil, errors.New("source ACL has neither an owner nor any grants")
	}

	policy := &types.AccessControlPolicy{
		Grants: make([]types.Grant, len(grants)),
	}
	if source != nil && destination != nil {
		policy.Owner = &types.Owner{
			ID:          destination.ID,
			DisplayName: source.DisplayName,
		}
	}

	for i, grant := range grants {
		if grant.Grantee == nil {
			return nil, errors.New("ACL grant has no grantee")
		}

		grantee := *grant.Grantee
		if grantee.Type == types.TypeCanonicalUser && aws.ToString(grantee.ID) == "" {
			return nil, errors.New("unable to identify the canonical user in the ACL grant")
		}

		if !preserve && grantee.ID != nil {
			if source == nil || aws.ToString(source.ID) == "" {
				return nil, errors.New("unable to identify the source ACL owner")
			}
			if *grantee.ID == *source.ID {
				if destination == nil || aws.ToString(destination.ID) == "" {
					return nil, errors.New("unable to identify the destination ACL owner")
				}
				grantee.ID = destination.ID
			}
		}

		policy.Grants[i] = types.Grant{
			Grantee:    &grantee,
			Permission: grant.Permission,
		}
	}

	return policy, nil
}

func ObjectACL(acl *types.AccessControlPolicy) (v dom.ObjectACL) {
	if acl == nil {
		return
	}
	if acl.Owner != nil {
		v.Owner = aws.ToString(acl.Owner.ID)
	}
	v.Grants = make([]dom.ObjectGrant, 0, len(acl.Grants))
	for _, grant := range acl.Grants {
		if grant.Grantee == nil {
			continue
		}
		v.Grants = append(v.Grants, dom.ObjectGrant{
			User:       aws.ToString(grant.Grantee.ID),
			Group:      aws.ToString(grant.Grantee.URI),
			Email:      aws.ToString(grant.Grantee.EmailAddress),
			Permission: string(grant.Permission),
		})
	}
	return v
}

func AccessControlPolicy(v dom.ObjectACL) *types.AccessControlPolicy {
	res := &types.AccessControlPolicy{Grants: make([]types.Grant, 0, len(v.Grants))}
	if v.Owner != "" {
		res.Owner = &types.Owner{ID: aws.String(v.Owner)}
	}
	for _, grant := range v.Grants {
		var grantee types.Grantee
		switch {
		case grant.Group != "":
			grantee.Type = types.TypeGroup
			grantee.URI = &grant.Group
		case grant.Email != "":
			grantee.Type = types.TypeAmazonCustomerByEmail
			grantee.EmailAddress = &grant.Email
		default:
			grantee.Type = types.TypeCanonicalUser
			grantee.ID = &grant.User
		}
		res.Grants = append(res.Grants, types.Grant{
			Grantee:    &grantee,
			Permission: types.Permission(grant.Permission),
		})
	}
	return res
}

// MetadataHeader accepts names with or without the S3 metadata prefix.
func MetadataHeader(name string) string {
	name = strings.ToLower(name)
	if strings.HasPrefix(name, MetadataPrefix) {
		return name
	}
	return MetadataPrefix + name
}

// MetadataSize counts the names and values sent with an object. Include
// grant headers when deciding whether to apply an ACL in the same request.
func MetadataSize(headers ...map[string]string) int {
	size := 0
	for _, fields := range headers {
		for name, value := range fields {
			size += len(MetadataHeader(name)) + len(value)
		}
	}
	return size
}

// GrantHeaders returns the ACL as headers of a write request, or false if they cannot express it.
func GrantHeaders(acl *types.AccessControlPolicy) (map[string]string, bool) {
	if acl == nil || acl.Owner == nil || aws.ToString(acl.Owner.ID) == "" || len(acl.Grants) == 0 {
		return nil, false
	}
	res := map[string]string{}
	for _, grant := range acl.Grants {
		header, ok := grantHeaderNames[grant.Permission]
		if !ok || grant.Grantee == nil {
			return nil, false
		}
		kind := "id"
		value := aws.ToString(grant.Grantee.ID)
		if value == "" {
			kind = "uri"
			value = aws.ToString(grant.Grantee.URI)
		}
		if value == "" || strings.ContainsAny(value, "\",\r\n") {
			return nil, false
		}
		if res[header] != "" {
			res[header] += ","
		}
		res[header] += kind + `="` + value + `"`
	}
	return res, true
}

// RGW does not let an owner without a grant read the object.
func GrantOwnerAccess(policy *types.AccessControlPolicy) {
	if policy.Owner == nil || aws.ToString(policy.Owner.ID) == "" {
		return
	}
	owner := aws.ToString(policy.Owner.ID)
	for _, grant := range policy.Grants {
		if grant.Permission == types.PermissionFullControl && grant.Grantee != nil && aws.ToString(grant.Grantee.ID) == owner {
			return
		}
	}
	policy.Grants = append(policy.Grants, types.Grant{
		Grantee: &types.Grantee{
			Type: types.TypeCanonicalUser,
			ID:   &owner,
		},
		Permission: types.PermissionFullControl,
	})
}
