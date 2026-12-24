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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/clyso/chorus/pkg/s3"
)

const (
	userMetaPrefix = "x-amz-meta-"
	// sourceMetaHeader holds the values that S3 cannot keep, as base64url of the JSON of backupDocument.
	sourceMetaHeader = userMetaPrefix + "chorus-source"
	// sidecarMetaHeader marks an object with a sidecar. Its value is "<source ETag>;<source mtime>": a sidecar
	// with other values belongs to a copy that did not finish.
	sidecarMetaHeader    = userMetaPrefix + "chorus-sidecar"
	sidecarMarkSeparator = ";"

	backupFormatVersion = 1
	sidecarDir          = "objects/"
	maxObjectNameSize   = 1024

	// S3 allows 2 KB for names and values. Some storages also count other headers, so leave room for them.
	defaultMetadataLimit = 1536
	// RGW limits all headers of a request to 16 KB, and signing sends the header names twice.
	cephMetadataLimit = 8 << 10

	nullVersionID = "null"
)

var grantHeaderNames = map[types.Permission]string{
	types.PermissionFullControl: "x-amz-grant-full-control",
	types.PermissionRead:        "x-amz-grant-read",
	types.PermissionWrite:       "x-amz-grant-write",
	types.PermissionReadAcp:     "x-amz-grant-read-acp",
	types.PermissionWriteAcp:    "x-amz-grant-write-acp",
}

var errSidecarMismatch = errors.New("sidecar belongs to another copy of the object")

// backupValues is what a backup keeps about a source object in addition to content and standard headers.
type backupValues struct {
	UserMetadata map[string]string
	// VersionID can be empty for an object of an unversioned bucket.
	VersionID string
	sourceValues
	// Partial is true if the values are in a sidecar that was not read: only VersionID, ETag and MTime are set.
	Partial bool
}

type sourceValues struct {
	MTime time.Time `json:"mtime"`
	ETag  string    `json:"etag"`
	// Owner and Grants are empty if ACLOnObject is set, or if the source ACL is unknown.
	Owner  string        `json:"owner,omitempty"`
	Grants []backupGrant `json:"acl,omitempty"`
	// ACLOnObject means that the backup object itself has the owner and ACL of the source.
	ACLOnObject bool `json:"acl_on_object,omitempty"`
	// Tags are empty if the backup object itself has the tags of the source.
	Tags map[string]string `json:"tags,omitempty"`
}

// backupGrant has one of User, Group and Email.
type backupGrant struct {
	User       string `json:"u,omitempty"`
	Group      string `json:"g,omitempty"`
	Email      string `json:"m,omitempty"`
	Permission string `json:"p"`
}

// backupDocument is the JSON of the metadata header and of the sidecar. Only the sidecar has user metadata.
type backupDocument struct {
	UserMetadata map[string]string `json:"metadata,omitempty"`
	sourceValues
	Format int `json:"v"`
}

func (v *sourceValues) setACL(acl *types.AccessControlPolicy) {
	if acl == nil {
		return
	}
	if acl.Owner != nil {
		v.Owner = aws.ToString(acl.Owner.ID)
	}
	v.Grants = make([]backupGrant, 0, len(acl.Grants))
	for _, grant := range acl.Grants {
		if grant.Grantee == nil {
			continue
		}
		v.Grants = append(v.Grants, backupGrant{
			User:       aws.ToString(grant.Grantee.ID),
			Group:      aws.ToString(grant.Grantee.URI),
			Email:      aws.ToString(grant.Grantee.EmailAddress),
			Permission: string(grant.Permission),
		})
	}
}

func (v *sourceValues) acl() *types.AccessControlPolicy {
	res := &types.AccessControlPolicy{Grants: make([]types.Grant, 0, len(v.Grants))}
	if v.Owner != "" {
		res.Owner = &types.Owner{ID: aws.String(v.Owner)}
	}
	for _, grant := range v.Grants {
		grantee := &types.Grantee{Type: types.TypeCanonicalUser, ID: aws.String(grant.User)}
		switch {
		case grant.Group != "":
			grantee = &types.Grantee{Type: types.TypeGroup, URI: aws.String(grant.Group)}
		case grant.Email != "":
			grantee = &types.Grantee{Type: types.TypeAmazonCustomerByEmail, EmailAddress: aws.String(grant.Email)}
		}
		res.Grants = append(res.Grants, types.Grant{Grantee: grantee, Permission: types.Permission(grant.Permission)})
	}
	return res
}

// grantHeaders returns the ACL as headers of a write request, or false if they cannot express it.
func grantHeaders(acl *types.AccessControlPolicy) (map[string]string, bool) {
	if acl == nil || acl.Owner == nil || aws.ToString(acl.Owner.ID) == "" || len(acl.Grants) == 0 {
		return nil, false
	}
	res := map[string]string{}
	for _, grant := range acl.Grants {
		header, ok := grantHeaderNames[grant.Permission]
		if !ok || grant.Grantee == nil {
			return nil, false
		}
		kind, value := "id", aws.ToString(grant.Grantee.ID)
		if value == "" {
			kind, value = "uri", aws.ToString(grant.Grantee.URI)
		}
		if value == "" || strings.ContainsAny(value, `",`) {
			return nil, false
		}
		if res[header] != "" {
			res[header] += ","
		}
		res[header] += kind + `="` + value + `"`
	}
	return res, true
}

func (v *sourceValues) hasACL() bool {
	return v.Owner != "" || len(v.Grants) > 0
}

func (v *sourceValues) sameACL(other sourceValues) bool {
	return v.Owner == other.Owner && hasGrants(v.Grants, other.Grants) && hasGrants(other.Grants, v.Grants)
}

func hasGrants(all, some []backupGrant) bool {
	return !slices.ContainsFunc(some, func(grant backupGrant) bool { return !slices.Contains(all, grant) })
}

func isSameACL(a, b *types.AccessControlPolicy) bool {
	var aValues, bValues sourceValues
	aValues.setACL(a)
	bValues.setACL(b)
	return aValues.sameACL(bValues)
}

// encode returns the metadata of the backup object. If the values do not fit into the limit, it also returns the sidecar content.
func (v *backupValues) encode(limit int) (metadata map[string]string, sidecar []byte, err error) {
	doc := backupDocument{Format: backupFormatVersion, sourceValues: v.sourceValues}
	data, err := json.Marshal(doc)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to encode source values: %w", err)
	}
	metadata = map[string]string{}
	if v.VersionID != "" {
		metadata[CChorusSourceVersionIDMetaHeader] = v.VersionID
	}
	inline := maps.Clone(metadata)
	inline[sourceMetaHeader] = base64.RawURLEncoding.EncodeToString(data)
	maps.Copy(inline, v.UserMetadata)
	if metadataSize(inline) <= limit {
		return inline, nil, nil
	}

	doc.UserMetadata = v.UserMetadata
	sidecar, err = json.Marshal(doc)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to encode sidecar: %w", err)
	}
	metadata[sidecarMetaHeader] = v.ETag + sidecarMarkSeparator + v.MTime.UTC().Format(time.RFC3339Nano)
	return metadata, sidecar, nil
}

// decodeBackup reads the metadata of a backup object. It returns nil if Chorus stored no values there.
func decodeBackup(metadata map[string]string) (res *backupValues, err error) {
	res = &backupValues{UserMetadata: userMetadata(metadata)}
	var source, sidecar string
	for name, value := range metadata {
		switch metaHeader(name) {
		case CChorusSourceVersionIDMetaHeader:
			res.VersionID = value
		case sidecarMetaHeader:
			sidecar = value
		case sourceMetaHeader:
			source = value
		}
	}
	if sidecar != "" {
		etag, mtime, _ := strings.Cut(sidecar, sidecarMarkSeparator)
		res.MTime, err = time.Parse(time.RFC3339Nano, mtime)
		if err != nil {
			return nil, fmt.Errorf("unable to decode sidecar mark: %w", err)
		}
		res.ETag = etag
		res.Partial = true
		return res, nil
	}
	if source == "" {
		return nil, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(source)
	if err != nil {
		return nil, fmt.Errorf("unable to decode source values: %w", err)
	}
	doc, err := decodeDocument(data)
	if err != nil {
		return nil, err
	}
	res.sourceValues = doc.sourceValues
	return res, nil
}

func (v *backupValues) addSidecar(data []byte) error {
	doc, err := decodeDocument(data)
	if err != nil {
		return err
	}
	if doc.ETag != v.ETag || !doc.MTime.Equal(v.MTime) {
		return errSidecarMismatch
	}
	v.sourceValues = doc.sourceValues
	v.UserMetadata = doc.UserMetadata
	v.Partial = false
	return nil
}

func decodeDocument(data []byte) (*backupDocument, error) {
	var doc backupDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("unable to decode source values: %w", err)
	}
	if doc.Format != backupFormatVersion {
		return nil, fmt.Errorf("unsupported format %d of source values", doc.Format)
	}
	return &doc, nil
}

// sidecarName returns false if the name is longer than S3 allows.
func sidecarName(prefix, object, versionID string) (string, bool) {
	name := prefix + sidecarDir + object
	if versionID != "" {
		name += "/" + versionID
	}
	return name, len(name) <= maxObjectNameSize
}

func metadataLimit(provider s3.Provider) int {
	if provider == s3.ProviderCeph {
		return cephMetadataLimit
	}
	return defaultMetadataLimit
}

func metadataSize(metadata map[string]string) int {
	size := 0
	for name, value := range metadata {
		size += len(metaHeader(name)) + len(value)
	}
	return size
}

// metaHeader returns the header of a metadata name, which can come without the prefix.
func metaHeader(name string) string {
	name = strings.ToLower(name)
	if strings.HasPrefix(name, userMetaPrefix) {
		return name
	}
	return userMetaPrefix + name
}

// userMetadata drops the values of Chorus, which a source object also has if Chorus migrated it before.
func userMetadata(metadata map[string]string) map[string]string {
	res := make(map[string]string, len(metadata))
	for name, value := range metadata {
		switch metaHeader(name) {
		case CChorusSourceVersionIDMetaHeader, sidecarMetaHeader, sourceMetaHeader:
		default:
			res[name] = value
		}
	}
	return res
}

func sameMetadata(a, b map[string]string) bool {
	normalize := func(metadata map[string]string) map[string]string {
		res := make(map[string]string, len(metadata))
		for name, value := range metadata {
			res[metaHeader(name)] = strings.TrimSpace(value)
		}
		return res
	}
	return maps.Equal(normalize(a), normalize(b))
}

// isRealVersion is false for objects written without versioning or while it was suspended.
func isRealVersion(versionID string) bool {
	return versionID != "" && versionID != nullVersionID
}

func realVersion(versionID string) string {
	if isRealVersion(versionID) {
		return versionID
	}
	return ""
}

// sameVersion treats a missing version ID as null: RGW does not return the ID of a null version in HeadObject.
func sameVersion(a, b string) bool {
	return a == b || !isRealVersion(a) && !isRealVersion(b)
}
