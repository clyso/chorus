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
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
)

const (
	// sourceMetaHeader holds the values that S3 cannot keep, as base64url of the JSON of backupDocument.
	sourceMetaHeader = s3.MetadataPrefix + "chorus-source"
	// sidecarMetaHeader marks an object with a sidecar. Its value is "<source ETag>;<source mtime>": a sidecar
	// with other values belongs to a copy that did not finish.
	sidecarMetaHeader    = s3.MetadataPrefix + "chorus-sidecar"
	sidecarMarkSeparator = ";"

	backupFormatVersion = 1
	sidecarDir          = "objects/"
	maxObjectNameSize   = 1024

	// S3 allows 2 KB for names and values. Some storages also count other headers, so leave room for them.
	defaultMetadataLimit = 1536

	nullVersionID = "null"
)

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
	dom.ObjectACL
	// ACLOnObject means that the backup object itself has the owner and ACL of the source.
	ACLOnObject bool `json:"acl_on_object,omitempty"`
	// Tags are empty if the backup object itself has the tags of the source.
	Tags map[string]string `json:"tags,omitempty"`
}

// backupDocument is the JSON of the metadata header and of the sidecar. Only the sidecar has user metadata.
type backupDocument struct {
	UserMetadata map[string]string `json:"metadata,omitempty"`
	sourceValues
	Format int `json:"v"`
}

func (v *sourceValues) setACL(acl *types.AccessControlPolicy) {
	v.ObjectACL = s3.ObjectACL(acl)
}

func (v *sourceValues) acl() *types.AccessControlPolicy {
	return s3.AccessControlPolicy(v.ObjectACL)
}

func (v *sourceValues) hasACL() bool {
	return v.Owner != "" || len(v.Grants) > 0
}

func (v *sourceValues) sameACL(other sourceValues) bool {
	return v.ObjectACL.Equal(other.ObjectACL)
}

func isSameACL(a, b *types.AccessControlPolicy) bool {
	return s3.ObjectACL(a).Equal(s3.ObjectACL(b))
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
	if s3.MetadataSize(inline) <= limit {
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
		switch s3.MetadataHeader(name) {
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
		return s3.RGWMetadataLimit
	}
	return defaultMetadataLimit
}

// userMetadata drops the values of Chorus, which a source object also has if Chorus migrated it before.
func userMetadata(metadata map[string]string) map[string]string {
	res := make(map[string]string, len(metadata))
	for name, value := range metadata {
		switch s3.MetadataHeader(name) {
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
			res[s3.MetadataHeader(name)] = strings.TrimSpace(value)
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
