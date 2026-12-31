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

package backup

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	cadmin "github.com/ceph/go-ceph/rgw/admin"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/cors"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
)

const (
	alice      = "alice"
	bob        = "bob"
	carol      = "carol"
	dave       = "dave"
	backupUser = "backup-user"
	systemUser = env.CCephSystemUserUID

	vault  = "vault"
	kmsKey = "test-key"
)

// dave does not exist on the backup storage
var rgwUsers = map[string][]string{
	sourceStorage: {systemUser, alice, bob, carol, dave},
	backupStorage: {systemUser, alice, bob, carol, backupUser},
}

type client struct {
	*minio.Client
	aws     *awss3.Client
	storage s3.Storage
	user    string
}

func newClient(t *testing.T, address, user string, creds s3.CredentialsV4) client {
	t.Helper()
	storage := s3.Storage{
		StorageAddress: s3.StorageAddress{Address: address, Provider: s3.ProviderCeph},
		Credentials:    map[string]s3.CredentialsV4{chorusUser: creds},
	}
	mc, _ := app.CreateClient(t, storage.StorageAddress, creds)
	return client{Client: mc, aws: s3client.NewAWSClient(storage.StorageAddress, creds), storage: storage, user: user}
}

// startRGW returns clients by storage and user.
func startRGW(t *testing.T) map[string]map[string]client {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	noStdout, noStderr := env.WithDisabledSTDOutLog(), env.WithDisabledSTDErrLog()
	environment, err := env.NewTestEnvironment(ctx, map[string]env.ComponentCreationConfig{
		vault:         env.AsVault(noStdout, noStderr),
		sourceStorage: env.AsCeph(env.WithRGWVault(vault, kmsKey), noStdout, noStderr),
		// it accepts a bucket encryption setting that it cannot use
		backupStorage: env.AsCeph(noStdout, noStderr),
	})
	r.NoError(err)
	t.Cleanup(func() { r.NoError(environment.Terminate(context.WithoutCancel(ctx))) })

	res := map[string]map[string]client{}
	for name, users := range rgwUsers {
		access, err := environment.GetCephAccessConfig(name)
		r.NoError(err)
		address := access.Host.LocalAddress(access.Port)
		admin, err := cadmin.New("http://"+address, access.SystemUser, access.SystemPassword, nil)
		r.NoError(err)
		res[name] = map[string]client{}
		for _, user := range users {
			creds := s3.CredentialsV4{AccessKeyID: access.SystemUser, SecretAccessKey: access.SystemPassword}
			if user != systemUser {
				creds = s3.CredentialsV4{AccessKeyID: name + user, SecretAccessKey: "secret" + user}
				_, err := admin.CreateUser(ctx, cadmin.User{
					ID: user, DisplayName: user, Keys: []cadmin.UserKeySpec{{AccessKey: creds.AccessKeyID, SecretKey: creds.SecretAccessKey}},
				})
				r.NoError(err)
			}
			res[name][user] = newClient(t, address, user, creds)
		}
	}
	return res
}

// grants maps a user or a group to its permissions.
type grants map[string][]string

func (g grants) add(grantee, permission string) {
	g[grantee] = append(slices.Clone(g[grantee]), permission)
	slices.Sort(g[grantee])
}

func toGrants(list []types.Grant) grants {
	res := grants{}
	for _, grant := range list {
		res.add(cmp.Or(aws.ToString(grant.Grantee.ID), aws.ToString(grant.Grantee.URI)), string(grant.Permission))
	}
	return res
}

type version struct {
	ID       string
	MTime    time.Time
	ETag     string
	Content  string
	SSE      string
	Headers  map[string]string
	Metadata map[string]string
	Tags     map[string]string
	Owner    string
	Grants   grants
	Size     int64
	IsMarker bool
}

type bucketState struct {
	Tags       map[string]string
	Owner      string
	Grants     grants
	Versioning string
	Policy     string
	SSE        *types.ServerSideEncryptionByDefault
	Lifecycle  []types.LifecycleRule
	CORS       []cors.Rule
	// Objects have the oldest version first.
	Objects map[string][]version
}

// requireSame compares buckets object by object to keep the output of a failure short.
func requireSame(t *testing.T, want, got map[string]bucketState, msg string) {
	t.Helper()
	r := require.New(t)
	for bucket, w := range want {
		g := got[bucket]
		r.Equal(slices.Sorted(maps.Keys(w.Objects)), slices.Sorted(maps.Keys(g.Objects)), "%s: objects of %s", msg, bucket)
		for name, versions := range w.Objects {
			r.Equal(versions, g.Objects[name], "%s: %q in %s", msg, name, bucket)
		}
		w.Objects, g.Objects = nil, nil
		r.Equal(w, g, "%s: settings of %s", msg, bucket)
	}
}

func (c client) read(t *testing.T, bucket string) bucketState {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	res := bucketState{Objects: map[string][]version{}}
	acl, err := c.aws.GetBucketAcl(ctx, &awss3.GetBucketAclInput{Bucket: &bucket})
	r.NoError(err)
	res.Owner, res.Grants = aws.ToString(acl.Owner.ID), toGrants(acl.Grants)
	versioning, err := c.GetBucketVersioning(ctx, bucket)
	r.NoError(err)
	res.Versioning = versioning.Status
	bucketTags, err := c.GetBucketTagging(ctx, bucket)
	r.NoError(err)
	res.Tags = bucketTags.ToMap()
	bucketCORS, err := c.GetBucketCors(ctx, bucket)
	r.NoError(err)
	r.NotNil(bucketCORS)
	res.CORS = bucketCORS.CORSRules
	res.Policy, err = c.GetBucketPolicy(ctx, bucket)
	r.NoError(err)
	lifecycle, err := c.aws.GetBucketLifecycleConfiguration(ctx, &awss3.GetBucketLifecycleConfigurationInput{Bucket: &bucket})
	if err == nil {
		res.Lifecycle = lifecycle.Rules
	} else {
		r.ErrorContains(err, "NoSuchLifecycleConfiguration")
	}

	encryption, err := c.aws.GetBucketEncryption(ctx, &awss3.GetBucketEncryptionInput{Bucket: &bucket})
	if err == nil {
		r.Len(encryption.ServerSideEncryptionConfiguration.Rules, 1)
		res.SSE = encryption.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault
	} else {
		r.ErrorContains(err, "ServerSideEncryptionConfigurationNotFoundError")
	}

	var objects []minio.ObjectInfo
	for object := range c.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: res.Versioning != ""}) {
		r.NoError(object.Err)
		objects = append(objects, object)
	}
	versions := make([]version, len(objects))
	var g errgroup.Group
	g.SetLimit(8)
	for i, object := range objects {
		g.Go(func() (err error) {
			versions[i], err = c.readVersion(ctx, bucket, object)
			if err != nil {
				return fmt.Errorf("read %q version %q: %w", object.Key, object.VersionID, err)
			}
			return nil
		})
	}
	r.NoError(g.Wait())
	for i, object := range objects {
		res.Objects[object.Key] = append(res.Objects[object.Key], versions[i])
	}
	for _, versions := range res.Objects {
		slices.Reverse(versions)
	}
	return res
}

func (c client) readVersion(ctx context.Context, bucket string, object minio.ObjectInfo) (version, error) {
	res := version{ID: object.VersionID, MTime: object.LastModified.UTC(), IsMarker: object.IsDeleteMarker}
	if res.IsMarker {
		return res, nil
	}
	body, err := c.GetObject(ctx, bucket, object.Key, minio.GetObjectOptions{VersionID: object.VersionID})
	if err != nil {
		return res, err
	}
	defer body.Close()
	hash := sha256.New()
	res.Size, err = io.Copy(hash, body)
	if err != nil {
		return res, err
	}
	res.Content = hex.EncodeToString(hash.Sum(nil))
	stat, err := body.Stat()
	if err != nil {
		return res, err
	}
	res.ETag = stat.ETag
	res.Metadata = stat.UserMetadata
	res.SSE = strings.TrimSpace(stat.Metadata.Get("X-Amz-Server-Side-Encryption") + " " + stat.Metadata.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"))
	res.Headers = map[string]string{}
	for _, name := range []string{"Content-Type", "Content-Language", "Content-Encoding", "Content-Disposition", "Cache-Control", "Expires"} {
		res.Headers[name] = stat.Metadata.Get(name)
	}
	var versionID *string
	if object.VersionID != "" {
		versionID = &object.VersionID
	}
	// the MinIO client rejects some tag values
	objectTags, err := c.aws.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: &bucket, Key: &object.Key, VersionId: versionID})
	if err != nil {
		return res, err
	}
	res.Tags = map[string]string{}
	for _, tag := range objectTags.TagSet {
		res.Tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	acl, err := c.aws.GetObjectAcl(ctx, &awss3.GetObjectAclInput{Bucket: &bucket, Key: &object.Key, VersionId: versionID})
	if err != nil {
		return res, err
	}
	res.Owner, res.Grants = aws.ToString(acl.Owner.ID), toGrants(acl.Grants)
	return res, nil
}

func (c client) removeVersions(t *testing.T, bucket string, match func(minio.ObjectInfo) bool) {
	t.Helper()
	r := require.New(t)
	for object := range c.ListObjects(t.Context(), bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
		r.NoError(object.Err)
		if match(object) {
			r.NoError(c.RemoveObject(t.Context(), bucket, object.Key, minio.RemoveObjectOptions{VersionID: object.VersionID}))
		}
	}
}

func (c client) removeBucket(t *testing.T, bucket string) {
	t.Helper()
	c.removeVersions(t, bucket, func(minio.ObjectInfo) bool { return true })
	require.NoError(t, c.RemoveBucket(t.Context(), bucket))
}

func (c client) put(t *testing.T, bucket, name string, data []byte, opts minio.PutObjectOptions) {
	t.Helper()
	opts.PartSize = minPartSize
	_, err := c.PutObject(t.Context(), bucket, name, bytes.NewReader(data), int64(len(data)), opts)
	require.NoError(t, err, "put %q", name)
}

func (c client) setTags(t *testing.T, bucket string, values map[string]string) {
	t.Helper()
	bucketTags, err := tags.NewTags(values, false)
	require.NoError(t, err)
	require.NoError(t, c.SetBucketTagging(t.Context(), bucket, bucketTags))
}
