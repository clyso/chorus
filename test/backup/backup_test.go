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
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/cors"
	"github.com/minio/minio-go/v7/pkg/sse"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

const (
	chorusUser    = "test"
	sourceStorage = "source"
	backupStorage = "backup"

	settingsKey = ".chorus/bucket-settings"

	allUsers           = "http://acs.amazonaws.com/groups/global/AllUsers"
	authenticatedUsers = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"
	fullControl        = "FULL_CONTROL"

	minPartSize            = 5 << 20
	encryptedMultipartSize = 17 << 20
	// needsSidecar exceeds the metadata limit of RGW.
	needsSidecar = 9000

	runTimeout = 2 * time.Minute

	history     = "history"
	nullVersion = "null-version"
	headers     = "dir/headers"
	multipart   = "dir/multipart"
	special     = "dir/a b+ü%&=?#.txt"
	directory   = "dir/"
	unknown     = "dir/unknown"
	ownerOnly   = "dir/owner"
)

type backupAccounts struct {
	name   string
	source string
	dest   string
}

func TestBackupRestore(t *testing.T) {
	rgw := startRGW(t)
	t.Run("user backup with normal users", func(t *testing.T) {
		s := newScenario(t, rgw, alice, backupUser, false)
		s.run(t, &pb.ReplicationID{User: chorusUser, FromStorage: sourceStorage, ToStorage: backupStorage}, []testBucket{
			{source: "versioned", backup: "versioned", isVersioned: true, hasSSE: true},
			{source: "unversioned", backup: "unversioned"},
		})
	})
	t.Run("bucket backup with system users", func(t *testing.T) {
		s := newScenario(t, rgw, systemUser, systemUser, false)
		b := testBucket{source: "photos", backup: "photos-backup", isVersioned: true}
		s.run(t, &pb.ReplicationID{
			User: chorusUser, FromStorage: sourceStorage, ToStorage: backupStorage, FromBucket: &b.source, ToBucket: &b.backup,
		}, []testBucket{b})
	})
	for _, account := range []backupAccounts{
		{
			name:   "normal",
			source: alice,
			dest:   carol,
		},
		{
			name:   "system",
			source: systemUser,
			dest:   systemUser,
		},
	} {
		t.Run("encrypted backup with "+account.name+" users", func(t *testing.T) {
			s := newScenario(t, rgw, account.source, account.dest, true)
			b := testBucket{
				source: "protected-" + account.name,
				backup: "protected-" + account.name + "-backup",
			}
			s.run(t, &pb.ReplicationID{
				User:        chorusUser,
				FromStorage: sourceStorage,
				ToStorage:   backupStorage,
				FromBucket:  &b.source,
				ToBucket:    &b.backup,
			}, []testBucket{b})
		})
	}
}

// testBucket is owned by alice on the source.
type testBucket struct {
	source      string
	backup      string
	isVersioned bool
	hasSSE      bool
}

type scenario struct {
	encrypted bool
	// source and backup have the credentials of Chorus.
	source client
	backup client
	// sourceAdmin and backupAdmin can read and write everything.
	sourceAdmin client
	backupAdmin client
	writers     map[string]client
	proxy       client
	policy      pb.PolicyClient
}

func newScenario(t *testing.T, rgw map[string]map[string]client, sourceUser, backupUser string, encrypted bool) *scenario {
	t.Helper()
	r := require.New(t)
	s := &scenario{
		encrypted:   encrypted,
		source:      rgw[sourceStorage][sourceUser],
		backup:      rgw[backupStorage][backupUser],
		sourceAdmin: rgw[sourceStorage][systemUser],
		backupAdmin: rgw[backupStorage][systemUser],
		writers:     rgw[sourceStorage],
	}
	storages := map[string]s3.Storage{sourceStorage: s.source.storage, backupStorage: s.backup.storage}
	workerConf, err := worker.GetConfig()
	r.NoError(err)
	workerConf.Api.HttpPort = 0
	workerConf.Log.Level = "warn"
	workerConf.Storage = app.WorkerS3Config(sourceStorage, storages)
	if encrypted {
		workerConf.Storage.DynamicCredentials.MasterPassword = "test-master-password"
	}

	proxyConf, err := proxy.GetConfig()
	r.NoError(err)
	proxyConf.Log.Level = "warn"
	proxyConf.Storage = app.ProxyS3Config(sourceStorage, storages)
	proxyConf.Auth.UseStorage = sourceStorage
	chorus := app.SetupChorus(t, workerConf, proxyConf)
	s.policy = chorus.PolicyClient
	s.proxy = newClient(t, chorus.ProxyAddr, sourceUser, s.source.storage.Credentials[chorusUser])
	return s
}

func (s *scenario) run(t *testing.T, id *pb.ReplicationID, buckets []testBucket) {
	r := require.New(t)
	ctx := t.Context()
	readSource := func() map[string]bucketState {
		res := map[string]bucketState{}
		for _, b := range buckets {
			res[b.source] = s.sourceAdmin.read(t, b.source)
		}
		return res
	}
	readBackup := func() map[string]bucketState {
		res := map[string]bucketState{}
		for _, b := range buckets {
			res[b.source] = s.backupAdmin.read(t, b.backup)
		}
		return res
	}
	restart := func(mode pb.ReplicationMode) {
		_, err := s.policy.RestartReplication(ctx, id)
		r.NoError(err)
		s.wait(t, id, mode)
	}
	returnToBackup := func() {
		_, err := s.policy.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
		r.NoError(err)
		s.wait(t, id, pb.ReplicationMode_MODE_BACKUP)
	}

	t.Log("backing up")
	for _, b := range buckets {
		s.seed(t, b)
	}
	s.add(t, id)
	s.wait(t, id, pb.ReplicationMode_MODE_BACKUP)
	for _, b := range buckets {
		s.changeThroughProxy(t, id, b)
	}
	originals, backups := readSource(), readBackup()
	for _, b := range buckets {
		if b.hasSSE {
			r.Equal("aws:kms "+kmsKey, originals[b.source].Objects[headers][0].SSE)
		}
		s.checkBackup(t, originals[b.source], backups[b.source])
	}
	restart(pb.ReplicationMode_MODE_BACKUP)
	requireSame(t, backups, readBackup(), "a repeated backup writes nothing")

	t.Log("restoring a changed source")
	changes := map[string]rewritten{}
	for _, b := range buckets {
		changes[b.source] = s.changeSource(t, b, originals[b.source])
	}
	s.restore(t, id, false)
	restored := readSource()
	for _, b := range buckets {
		got := restored[b.source]
		r.Len(got.Objects[unknown], 1, "an object that is not in the backup is not touched")
		got.Objects = maps.Clone(got.Objects)
		delete(got.Objects, unknown)
		s.checkRestored(t, originals[b.source], got, changes[b.source])
	}
	restart(pb.ReplicationMode_MODE_RESTORE)
	requireSame(t, restored, readSource(), "a repeated restore writes nothing")
	requireSame(t, backups, readBackup(), "a restore does not change the backup")
	for _, b := range buckets {
		s.sourceAdmin.removeVersions(t, b.source, func(o minio.ObjectInfo) bool { return o.Key == unknown })
	}
	returnToBackup()
	requireSame(t, backups, readBackup(), "restored data is not copied again")

	t.Log("restoring a lost source with a new replication")
	_, err := s.policy.DeleteReplication(ctx, id)
	r.NoError(err)
	for _, b := range buckets {
		s.sourceAdmin.removeBucket(t, b.source)
	}
	s.add(t, id)
	s.restore(t, id, true)
	restored = readSource()
	for _, b := range buckets {
		s.checkRestored(t, originals[b.source], restored[b.source], nil)
	}
	returnToBackup()
	requireSame(t, backups, readBackup(), "restored data is not copied again")

	t.Log("checking a live write after returning to backup")
	readEvent := func(c client, bucket string) []byte {
		t.Helper()
		object, err := c.GetObject(ctx, bucket, unknown, minio.GetObjectOptions{})
		r.NoError(err)
		defer object.Close()
		data, err := io.ReadAll(object)
		r.NoError(err)
		return data
	}
	for _, b := range buckets {
		s.proxy.put(t, b.source, unknown, []byte("after"), minio.PutObjectOptions{})
		s.wait(t, id, pb.ReplicationMode_MODE_BACKUP)
		data := readEvent(s.backupAdmin, b.backup)
		if !s.encrypted {
			r.Equal("after", string(data), "events are backed up after a restore")
			continue
		}

		r.True(bytes.HasPrefix(data, []byte("CHRB\x01")))
		r.NoError(s.sourceAdmin.RemoveObject(ctx, b.source, unknown, minio.RemoveObjectOptions{}))
		_, err := s.sourceAdmin.StatObject(ctx, b.source, unknown, minio.StatObjectOptions{})
		r.Equal("NoSuchKey", minio.ToErrorResponse(err).Code)
	}
	if s.encrypted {
		s.restore(t, id, false)
		for _, b := range buckets {
			r.Equal("after", string(readEvent(s.sourceAdmin, b.source)), "recover the exact live write")
		}
	}
}

func (s *scenario) add(t *testing.T, id *pb.ReplicationID) {
	t.Helper()
	on := proto.Bool(true)
	opts := &pb.ReplicationOpts{
		Versioning: on,
		Tagging:    on,
		Acl:        on,
		Lifecycle:  on,
		Policy:     on,
		Sse:        pb.SSEMode_SSE_MODE_COPY.Enum(),
	}
	if s.encrypted {
		opts.Versioning = new(false)
		opts.EncryptionMode = pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT.Enum()
		opts.KeyMaterial = new(strings.Repeat("x", 32))
	}
	_, err := s.policy.AddReplication(t.Context(), &pb.AddReplicationRequest{
		Id:   id,
		Opts: opts,
		Mode: pb.ReplicationMode_MODE_BACKUP,
	})
	require.NoError(t, err)
}

func (s *scenario) restore(t *testing.T, id *pb.ReplicationID, force bool) {
	t.Helper()
	_, err := s.policy.RestoreReplication(t.Context(), &pb.RestoreReplicationRequest{Id: id, Force: force})
	require.NoError(t, err)
	s.wait(t, id, pb.ReplicationMode_MODE_RESTORE)
}

func (s *scenario) wait(t *testing.T, id *pb.ReplicationID, mode pb.ReplicationMode) {
	t.Helper()
	r := require.New(t)
	r.Eventually(func() bool {
		current, err := s.policy.GetReplication(t.Context(), id)
		return err == nil && current.IsInitDone && current.EventsDone == current.Events
	}, runTimeout, 50*time.Millisecond, "the replication must finish")
	// The status counters are read before queue progress. Read them after the last task has finished.
	current, err := s.policy.GetReplication(t.Context(), id)
	r.NoError(err)
	r.Equal(mode, current.Mode)
	r.Zero(current.InitObjFailed+current.InitListFailed+current.EventsFailed, "failed tasks")
}

func (s *scenario) seed(t *testing.T, b testBucket) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	owner := s.writers[alice]
	r.NoError(owner.MakeBucket(ctx, b.source, minio.MakeBucketOptions{}))
	s.setBucketSettings(t, b, "original")
	if b.hasSSE {
		r.NoError(owner.SetBucketEncryption(ctx, b.source, sse.NewConfigurationSSEKMS(kmsKey)))
	}

	const (
		onlyAlice = `id="alice"`
		small     = 1
	)
	put := func(user, name, content string, metadata int, acl map[string]string) {
		t.Helper()
		s.put(t, b, user, name, []byte(content), metadata, acl)
	}
	put(alice, nullVersion, "before versioning", small, nil)
	if b.isVersioned {
		r.NoError(owner.EnableVersioning(ctx, b.source))
	}
	// the writer has no access to its own object
	put(carol, nullVersion, "after versioning", small, map[string]string{"full-control": onlyAlice})

	put(alice, history, "same content", small, nil)
	r.NoError(owner.RemoveObject(ctx, b.source, history, minio.RemoveObjectOptions{}))
	put(bob, history, "same content", needsSidecar, map[string]string{
		"full-control": onlyAlice + `,id="bob"`, "read": `id="carol",uri="` + allUsers + `"`, "read-acp": `id="carol"`,
	})
	put(alice, history, "last", small, map[string]string{"full-control": onlyAlice, "read": `uri="` + authenticatedUsers + `"`})

	put(carol, special, "special", needsSidecar, map[string]string{"full-control": onlyAlice + `,id="carol"`, "read": `id="dave",uri="` + allUsers + `"`})
	put(alice, directory, "", small, nil)

	size := minPartSize + 1024
	if s.encrypted {
		size = encryptedMultipartSize
	}
	big := bytes.Repeat([]byte("0123456789abcdef"), size/16)
	s.put(t, b, dave, multipart, big, small, map[string]string{"full-control": onlyAlice + `,id="dave"`, "read": `id="bob"`})

	owner.put(t, b.source, headers, nil, headerOptions("original"))
	if s.encrypted && s.source.user == systemUser {
		owner.put(t, b.source, ownerOnly, []byte("unchanged"), minio.PutObjectOptions{})
	}
}

func headerOptions(value string) minio.PutObjectOptions {
	return minio.PutObjectOptions{
		ContentType:        "text/html; charset=utf-8",
		ContentLanguage:    "de",
		ContentEncoding:    "identity",
		ContentDisposition: `attachment; filename="a b.html"`,
		CacheControl:       "max-age=60, public",
		Expires:            time.Date(2040, time.January, 2, 3, 4, 5, 0, time.UTC),
		UserMetadata:       map[string]string{"Value": value},
	}
}

// put writes an object with tags and size bytes of metadata as the given user.
func (s *scenario) put(t *testing.T, b testBucket, user, name string, data []byte, size int, acl map[string]string) {
	t.Helper()
	metadata := map[string]string{"Writer": user, "Data": strings.Repeat("x", size)}
	for permission, grantees := range acl {
		// minio-go sends it as a header without the metadata prefix
		metadata["x-amz-grant-"+permission] = grantees
	}
	s.writers[user].put(t, b.source, name, data, minio.PutObjectOptions{
		ContentType:  "text/plain",
		UserMetadata: metadata,
		UserTags:     map[string]string{"writer": user},
	})
}

func (s *scenario) setBucketSettings(t *testing.T, b testBucket, value string) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	owner := s.writers[alice]
	r.NoError(owner.SetBucketPolicy(ctx, b.source, fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Sid":%q,"Effect":"Allow",
		"Principal":{"AWS":["arn:aws:iam:::user/bob","arn:aws:iam:::user/carol","arn:aws:iam:::user/dave"]},
		"Action":["s3:PutObject","s3:PutObjectAcl","s3:PutObjectTagging"],"Resource":["arn:aws:s3:::%s/*"]}]}`, value, b.source)))
	_, err := owner.aws.PutBucketLifecycleConfiguration(ctx, &awss3.PutBucketLifecycleConfigurationInput{
		Bucket: &b.source,
		LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: []types.LifecycleRule{
			{
				ID:     aws.String(value),
				Status: types.ExpirationStatusEnabled,
				Filter: &types.LifecycleRuleFilter{And: &types.LifecycleRuleAndOperator{
					Prefix: aws.String("dir/"), Tags: []types.Tag{{Key: aws.String("writer"), Value: aws.String(bob)}},
				}},
				Expiration: &types.LifecycleExpiration{Days: aws.Int32(365)},
			},
		}},
	})
	r.NoError(err)
	r.NoError(owner.SetBucketCors(ctx, b.source, cors.NewConfig([]cors.Rule{{
		ID:            value,
		AllowedHeader: []string{"*"},
		AllowedMethod: []string{"GET", "PUT"},
		AllowedOrigin: []string{"https://example.com"},
		ExposeHeader:  []string{"ETag"},
		MaxAgeSeconds: 600,
	}})))
	owner.setTags(t, b.source, map[string]string{"value": value})
	_, err = owner.aws.PutBucketAcl(ctx, &awss3.PutBucketAclInput{
		Bucket:           &b.source,
		GrantFullControl: aws.String(`id="alice"`),
		GrantRead:        aws.String(`id="carol",id="dave"`),
		GrantReadACP:     aws.String(`uri="` + authenticatedUsers + `"`),
	})
	r.NoError(err)
}

func (s *scenario) changeThroughProxy(t *testing.T, id *pb.ReplicationID, b testBucket) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	// two events of one object at the same time would wait for its lock
	done := func() {
		t.Helper()
		s.wait(t, id, pb.ReplicationMode_MODE_BACKUP)
	}
	s.proxy.put(t, b.source, headers, []byte("proxy"), headerOptions("proxy"))
	s.proxy.put(t, b.source, "deleted", []byte("deleted"), minio.PutObjectOptions{})
	done()
	r.NoError(s.proxy.RemoveObject(ctx, b.source, "deleted", minio.RemoveObjectOptions{}))
	objectTags, err := tags.NewTags(map[string]string{"changed": "yes"}, true)
	r.NoError(err)
	r.NoError(s.proxy.PutObjectTagging(ctx, b.source, history, objectTags, minio.PutObjectTaggingOptions{}))
	s.proxy.setTags(t, b.source, map[string]string{"changed": "yes"})
	done()
	_, err = s.proxy.aws.PutBucketAcl(ctx, &awss3.PutBucketAclInput{
		Bucket: &b.source, GrantFullControl: aws.String(`id="alice"`), GrantRead: aws.String(`id="bob"`),
	})
	r.NoError(err)
	if !b.isVersioned || s.backup.user == systemUser {
		// a normal user cannot update the ACL of a version in the backup
		_, err := s.proxy.aws.PutObjectAcl(ctx, &awss3.PutObjectAclInput{
			Bucket: &b.source, Key: aws.String(headers), GrantFullControl: aws.String(`id="alice"`), GrantRead: aws.String(`id="bob"`),
		})
		r.NoError(err)
	}
	done()
}

// rewritten has the index of the first version that a restore has to write for each changed object.
// It is nil if the bucket is empty.
type rewritten map[string]int

func (r rewritten) from(name string) int {
	if r == nil {
		return 0
	}
	if i, ok := r[name]; ok {
		return i
	}
	return 1 << 30
}

func (s *scenario) changeSource(t *testing.T, b testBucket, original bucketState) rewritten {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	c, owner := s.sourceAdmin, s.writers[alice]
	res := rewritten{history: len(original.Objects[history]) - 1, multipart: 0, nullVersion: 0, headers: 0}

	c.removeVersions(t, b.source, func(o minio.ObjectInfo) bool { return o.Key == history && o.IsLatest })
	c.removeVersions(t, b.source, func(o minio.ObjectInfo) bool { return o.Key == multipart })
	owner.put(t, b.source, nullVersion, []byte("changed"), minio.PutObjectOptions{})
	// the same content with other metadata
	owner.put(t, b.source, headers, []byte("proxy"), headerOptions("changed"))
	if s.encrypted && s.source.user == systemUser {
		s.writers[bob].put(t, b.source, ownerOnly, []byte("unchanged"), minio.PutObjectOptions{})
		res[ownerOnly] = 0
	}
	owner.put(t, b.source, unknown, []byte("unknown"), minio.PutObjectOptions{})

	s.setBucketSettings(t, b, "changed")
	_, err := c.aws.PutObjectAcl(ctx, &awss3.PutObjectAclInput{
		Bucket:           &b.source,
		Key:              aws.String(special),
		GrantFullControl: aws.String(`id="alice"`),
	})
	r.NoError(err)
	return res
}

func (s *scenario) checkRestored(t *testing.T, original, got bucketState, changes rewritten) {
	t.Helper()
	r := require.New(t)
	names := slices.Sorted(maps.Keys(original.Objects))
	r.Equal(names, slices.Sorted(maps.Keys(got.Objects)), "restored objects")
	for _, name := range names {
		wantVersions, gotVersions := original.Objects[name], got.Objects[name]
		r.Len(gotVersions, len(wantVersions), "versions of %q", name)
		for i, want := range wantVersions {
			got := gotVersions[i]
			if i >= changes.from(name) {
				s.expectRestored(&want, &got)
			}
			r.Equal(want, got, "%q version %d", name, i)
		}
	}
	original.Objects, got.Objects = nil, nil
	r.Equal(original, got, "bucket settings")
}

// expectRestored changes the original version to what a restore can write.
func (s *scenario) expectRestored(want, got *version) {
	if s.encrypted && strings.Contains(want.ETag, "-") {
		// Multipart boundaries may change. Content holds the hash of the full object.
		want.ETag = got.ETag
	}
	// S3 cannot set the modification time
	want.MTime, got.MTime = time.Time{}, time.Time{}
	isSystem := s.source.user == systemUser
	if want.IsMarker || !isSystem || want.ID == "null" {
		// only a system user can set the version ID, and not the ID "null"
		want.ID, got.ID = "", ""
	}
	if want.IsMarker || isSystem {
		return
	}
	// Chorus owns the object and keeps access to it, the original ACL is not changed
	want.Owner = s.source.user
	want.Grants = maps.Clone(want.Grants)
	if !slices.Contains(want.Grants[s.source.user], fullControl) {
		want.Grants.add(s.source.user, fullControl)
	}
}

func (s *scenario) checkBackup(t *testing.T, original, backup bucketState) {
	t.Helper()
	r := require.New(t)
	r.Contains(backup.Objects, settingsKey)
	r.Empty(backup.Policy, "a policy can make the backup public")
	r.Empty(backup.Lifecycle, "a lifecycle can delete the backup")
	r.Nil(backup.SSE, "the backup storage has no KMS")
	r.Equal(s.backup.user, backup.Owner)
	r.Equal(grants{s.backup.user: {fullControl}}, backup.Grants)
	r.Equal(original.Versioning, backup.Versioning)
	r.Equal(original.Tags, backup.Tags)
	r.Equal(original.CORS, backup.CORS)

	if s.encrypted {
		r.Len(backup.Objects, len(original.Objects)+1, "only data and settings")
	}
	isSystem := s.backup.user == systemUser
	for name, versions := range original.Objects {
		r.Len(backup.Objects[name], len(versions), "versions of %q", name)
		for i, want := range versions {
			got := backup.Objects[name][i]
			msg := fmt.Sprintf("backup of %q version %d", name, i)
			isKnown := want.Owner != dave && want.Grants[dave] == nil
			switch {
			case want.IsMarker:
			case isSystem && isKnown:
				r.Equal(want.Owner, got.Owner, msg)
				r.Equal(want.Grants, got.Grants, msg)
			default:
				r.Equal(s.backup.user, got.Owner, msg)
				r.Contains(got.Grants[s.backup.user], fullControl, "%s: Chorus must be able to read it", msg)
				if isKnown {
					r.Equal(want.Grants[allUsers], got.Grants[allUsers], msg)
				}
			}
			if isSystem && !want.IsMarker && want.ID != "null" {
				r.Equal(want.ID, got.ID, msg)
			}
			if s.encrypted {
				r.Empty(got.Metadata, msg)
				r.NotEqual(want.Content, got.Content, msg)
				r.Equal(want.Tags, got.Tags, msg)
				continue
			}
			r.Empty(got.SSE, msg)
			// what S3 cannot keep is checked after a restore
			got.ID, got.MTime, got.Metadata, got.Owner, got.Grants, got.SSE = want.ID, want.MTime, want.Metadata, want.Owner, want.Grants, want.SSE
			r.Equal(want, got, msg)
		}
	}
}
