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

package v1alpha1

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

var k8sClient client.Client

func TestMain(m *testing.M) {
	code, err := runWithAPIServer(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

func runWithAPIServer(m *testing.M) (code int, err error) {
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../config/crd/bases"},
		ErrorIfCRDPathMissing: true,
	}
	config, err := env.Start()
	if err != nil {
		return 0, fmt.Errorf("unable to start the API server, use `make test-operator`: %w", err)
	}
	defer func() {
		if stopErr := env.Stop(); err == nil {
			err = stopErr
		}
	}()
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		return 0, err
	}
	k8sClient, err = client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return 0, err
	}
	return m.Run(), nil
}

func newReplication() *Replication {
	credentials := func(secret string) Credentials {
		return Credentials{
			AccessKeyID: CredentialSource{FromSecret: &SecretKeyReference{Name: secret, Key: "access-key"}},
			SecretAccessKey: CredentialSource{FromVault: &VaultReference{
				Provider: "accounts", Key: "backups/" + secret, Selector: "secret-key",
			}},
		}
	}
	return &Replication{
		ObjectMeta: metav1.ObjectMeta{Name: "test-" + string(uuid.NewUUID()), Namespace: "default"},
		Spec: ReplicationSpec{
			Mode:     ModeBackup,
			From:     Source{StorageAccess: StorageAccess{Storage: "main-rgw", Credentials: credentials("source")}, Bucket: "photos"},
			To:       Destination{StorageAccess: StorageAccess{Storage: "backup-s3", Credentials: credentials("backup")}, Bucket: "photos-backup"},
			Schedule: new(Schedule("0 1 * * *")),
			Options:  &ReplicationOptions{Versioning: new(true), SSE: SSECopy},
		},
	}
}

func setVault(key, selector string) func(*ReplicationSpec) {
	return func(s *ReplicationSpec) {
		s.From.Credentials.SecretAccessKey.FromVault = &VaultReference{Provider: "accounts", Key: key, Selector: selector}
	}
}

func setBuckets(from, to BucketName) func(*ReplicationSpec) {
	return func(s *ReplicationSpec) { s.From.Bucket, s.To.Bucket = from, to }
}

func setSchedule(schedule Schedule) func(*ReplicationSpec) {
	return func(s *ReplicationSpec) { s.Schedule = &schedule }
}

func TestReplication_create(t *testing.T) {
	tests := map[string]struct {
		change func(*ReplicationSpec)
		// empty if the resource is valid
		wantErr string
	}{
		"full": {change: func(*ReplicationSpec) {}},
		"only required fields": {change: func(s *ReplicationSpec) {
			*s = ReplicationSpec{Mode: ModeMigration, From: Source{StorageAccess: s.From.StorageAccess}, To: Destination{StorageAccess: s.To.StorageAccess}}
		}},
		"restore at creation": {change: func(s *ReplicationSpec) { s.Restore = &Restore{Active: true, Force: true} }},

		"unknown sse": {change: func(s *ReplicationSpec) { s.Options.SSE = "copy" }, wantErr: "spec.options.sse"},

		"no mode":      {change: func(s *ReplicationSpec) { s.Mode = "" }, wantErr: "spec.mode"},
		"unknown mode": {change: func(s *ReplicationSpec) { s.Mode = "Restore" }, wantErr: "spec.mode"},
		"restore of a migration": {change: func(s *ReplicationSpec) {
			s.Mode = ModeMigration
			s.Restore = &Restore{Active: true}
		}, wantErr: "restore is only possible in mode Backup"},
		"same storage":       {change: func(s *ReplicationSpec) { s.To.Storage = s.From.Storage }, wantErr: "must be different storages"},
		"no storage":         {change: func(s *ReplicationSpec) { s.From.Storage = "" }, wantErr: "spec.from.storage"},
		"storage with colon": {change: func(s *ReplicationSpec) { s.To.Storage = "a:b" }, wantErr: "spec.to.storage"},

		"no credential source": {change: func(s *ReplicationSpec) {
			s.From.Credentials.AccessKeyID = CredentialSource{}
		}, wantErr: "exactly one of the fields in [fromSecret fromVault]"},
		"two credential sources": {change: func(s *ReplicationSpec) {
			s.From.Credentials.AccessKeyID.FromVault = s.From.Credentials.SecretAccessKey.FromVault
		}, wantErr: "exactly one of the fields in [fromSecret fromVault]"},
		"invalid Secret name": {change: func(s *ReplicationSpec) {
			s.From.Credentials.AccessKeyID.FromSecret.Name = "Source"
		}, wantErr: "fromSecret.name"},
		"invalid Secret key": {change: func(s *ReplicationSpec) {
			s.From.Credentials.AccessKeyID.FromSecret.Key = "a/b"
		}, wantErr: "fromSecret.key"},
		"invalid Vault provider": {change: func(s *ReplicationSpec) {
			s.From.Credentials.SecretAccessKey.FromVault.Provider = "a:b"
		}, wantErr: "fromVault.provider"},

		"Vault escapes":                 {change: setVault(`/team/a\:b/key.pem`, `tls.key\.pem`)},
		"Vault key with a selector":     {change: setVault("a:b", "c"), wantErr: "fromVault.key"},
		"Vault key with a brace":        {change: setVault("a}", "c"), wantErr: "fromVault.key"},
		"Vault key with a bad escape":   {change: setVault(`a\b`, "c"), wantErr: "fromVault.key"},
		"Vault key with empty segment":  {change: setVault("a//b", "c"), wantErr: "fromVault.key"},
		"Vault key with parent segment": {change: setVault(`a/.\./b`, "c"), wantErr: "path segments"},
		"Vault without selector":        {change: setVault("a", ""), wantErr: "fromVault.selector"},
		"Vault selector, empty field":   {change: setVault("a", "b..c"), wantErr: "fromVault.selector"},

		"longest bucket name":       {change: setBuckets(BucketName(strings.Repeat("b", 63)), "")},
		"same bucket name":          {change: setBuckets("photos", "photos")},
		"only a destination bucket": {change: setBuckets("", "photos"), wantErr: "to.bucket is only possible together with from.bucket"},
		"short bucket name":         {change: setBuckets("ab", ""), wantErr: "spec.from.bucket"},
		"invalid bucket name":       {change: setBuckets("photos", "a/b"), wantErr: "spec.to.bucket"},
		"bucket name with dots":     {change: setBuckets("a..b", ""), wantErr: "bucket name must not contain"},
		"bucket name is an IP":      {change: setBuckets("10.0.0.1", ""), wantErr: "must not be an IP address"},

		"schedule with lists, ranges, steps and names": {change: setSchedule("*/5,7 1-3/2,23 1,L,15W jan-Mar,12 MON-FRI,7,5L,1#2")},
		"schedule with seconds and year":               {change: setSchedule("0 0 1 * * * 2030")},
		"schedule tag":                                 {change: setSchedule("@daily")},
		"unknown schedule tag":                         {change: setSchedule("@midnight"), wantErr: "must be a cron expression"},
		"schedule with two spaces":                     {change: setSchedule("0  1 * * *"), wantErr: "single spaces"},
		"empty schedule":                               {change: setSchedule(""), wantErr: "must be a cron expression"},
		"schedule with 4 fields":                       {change: setSchedule("0 1 * *"), wantErr: "must be a cron expression"},
		"schedule minute":                              {change: setSchedule("60 1 * * *"), wantErr: "1st field"},
		"schedule step 0":                              {change: setSchedule("*/0 1 * * *"), wantErr: "1st field"},
		"schedule hour":                                {change: setSchedule("0 24 * * *"), wantErr: "2nd field"},
		"schedule day of the month":                    {change: setSchedule("0 1 0 * *"), wantErr: "3rd field"},
		"schedule month":                               {change: setSchedule("0 1 * 13 *"), wantErr: "4th field"},
		"schedule day of the week":                     {change: setSchedule("0 1 * * 8"), wantErr: "5th field"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			repl := newReplication()
			tt.change(&repl.Spec)
			requireResult(r, k8sClient.Create(t.Context(), repl), tt.wantErr)
		})
	}
}

func TestReplication_update(t *testing.T) {
	tests := map[string]struct {
		change func(*ReplicationSpec)
		// empty if the change is allowed
		wantErr string
	}{
		"set mutable fields": {change: func(s *ReplicationSpec) {
			s.Schedule = new(Schedule("0 2 * * *"))
			s.Paused = true
			s.Options = &ReplicationOptions{Tagging: new(false), SSE: SSEAlways}
			s.Restore = &Restore{Active: true}
		}},
		"remove mutable fields": {change: func(s *ReplicationSpec) {
			s.Schedule = nil
			s.Options = nil
		}},
		"mode":           {change: func(s *ReplicationSpec) { s.Mode = ModeMigration }, wantErr: "mode is immutable"},
		"from storage":   {change: func(s *ReplicationSpec) { s.From.Storage = "other" }, wantErr: "from is immutable"},
		"to credentials": {change: func(s *ReplicationSpec) { s.To.Credentials.AccessKeyID.FromSecret.Name = "other" }, wantErr: "to is immutable"},
		"credential source": {change: func(s *ReplicationSpec) {
			s.From.Credentials.AccessKeyID = s.From.Credentials.SecretAccessKey
		}, wantErr: "from is immutable"},
		"source bucket":             {change: setBuckets("docs", "photos-backup"), wantErr: "from is immutable"},
		"destination bucket":        {change: setBuckets("photos", "docs"), wantErr: "to is immutable"},
		"remove destination bucket": {change: setBuckets("photos", ""), wantErr: "to is immutable"},
		"remove both buckets":       {change: setBuckets("", ""), wantErr: "from is immutable"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			repl := newReplication()
			r.NoError(k8sClient.Create(t.Context(), repl))
			tt.change(&repl.Spec)
			requireResult(r, k8sClient.Update(t.Context(), repl), tt.wantErr)
		})
	}

	t.Run("add a bucket to a replication of all buckets", func(t *testing.T) {
		r := require.New(t)
		repl := newReplication()
		setBuckets("", "")(&repl.Spec)
		r.NoError(k8sClient.Create(t.Context(), repl))
		repl.Spec.From.Bucket = "photos"
		requireResult(r, k8sClient.Update(t.Context(), repl), "from is immutable")
	})
}

func TestReplication_patch_restore(t *testing.T) {
	r := require.New(t)
	repl := newReplication()
	r.NoError(k8sClient.Create(t.Context(), repl))
	patch := func(spec string) error {
		return k8sClient.Patch(t.Context(), repl, client.RawPatch(types.MergePatchType, []byte(`{"spec":`+spec+`}`)))
	}
	requireResult(r, patch(`{"restore":{}}`), "spec.restore.active: Required value")
	requireResult(r, patch(`{"restore":{"force":true}}`), "spec.restore.active: Required value")
	r.NoError(patch(`{"paused":true}`))
	r.NoError(patch(`{"paused":false,"restore":{"active":true,"force":true}}`))
	r.Equal(&Restore{Active: true, Force: true}, repl.Spec.Restore)
	r.NoError(patch(`{"restore":{"active":false,"force":false}}`))
	r.Equal(&Restore{}, repl.Spec.Restore)
}

func requireResult(r *require.Assertions, err error, wantErr string) {
	if wantErr == "" {
		r.NoError(err)
		return
	}
	r.True(apierrors.IsInvalid(err), "expected a validation error, got: %v", err)
	r.ErrorContains(err, wantErr)
}

func TestSamples(t *testing.T) {
	r := require.New(t)
	namespace := &unstructured.Unstructured{}
	namespace.SetAPIVersion("v1")
	namespace.SetKind("Namespace")
	namespace.SetName("backups")
	r.NoError(k8sClient.Create(t.Context(), namespace))

	files, err := filepath.Glob("../../config/samples/*")
	r.NoError(err)
	r.NotEmpty(files)
	strictClient := client.WithFieldValidation(k8sClient, metav1.FieldValidationStrict)
	for _, name := range files {
		t.Run(filepath.Base(name), func(t *testing.T) {
			r := require.New(t)
			file, err := os.Open(name)
			r.NoError(err)
			defer file.Close()
			decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
			var kinds []string
			for {
				obj := &unstructured.Unstructured{}
				err := decoder.Decode(obj)
				if errors.Is(err, io.EOF) {
					break
				}
				r.NoError(err)
				r.NoError(strictClient.Create(t.Context(), obj, client.DryRunAll))
				kinds = append(kinds, obj.GetKind())
			}
			r.Contains(kinds, "Replication")
		})
	}
}
