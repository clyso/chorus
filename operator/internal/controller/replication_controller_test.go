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
package controller

import (
	"crypto/rand"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func TestReplication_lifecycle(t *testing.T) {
	// far enough in the future not to start a run
	const schedule = "0 0 1 1 1 * 2099"
	r := require.New(t)
	e := newTestEnv(t)
	e.putObject(t, "photos", "a.jpg")
	sourceKey, sourceSecret, backupKey, backupSecret := rand.Text(), rand.Text(), rand.Text(), rand.Text()
	createSecret(t, e.namespace, "source", map[string]string{"access": sourceKey, "secret": sourceSecret})
	createSecret(t, e.namespace, "backup", map[string]string{"access": backupKey, "secret": backupSecret})
	stopOperator := e.startOperator(t)

	repl := e.newReplication("account", "photos")
	repl.Spec.Schedule = new(v1alpha1.Schedule(schedule))
	repl.Spec.Options = &v1alpha1.ReplicationOptions{Versioning: new(false), SSE: v1alpha1.SSECopy}
	id := replicationID(repl)
	repl.Spec.Paused = true
	r.NoError(k8sClient.Create(t.Context(), repl))
	waitReason(t, repl, reasonPaused)
	_, err := e.PolicyClient.GetReplication(t.Context(), id)
	r.Equal(codes.NotFound, status.Code(err), "a paused resource must not start a replication")

	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Paused = false })
	waitReason(t, repl, reasonCredentialsNotUsable)

	e.startMount(t)
	waitReason(t, repl, reasonSynced)
	e.waitBackup(t, "photos", "a.jpg")
	info := e.replication(t, id)
	r.Equal(pb.ReplicationMode_MODE_BACKUP, info.Mode)
	r.Equal(schedule, info.Opts.GetSchedule())
	r.NotNil(info.Opts.Versioning)
	r.Nil(info.Opts.Tagging)
	r.Equal(pb.SSEMode_SSE_MODE_COPY, info.Opts.GetSse())

	update(t, repl, func(s *v1alpha1.ReplicationSpec) {
		s.Options = &v1alpha1.ReplicationOptions{Tagging: new(false)}
		s.Paused = true
	})
	waitReason(t, repl, reasonPaused)
	info = e.replication(t, id)
	r.True(info.IsPaused)
	r.Equal(schedule, info.Opts.GetSchedule(), "an update of the options keeps the schedule")
	r.Nil(info.Opts.Versioning)
	r.NotNil(info.Opts.Tagging)
	r.Nil(info.Opts.Sse, "a removed option uses the default of the worker")

	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Paused = false })
	waitReason(t, repl, reasonSynced)
	update(t, repl, func(s *v1alpha1.ReplicationSpec) {
		s.Schedule = new(v1alpha1.Schedule("0 22-6 * * *"))
		s.Paused = true
	})
	r.Contains(waitReason(t, repl, reasonChorusRejected), "invalid cron expression")
	r.True(e.replication(t, id).IsPaused, "a rejected schedule does not prevent a pause")

	stopOperator()
	before := e.replication(t, id)
	update(t, repl, func(s *v1alpha1.ReplicationSpec) {
		s.Schedule = nil
	})
	e.startOperator(t)
	waitReason(t, repl, reasonPaused)
	r.Nil(e.replication(t, id).Opts.Schedule, "a restarted operator updates paused replications")
	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Paused = false })
	waitReason(t, repl, reasonSynced)
	info = e.replication(t, id)
	r.False(info.IsPaused)
	r.Equal(before.CreatedAt.AsTime(), info.CreatedAt.AsTime(), "a restarted operator adopts its replications")
	r.Equal(before.InitStartedAt.AsTime(), info.InitStartedAt.AsTime(), "a restarted operator does not start a new run")

	newKey, newSecret := rand.Text(), rand.Text()
	source := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.namespace, Name: "source"}}
	r.NoError(k8sClient.Patch(t.Context(), source, client.RawPatch("application/merge-patch+json",
		fmt.Appendf(nil, `{"stringData":{"access":%q,"secret":%q}}`, newKey, newSecret))))
	r.Eventually(func() bool {
		_, err := e.PolicyClient.AvailableBuckets(t.Context(), &pb.AvailableBucketsRequest{
			User: id.User, FromStorage: sourceStorage, ToStorage: backupStorage,
		})
		_, used := e.sourceKeys.seen.Load(newKey)
		return err == nil && used
	}, waitLong, waitRetry, "Chorus does not use the new key")

	e.requireNoLeak(t, sourceKey, sourceSecret, backupKey, backupSecret, newKey, newSecret)

	r.NoError(k8sClient.Delete(t.Context(), source))
	_, err = e.PolicyClient.DeleteReplication(t.Context(), id)
	r.NoError(err)
	r.NoError(k8sClient.Delete(t.Context(), repl))
	waitDeleted(t, repl)
	list, err := e.PolicyClient.ListReplications(t.Context(), &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Empty(list.Replications)
	data, err := e.credentialsData(t.Context())
	r.NoError(err)
	r.Empty(data, "the credentials are removed with the resource")
	e.waitBackup(t, "photos", "a.jpg")
}

func TestReplication_restore(t *testing.T) {
	r := require.New(t)
	e := newTestEnv(t)
	e.putObject(t, "photos", "a.jpg")
	for _, name := range []string{"source", "backup"} {
		createSecret(t, e.namespace, name, map[string]string{"access": rand.Text(), "secret": rand.Text()})
	}
	stopOperator := e.startOperator(t)

	const backup = "photos-backup"
	repl := e.newReplication("account", "photos")
	repl.Spec.To.Bucket = backup
	id := replicationID(repl)
	r.NoError(k8sClient.Create(t.Context(), repl))
	waitReason(t, repl, reasonCredentialsNotUsable)
	r.Equal(map[string]float64{"account": 0}, e.backupMetrics(t), "a resource without a backup has a metric")
	e.startMount(t)
	waitRun(t, repl, v1alpha1.RunBackup)
	e.waitBackup(t, backup, "a.jpg")
	r.NotNil(repl.Status.LastSuccessfulBackup)
	firstBackup := repl.Status.LastSuccessfulBackup.Time
	r.Equal(map[string]float64{"account": float64(firstBackup.Unix())}, e.backupMetrics(t))

	t.Log("restoring a lost bucket")
	e.removeSourceBucket(t, "photos")
	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Restore = &v1alpha1.Restore{Active: true} })
	waitRun(t, repl, v1alpha1.RunRestore)
	e.requireSource(t, "photos", "a.jpg")
	r.Equal(firstBackup, repl.Status.LastSuccessfulBackup.Time, "a restore is not a backup")
	r.Equal(v1alpha1.RunBackup, repl.Status.PastRuns[0].Mode)
	r.NotNil(repl.Status.PastRuns[0].DoneAt)

	e.putObject(t, "photos", "new.jpg")
	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Restore.Active = false })
	e.waitBackup(t, backup, "new.jpg")
	waitRun(t, repl, v1alpha1.RunBackup)
	r.Equal(v1alpha1.RunRestore, repl.Status.PastRuns[0].Mode)

	t.Log("restarting")
	requireRestarted := func(before *pb.Replication, value string) {
		waitStatus(t, repl, "restart must be handled", func(s v1alpha1.ReplicationStatus) bool { return s.LastHandledRestart == value })
		r.Greater(len(repl.Status.PastRuns), len(before.InitHistory), "the status must have the new run together with the handled value")
	}
	before := e.replication(t, id)
	setRestart(t, repl, "1")
	requireRestarted(before, "1")

	original := repl.DeepCopy()
	repl.Spec.Paused = true
	repl.Annotations[restartAnnotation] = "2"
	r.NoError(k8sClient.Patch(t.Context(), repl, client.MergeFrom(original)))
	waitReason(t, repl, reasonPaused)
	r.Equal("1", repl.Status.LastHandledRestart, "a restart waits while the resource is paused")
	before = e.replication(t, id)
	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Paused = false })
	requireRestarted(before, "2")
	stopOperator()
	before = e.replication(t, id)
	e.startOperator(t)
	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Options = &v1alpha1.ReplicationOptions{Versioning: new(false)} })
	waitReason(t, repl, reasonSynced)
	r.Len(e.replication(t, id).InitHistory, len(before.InitHistory), "a restarted operator does not repeat a restart")

	t.Log("losing Redis and the source")
	e.putObject(t, "photos", "newer.jpg")
	e.Redis.FlushAll()
	e.waitBackup(t, backup, "newer.jpg")

	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Paused = true })
	waitReason(t, repl, reasonPaused)
	e.Redis.FlushAll()
	e.removeSourceBucket(t, "photos")
	update(t, repl, func(s *v1alpha1.ReplicationSpec) {
		s.Paused = false
		s.Restore.Active = true
	})
	waitReason(t, repl, reasonRestoreNeedsForce)
	r.Nil(repl.Status.LastSuccessfulBackup)
	_, err := e.PolicyClient.GetReplication(t.Context(), id)
	r.Equal(codes.NotFound, status.Code(err), "a new backup must not start before the restore")
	update(t, repl, func(s *v1alpha1.ReplicationSpec) { s.Restore.Force = true })
	// Redis also lost the periodic task that sets doneAt
	r.Eventually(func() bool {
		_, err := e.MainClient.StatObject(t.Context(), "photos", "newer.jpg", minio.StatObjectOptions{})
		return err == nil
	}, waitLong, waitRetry, "the bucket must be restored")
	waitReason(t, repl, reasonSynced)
	r.Equal(pb.ReplicationMode_MODE_RESTORE, e.replication(t, id).Mode)
}

func TestReplication_all_buckets(t *testing.T) {
	r := require.New(t)
	e := newTestEnv(t)
	sourceKey, vaultSecret := rand.Text(), rand.Text()
	createSecret(t, e.namespace, "source", map[string]string{"access": sourceKey})
	r.NoError(os.Mkdir(filepath.Join(e.vaultDir, "team"), 0o700))
	r.NoError(os.WriteFile(filepath.Join(e.vaultDir, "team", "account"), fmt.Appendf(nil, `{"secret.key":%q}`, vaultSecret), 0o600))
	e.putObject(t, "photos", "a.jpg")
	e.putObject(t, "docs", "a.txt")
	e.startMount(t)
	e.startOperator(t)

	repl := e.newReplication("account", "")
	mixed := v1alpha1.Credentials{AccessKeyID: fromSecret("source", "access"), SecretAccessKey: fromVault(vaultProvider)}
	repl.Spec.From.Credentials, repl.Spec.To.Credentials = mixed, mixed
	r.NoError(k8sClient.Create(t.Context(), repl))
	e.waitBackup(t, "photos", "a.jpg")
	e.waitBackup(t, "docs", "a.txt")
	waitRun(t, repl, v1alpha1.RunBackup)
	r.Equal(replicationID(repl).User, repl.Status.User)
	e.requireNoLeak(t, sourceKey, vaultSecret)
}

func TestReplication_same_credentials(t *testing.T) {
	r := require.New(t)
	e := newTestEnv(t)
	e.putObject(t, "photos", "a.jpg")
	e.putObject(t, "docs", "a.txt")
	for _, name := range []string{"source", "backup"} {
		createSecret(t, e.namespace, name, map[string]string{"access": rand.Text(), "secret": rand.Text()})
	}
	e.startMount(t)
	e.startOperator(t)

	photos, docs := e.newReplication("photos", "photos"), e.newReplication("docs", "docs")
	r.NoError(k8sClient.Create(t.Context(), photos))
	r.NoError(k8sClient.Create(t.Context(), docs))
	e.waitBackup(t, "photos", "a.jpg")
	e.waitBackup(t, "docs", "a.txt")
	waitReason(t, photos, reasonSynced)
	waitReason(t, docs, reasonSynced)
	r.Equal(photos.Status.User, docs.Status.User)
	entries := func() []string {
		data, err := e.credentialsData(t.Context())
		r.NoError(err)
		return slices.Sorted(maps.Keys(data))
	}
	shared := []string{photos.Status.User + ".from", photos.Status.User + ".to"}
	r.Equal(shared, entries())

	t.Log("overlaps that Chorus rejects")
	all := e.newReplication("all", "")
	r.NoError(k8sClient.Create(t.Context(), all))
	r.Contains(waitReason(t, all, reasonChorusRejected), "unable to create user replication when there are existing bucket replications")
	sameTarget := e.newReplication("same-target", "docs")
	sameTarget.Spec.To.Bucket = "photos"
	r.NoError(k8sClient.Create(t.Context(), sameTarget))
	r.Contains(waitReason(t, sameTarget, reasonChorusRejected), "cannot use bucket photos as destination because it is already used in another replication")
	r.NoError(k8sClient.Delete(t.Context(), sameTarget))
	waitDeleted(t, sameTarget)

	t.Log("duplicate")
	// sorts after the owner, if both are created in the same second
	duplicate := e.newReplication("photos-2", "photos")
	duplicate.Spec.To.Bucket = "photos"
	duplicate.Spec.Mode = v1alpha1.ModeMigration
	r.NoError(k8sClient.Create(t.Context(), duplicate))
	r.Contains(waitReason(t, duplicate, reasonDuplicate), `Replication "photos" already copies the same bucket`)
	before := e.replication(t, replicationID(photos))
	r.Equal(pb.ReplicationMode_MODE_BACKUP, before.Mode)
	r.NoError(k8sClient.Delete(t.Context(), duplicate))
	waitDeleted(t, duplicate)
	r.Equal(before.CreatedAt.AsTime(), e.replication(t, replicationID(photos)).CreatedAt.AsTime(), "the replication of the owner stays")
	r.Equal(shared, entries())

	duplicate.ResourceVersion = ""
	r.NoError(k8sClient.Create(t.Context(), duplicate))
	waitReason(t, duplicate, reasonDuplicate)
	r.NoError(k8sClient.Delete(t.Context(), photos))
	waitDeleted(t, photos)
	waitReason(t, duplicate, reasonSynced)
	r.Equal(pb.ReplicationMode_MODE_MIGRATION, e.replication(t, replicationID(duplicate)).Mode, "the duplicate takes over")

	e.putObject(t, "docs", "b.txt")
	setRestart(t, docs, "1")
	e.waitBackup(t, "docs", "b.txt")
	r.Equal(shared, entries())

	resources := []*v1alpha1.Replication{docs, duplicate, all}
	for _, repl := range resources {
		r.NoError(k8sClient.Delete(t.Context(), repl))
	}
	for _, repl := range resources {
		waitDeleted(t, repl)
	}
	r.Empty(entries(), "the credentials are removed with the last resource")
}

func TestReplication_errors(t *testing.T) {
	e := newTestEnv(t)
	createSecret(t, e.namespace, "source", map[string]string{"access": rand.Text(), "secret": rand.Text()})
	createSecret(t, e.namespace, "backup", map[string]string{"access": rand.Text(), "secret": rand.Text()})
	createSecret(t, e.operatorNamespace, "other-namespace", map[string]string{"access": rand.Text()})
	e.startMount(t)
	e.startOperator(t)

	tests := map[string]struct {
		change      func(*v1alpha1.Replication)
		wantReason  string
		wantMessage string
	}{
		"provider-of-the-operator": {change: func(repl *v1alpha1.Replication) {
			repl.Spec.From.Credentials.SecretAccessKey = fromVault(operatorProvider)
		}, wantReason: reasonInvalidCredentials, wantMessage: `spec.from.credentials.secretAccessKey: provider "operator" is reserved`},
		"secret-of-the-operator": {change: func(repl *v1alpha1.Replication) {
			repl.Namespace = e.operatorNamespace
			repl.Spec.To.Credentials.AccessKeyID = fromSecret(credentialsSecret, "any")
			repl.Spec.From.Credentials = v1alpha1.Credentials{AccessKeyID: fromVault(vaultProvider), SecretAccessKey: fromVault(vaultProvider)}
		}, wantReason: reasonInvalidCredentials, wantMessage: "is reserved"},
		"secret-of-another-namespace": {change: func(repl *v1alpha1.Replication) {
			repl.Spec.From.Credentials.AccessKeyID = fromSecret("other-namespace", "access")
		}, wantReason: reasonSecretNotReady, wantMessage: `Secret "other-namespace" not found`},
		"missing-secret-key": {change: func(repl *v1alpha1.Replication) {
			repl.Spec.From.Credentials.AccessKeyID = fromSecret("source", "other")
		}, wantReason: reasonSecretNotReady, wantMessage: `no value for key "other"`},
		"unknown-storage": {change: func(repl *v1alpha1.Replication) {
			repl.Spec.To.Storage = "unknown"
		}, wantReason: reasonChorusRejected, wantMessage: "Chorus rejected the request: storage unknown not found"},
		"missing-bucket": {change: func(repl *v1alpha1.Replication) {
			repl.Spec.From.Bucket = "missing"
		}, wantReason: reasonChorusRejected, wantMessage: "bucket missing not exists in source storage"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			repl := e.newReplication(name, "")
			tt.change(repl)
			r.NoError(k8sClient.Create(t.Context(), repl))
			r.Contains(waitReason(t, repl, tt.wantReason), tt.wantMessage)
			if repl.Spec.From.Bucket != "" {
				e.putObject(t, "missing", "b.jpg")
				waitReason(t, repl, reasonSynced)
			}
			r.NoError(k8sClient.Delete(t.Context(), repl))
			waitDeleted(t, repl)
		})
	}
}

func TestCredentialsSecret_concurrent_writes(t *testing.T) {
	r := require.New(t)
	const resources = 20
	reconciler := &ReplicationReconciler{Client: k8sClient, Config: Config{Namespace: newNamespace(t), CredentialsSecret: credentialsSecret}}
	write := func(value func(i int) []byte) {
		var group errgroup.Group
		for i := range resources {
			group.Go(func() error {
				return reconciler.patchCredentialsSecret(t.Context(), map[string][]byte{fmt.Sprintf("entry-%d", i): value(i)})
			})
		}
		r.NoError(group.Wait())
	}
	names := func() []string {
		var secret corev1.Secret
		r.NoError(k8sClient.Get(t.Context(), client.ObjectKey{Namespace: reconciler.Namespace, Name: credentialsSecret}, &secret))
		return slices.Collect(maps.Keys(secret.Data))
	}

	write(func(int) []byte { return []byte("{}") })
	r.Len(names(), resources)
	write(func(i int) []byte {
		if i == 0 {
			return []byte("{}")
		}
		return nil
	})
	r.Equal([]string{"entry-0"}, names())
}

func TestCredentialsSecret_full(t *testing.T) {
	tests := map[string]map[string][]byte{
		"limit of the values": {"large": make([]byte, corev1.MaxSecretSize+1)},
		// the names also count for the size limit of etcd
		"limit of etcd": func() map[string][]byte {
			entries := map[string][]byte{}
			for i := range 8000 {
				entries[fmt.Sprintf("%0*d", validation.DNS1123SubdomainMaxLength, i)] = []byte("{}")
			}
			return entries
		}(),
	}
	for name, entries := range tests {
		t.Run(name, func(t *testing.T) {
			r := require.New(t)
			reconciler := &ReplicationReconciler{Client: k8sClient, Config: Config{Namespace: newNamespace(t), CredentialsSecret: credentialsSecret}}
			r.NoError(reconciler.patchCredentialsSecret(t.Context(), map[string][]byte{"small": []byte("{}")}))
			err := reconciler.patchCredentialsSecret(t.Context(), entries)
			var condErr *conditionError
			r.ErrorAs(err, &condErr)
			r.Equal(reasonCredentialsSecretFull, condErr.reason)
		})
	}
}

func TestChorusUser(t *testing.T) {
	r := require.New(t)
	e := testEnv{namespace: "backups"}
	repl := e.newReplication("photos", "photos")
	// a changed format creates all replications again
	r.Equal("backups.source-2a1e7e249d49c696e4e42aff2de7daa8", chorusUser(repl))
	r.Equal(chorusUser(repl), chorusUser(e.newReplication("docs", "docs")))

	users := map[string]string{chorusUser(repl): "original"}
	for name, change := range map[string]func(*v1alpha1.Replication){
		"namespace":    func(repl *v1alpha1.Replication) { repl.Namespace = "other" },
		"from storage": func(repl *v1alpha1.Replication) { repl.Spec.From.Storage = "other" },
		"to storage":   func(repl *v1alpha1.Replication) { repl.Spec.To.Storage = "other" },
		"Secret name":  func(repl *v1alpha1.Replication) { repl.Spec.To.Credentials.AccessKeyID.FromSecret.Name = "other" },
		"Secret key":   func(repl *v1alpha1.Replication) { repl.Spec.From.Credentials.SecretAccessKey.FromSecret.Key = "other" },
		"moved letter": func(repl *v1alpha1.Replication) {
			repl.Spec.To.Credentials.AccessKeyID = fromSecret("backupa", "ccess")
		},
		"Vault":          func(repl *v1alpha1.Replication) { repl.Spec.To.Credentials.AccessKeyID = fromVault("a") },
		"Vault provider": func(repl *v1alpha1.Replication) { repl.Spec.To.Credentials.AccessKeyID = fromVault("b") },
		"longest names": func(repl *v1alpha1.Replication) {
			repl.Namespace = strings.Repeat("n", validation.DNS1123LabelMaxLength)
			repl.Spec.From.Credentials.AccessKeyID = fromSecret(strings.Repeat("s", validation.DNS1123SubdomainMaxLength), "access")
		},
		"Vault key with other characters": func(repl *v1alpha1.Replication) {
			repl.Spec.From.Credentials.AccessKeyID = fromVault("a")
			repl.Spec.From.Credentials.AccessKeyID.FromVault.Key = `team/a\:b`
		},
	} {
		repl := e.newReplication("photos", "photos")
		change(repl)
		user := chorusUser(repl)
		r.Empty(users[user], "%s must change the user", name)
		users[user] = name
		r.Empty(validation.IsConfigMapKey(documentName(repl, sideFrom)), name)
	}
}
