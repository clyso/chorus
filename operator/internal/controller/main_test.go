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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/minio/minio-go/v7"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	chorusCredentials "github.com/clyso/chorus/pkg/credentials"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

const (
	waitLong  = 30 * time.Second
	waitRetry = 20 * time.Millisecond

	credentialsSecret = "chorus-credentials"
	operatorProvider  = "operator"
	vaultProvider     = "accounts"

	sourceStorage = "main"
	backupStorage = "f1"
)

var (
	scheme     = runtime.NewScheme()
	restConfig *rest.Config
	k8sClient  client.Client
)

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
	restConfig, err = env.Start()
	if err != nil {
		return 0, fmt.Errorf("unable to start the API server, use `make test-operator`: %w", err)
	}
	defer func() {
		if stopErr := env.Stop(); err == nil {
			err = stopErr
		}
	}()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return 0, err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return 0, err
	}
	k8sClient, err = client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return 0, err
	}
	return m.Run(), nil
}

type logBuffer struct {
	buffer bytes.Buffer
	mu     sync.Mutex
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

type accessKeys struct {
	seen sync.Map
}

func (k *accessKeys) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if _, credential, ok := strings.Cut(req.Header.Get("Authorization"), "Credential="); ok {
			key, _, _ := strings.Cut(credential, "/")
			k.seen.Store(key, true)
		}
		next.ServeHTTP(w, req)
	})
}

type testEnv struct {
	app.EmbeddedEnv
	sourceKeys        accessKeys
	log               logBuffer
	operatorNamespace string
	namespace         string
	mountDir          string
	vaultDir          string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	r := require.New(t)
	e := &testEnv{
		operatorNamespace: newNamespace(t),
		namespace:         newNamespace(t),
		mountDir:          t.TempDir(),
		vaultDir:          t.TempDir(),
	}
	providers := chorusCredentials.Providers{
		operatorProvider: {Type: chorusCredentials.Filesystem, Directory: e.mountDir, CacheTTL: new(time.Duration(0))},
		// Chorus treats references to all provider types in the same way
		vaultProvider: {Type: chorusCredentials.Filesystem, Directory: e.vaultDir, CacheTTL: new(time.Duration(0))},
	}

	workerConf, err := worker.GetConfig()
	r.NoError(err)
	workerConf.Features.ACL = false
	workerConf.Features.Tagging = false
	workerConf.Log.Level = "error"
	workerConf.CredentialProviders = providers
	workerConf.Storage.DynamicCredentials.Enabled = true
	// a leaked credential must be readable for the test
	workerConf.Storage.DynamicCredentials.DisableEncryption = true

	proxyConf, err := proxy.GetConfig()
	r.NoError(err)
	proxyConf.Features.ACL = false
	proxyConf.Features.Tagging = false
	proxyConf.Log.Level = "error"
	proxyConf.CredentialProviders = providers
	proxyConf.Storage.DynamicCredentials = workerConf.Storage.DynamicCredentials

	e.EmbeddedEnv = app.SetupEmbedded(t, workerConf, proxyConf, app.WithStorageMiddleware(sourceStorage, e.sourceKeys.middleware))
	return e
}

func newNamespace(t *testing.T) string {
	t.Helper()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}
	require.NoError(t, k8sClient.Create(t.Context(), namespace))
	return namespace.Name
}

func (e *testEnv) startOperator(t *testing.T) (stop func()) {
	t.Helper()
	r := require.New(t)
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Logger:     zap.New(zap.WriteTo(io.MultiWriter(&e.log, t.Output()))),
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{e.operatorNamespace: {}, e.namespace: {}}},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	r.NoError(err)
	reconciler := &ReplicationReconciler{
		Client: mgr.GetClient(),
		Chorus: e.ChorusClient,
		Policy: e.PolicyClient,
		Config: Config{
			Namespace:           e.operatorNamespace,
			CredentialsSecret:   credentialsSecret,
			CredentialsProvider: operatorProvider,
			PollInterval:        100 * time.Millisecond,
			RunPollInterval:     50 * time.Millisecond,
			RetryMin:            10 * time.Millisecond,
			RetryMax:            100 * time.Millisecond,
		},
	}
	r.NoError(reconciler.SetupWithManager(mgr))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("operator failed: %v", err)
		}
	})
	t.Cleanup(stop)
	return stop
}

// startMount copies the operator-owned Secret into a directory, as the kubelet does for the workers.
func (e *testEnv) startMount(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(waitRetry)
		defer ticker.Stop()
		for {
			if err := e.updateMount(ctx); err != nil && ctx.Err() == nil {
				t.Errorf("unable to update the mounted Secret: %v", err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func (e *testEnv) updateMount(ctx context.Context) error {
	data, err := e.credentialsData(ctx)
	if err != nil {
		return err
	}
	files, err := os.ReadDir(e.mountDir)
	if err != nil {
		return err
	}
	for _, file := range files {
		if _, ok := data[file.Name()]; !ok {
			if err := os.Remove(filepath.Join(e.mountDir, file.Name())); err != nil {
				return err
			}
		}
	}
	for name, value := range data {
		temp := filepath.Join(filepath.Dir(e.mountDir), "mount.tmp")
		if err := os.WriteFile(temp, value, 0o600); err != nil {
			return err
		}
		if err := os.Rename(temp, filepath.Join(e.mountDir, name)); err != nil {
			return err
		}
	}
	return nil
}

func (e *testEnv) credentialsData(ctx context.Context) (map[string][]byte, error) {
	var secret corev1.Secret
	err := k8sClient.Get(ctx, client.ObjectKey{Namespace: e.operatorNamespace, Name: credentialsSecret}, &secret)
	return secret.Data, client.IgnoreNotFound(err)
}

func createSecret(t *testing.T, namespace, name string, data map[string]string) {
	t.Helper()
	require.NoError(t, k8sClient.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		StringData: data,
	}))
}

func fromSecret(name, key string) v1alpha1.CredentialSource {
	return v1alpha1.CredentialSource{FromSecret: &v1alpha1.SecretKeyReference{Name: name, Key: key}}
}

func fromVault(provider string) v1alpha1.CredentialSource {
	return v1alpha1.CredentialSource{FromVault: &v1alpha1.VaultReference{Provider: provider, Key: "team/account", Selector: `secret\.key`}}
}

// newReplication expects the Secrets "source" and "backup" with the keys "access" and "secret".
// An empty bucket means all buckets.
func (e *testEnv) newReplication(name string, bucket v1alpha1.BucketName) *v1alpha1.Replication {
	return &v1alpha1.Replication{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.namespace, Name: name},
		Spec: v1alpha1.ReplicationSpec{
			Mode: v1alpha1.ModeBackup,
			From: v1alpha1.Source{Bucket: bucket, StorageAccess: v1alpha1.StorageAccess{Storage: sourceStorage, Credentials: v1alpha1.Credentials{
				AccessKeyID: fromSecret("source", "access"), SecretAccessKey: fromSecret("source", "secret"),
			}}},
			To: v1alpha1.Destination{StorageAccess: v1alpha1.StorageAccess{Storage: backupStorage, Credentials: v1alpha1.Credentials{
				AccessKeyID: fromSecret("backup", "access"), SecretAccessKey: fromSecret("backup", "secret"),
			}}},
		},
	}
}

func update(t *testing.T, repl *v1alpha1.Replication, change func(*v1alpha1.ReplicationSpec)) {
	t.Helper()
	original := repl.DeepCopy()
	change(&repl.Spec)
	require.NoError(t, k8sClient.Patch(t.Context(), repl, client.MergeFrom(original)))
}

// waitReason returns the message of the Ready condition.
func waitReason(t *testing.T, repl *v1alpha1.Replication, reason string) string {
	t.Helper()
	var condition *metav1.Condition
	require.Eventually(t, func() bool {
		if err := k8sClient.Get(t.Context(), client.ObjectKeyFromObject(repl), repl); err != nil {
			return false
		}
		condition = meta.FindStatusCondition(repl.Status.Conditions, conditionReady)
		return condition != nil && condition.Reason == reason && condition.ObservedGeneration == repl.Generation
	}, waitLong, waitRetry, "resource does not get the reason %s", reason)
	ready := reason == reasonSynced || reason == reasonPaused
	require.Equal(t, ready, condition.Status == metav1.ConditionTrue)
	return condition.Message
}

func setRestart(t *testing.T, repl *v1alpha1.Replication, value string) {
	t.Helper()
	original := repl.DeepCopy()
	repl.Annotations = map[string]string{restartAnnotation: value}
	require.NoError(t, k8sClient.Patch(t.Context(), repl, client.MergeFrom(original)))
}

func waitStatus(t *testing.T, repl *v1alpha1.Replication, message string, isExpected func(v1alpha1.ReplicationStatus) bool) {
	t.Helper()
	if !assert.Eventually(t, func() bool {
		err := k8sClient.Get(t.Context(), client.ObjectKeyFromObject(repl), repl)
		return err == nil && isExpected(repl.Status)
	}, waitLong, waitRetry, message) {
		require.FailNow(t, "unexpected status", "%+v", repl.Status)
	}
}

// waitRun waits until the current run has succeeded.
func waitRun(t *testing.T, repl *v1alpha1.Replication, mode v1alpha1.RunMode) {
	t.Helper()
	waitStatus(t, repl, fmt.Sprintf("a run in mode %s must succeed", mode), func(s v1alpha1.ReplicationStatus) bool {
		run := s.CurrentRun
		return run != nil && run.Mode == mode && run.State == v1alpha1.RunSucceeded && run.ObjectsPending == 0
	})
}

// backupMetrics returns the values by resource name.
func (e *testEnv) backupMetrics(t *testing.T) map[string]float64 {
	t.Helper()
	r := require.New(t)
	registry := prometheus.NewPedanticRegistry()
	r.NoError(registry.Register(NewBackupCollector(k8sClient)))
	families, err := registry.Gather()
	r.NoError(err)
	result := map[string]float64{}
	for _, family := range families {
		r.Equal("chorus_replication_last_successful_backup_timestamp_seconds", family.GetName())
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["namespace"] == e.namespace {
				result[labels["name"]] = metric.GetGauge().GetValue()
			}
		}
	}
	return result
}

func waitDeleted(t *testing.T, repl *v1alpha1.Replication) {
	t.Helper()
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(k8sClient.Get(t.Context(), client.ObjectKeyFromObject(repl), repl))
	}, waitLong, waitRetry, "resource is not deleted")
}

func (e *testEnv) putObject(t *testing.T, bucket, name string) {
	t.Helper()
	r := require.New(t)
	exists, err := e.MainClient.BucketExists(t.Context(), bucket)
	r.NoError(err)
	if !exists {
		r.NoError(e.MainClient.MakeBucket(t.Context(), bucket, minio.MakeBucketOptions{}))
	}
	_, err = e.MainClient.PutObject(t.Context(), bucket, name, strings.NewReader("data"), 4, minio.PutObjectOptions{})
	r.NoError(err)
}

func (e *testEnv) removeSourceBucket(t *testing.T, bucket string) {
	t.Helper()
	r := require.New(t)
	for object := range e.MainClient.ListObjects(t.Context(), bucket, minio.ListObjectsOptions{Recursive: true}) {
		r.NoError(object.Err)
		r.NoError(e.MainClient.RemoveObject(t.Context(), bucket, object.Key, minio.RemoveObjectOptions{}))
	}
	r.NoError(e.MainClient.RemoveBucket(t.Context(), bucket))
}

func (e *testEnv) requireSource(t *testing.T, bucket, name string) {
	t.Helper()
	_, err := e.MainClient.StatObject(t.Context(), bucket, name, minio.StatObjectOptions{})
	require.NoError(t, err, "object %s/%s must be on the source", bucket, name)
}

func (e *testEnv) waitBackup(t *testing.T, bucket, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := e.F1Client.StatObject(t.Context(), bucket, name, minio.StatObjectOptions{})
		return err == nil
	}, waitLong, waitRetry, "object %s/%s is not in the backup", bucket, name)
}

func (e *testEnv) replication(t *testing.T, id *pb.ReplicationID) *pb.Replication {
	t.Helper()
	info, err := e.PolicyClient.GetReplication(t.Context(), id)
	require.NoError(t, err)
	return info
}

func (e *testEnv) requireNoLeak(t *testing.T, secrets ...string) {
	t.Helper()
	r := require.New(t)
	// longer values are cut
	miniredis.DumpMaxLineLen = 1 << 20
	places := map[string]string{"operator log": e.log.String()}
	for db := range 4 {
		e.Redis.Select(db)
		places[fmt.Sprintf("Redis database %d", db)] = e.Redis.Dump()
	}
	r.Contains(strings.Join(slices.Collect(maps.Values(places)), ""), "${"+operatorProvider+":", "the references must be found in Redis")
	var resources v1alpha1.ReplicationList
	r.NoError(k8sClient.List(t.Context(), &resources, client.InNamespace(e.namespace)))
	r.NotEmpty(resources.Items)
	var events corev1.EventList
	r.NoError(k8sClient.List(t.Context(), &events, client.InNamespace(e.namespace)))
	for place, objects := range map[string]any{"resources": resources, "events": events} {
		raw, err := json.Marshal(objects)
		r.NoError(err)
		places[place] = string(raw)
	}
	for place, content := range places {
		for _, secret := range secrets {
			r.False(strings.Contains(content, secret), "a credential is in: %s", place)
		}
	}
}
