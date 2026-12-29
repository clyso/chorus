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

package main

import (
	"errors"
	"flag"
	"os"
	"strings"
	"time"

	"go.uber.org/zap/zapcore"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	"github.com/clyso/chorus/operator/internal/controller"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

// this information will be collected when built, by -ldflags="-X 'main.version=$(tag)' -X 'main.commit=$(commit)'".
var (
	version = "development"
	commit  = "not set"
	date    = "not set"
)

func main() {
	metricsAddr := flag.String("metrics-bind-address", ":8080", "address of the Prometheus metrics endpoint, 0 to disable it")
	probeAddr := flag.String("health-probe-bind-address", ":8081", "address of the health probe endpoints")
	leaderElect := flag.Bool("leader-elect", false, "ensure that only one of several operator replicas is active")
	chorusAddress := flag.String("chorus-address", "", "host:port of the gRPC API of the Chorus worker")
	watchNamespaces := flag.String("watch-namespaces", "", "comma-separated namespaces with Replication resources and their Secrets, in addition to --namespace")
	config := controller.Config{
		PollInterval:    time.Minute,
		RunPollInterval: 15 * time.Second,
		RetryMin:        2 * time.Second,
		RetryMax:        time.Minute,
	}
	flag.StringVar(&config.Namespace, "namespace", "", "namespace of the operator, its Secret and its leader election Lease")
	flag.StringVar(&config.CredentialsSecret, "credentials-secret", "", "name of the Secret that the operator creates with the credentials for Chorus")
	flag.StringVar(&config.CredentialsProvider, "credentials-provider", "", "name of the filesystem provider in credentialProviders of the Chorus config that reads this Secret")
	// expected errors, e.g. while Chorus does not have a new Secret yet, are also logged with the level error
	logOpts := zap.Options{StacktraceLevel: zapcore.DPanicLevel}
	logOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&logOpts)))
	for _, name := range []string{"chorus-address", "namespace", "credentials-secret", "credentials-provider"} {
		if flag.Lookup(name).Value.String() == "" {
			ctrl.Log.Info("missing required flag", "flag", name)
			os.Exit(2)
		}
	}
	if err := run(*metricsAddr, *probeAddr, *leaderElect, *chorusAddress, *watchNamespaces, config); err != nil {
		ctrl.Log.Error(err, "critical error. Shutdown application")
		os.Exit(1)
	}
}

func run(metricsAddr, probeAddr string, leaderElect bool, chorusAddress, watchNamespaces string, config controller.Config) (err error) {
	ctrl.Log.Info("starting operator", "version", version, "commit", commit, "date", date)

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	namespaces := map[string]cache.Config{config.Namespace: {}}
	for namespace := range strings.SplitSeq(watchNamespaces, ",") {
		if namespace = strings.TrimSpace(namespace); namespace != "" {
			namespaces[namespace] = cache.Config{}
		}
	}

	conn, err := controller.ConnectChorus(chorusAddress)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()

	restConfig, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		Cache:                  cache.Options{DefaultNamespaces: namespaces},
		LeaderElection:         leaderElect,
		LeaderElectionID:       "operator.chorus.clyso.com",
		// also outside of a cluster
		LeaderElectionNamespace: config.Namespace,
		// Safe because the process exits right after the manager stops.
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		return err
	}
	reconciler := &controller.ReplicationReconciler{
		Client: mgr.GetClient(),
		Chorus: pb.NewChorusClient(conn),
		Policy: pb.NewPolicyClient(conn),
		Config: config,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return err
	}
	if err := metrics.Registry.Register(controller.NewBackupCollector(mgr.GetClient())); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}
