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

package app

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rs/xid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/service/worker/handler"
)

const serviceStartupTimeout = time.Minute

var (
	asynqRetry = 100 * time.Millisecond
)

var WorkerRetryConf = handler.Config{
	SwiftRetryInterval:       asynqRetry * 5,
	PauseRetryInterval:       asynqRetry * 2,
	SwitchRetryInterval:      asynqRetry * 2,
	SchedulePollInterval:     asynqRetry * 2,
	InitHistorySize:          100,
	QueueUpdateInterval:      asynqRetry * 2,
	TaskCheckInterval:        asynqRetry,
	DelayedTaskCheckInterval: asynqRetry * 2,
	CopyPartConcurrency:      4,
	BackupPrefix:             ".chorus/",
	CustomErrRetryInterval:   &asynqRetry,
}

func workerRetryConf(conf *handler.Config) *handler.Config {
	res := WorkerRetryConf
	if conf != nil {
		res.CustomMaxRetry = conf.CustomMaxRetry
		res.InitHistorySize = conf.InitHistorySize
	}
	return &res
}

type Chorus struct {
	PolicyClient  pb.PolicyClient
	ChorusClient  pb.ChorusClient
	WebhookClient pb.WebhookClient

	// StopServices waits for shutdown before a restart using the same Redis.
	// Test cleanup calls it automatically if the services are still running.
	StopServices func()

	UrlHttpApi string
	ProxyAddr  string
	RedisAddr  string

	ProxyPort int

	WaitShort  time.Duration
	RetryShort time.Duration
	WaitLong   time.Duration
	RetryLong  time.Duration
}

// servicePorts holds each listener until all ports for one deployment have
// been selected. Closing them one by one during selection can reuse a port.
type servicePorts struct {
	listeners []net.Listener
}

// reserve selects a free loopback port. A nonzero port keeps an address that
// the caller has already advertised, such as a webhook callback.
func (p *servicePorts) reserve(t testing.TB, port int) (int, string) {
	t.Helper()
	r := require.New(t)

	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	listener, err := net.Listen("tcp", address)
	r.NoError(err, "unable to reserve test address %s", address)

	if len(p.listeners) == 0 {
		t.Cleanup(func() { p.release(t) })
	}
	p.listeners = append(p.listeners, listener)

	addr := listener.Addr().(*net.TCPAddr)
	return addr.Port, addr.String()
}

// release lets the services bind their configured ports. Call it just before startup.
func (p *servicePorts) release(t testing.TB) {
	t.Helper()

	for _, listener := range p.listeners {
		if err := listener.Close(); err != nil {
			t.Errorf("unable to release test address %s: %v", listener.Addr(), err)
		}
	}
	p.listeners = nil
}

func httpEndpoint(host string) string {
	address := url.URL{
		Scheme: "http",
		Host:   host,
	}
	return address.String()
}

func SetupChorus(t testing.TB, workerConf *worker.Config, proxyConf *proxy.Config) Chorus {
	t.Helper()
	return SetupChorusWithRedis(t, "", workerConf, proxyConf)
}

// SetupChorusWithRedis reuses the given Redis across restarts. An empty
// address sets up test Redis after reserving the Worker callback port.
func SetupChorusWithRedis(t testing.TB, redisAddr string, workerConf *worker.Config, proxyConf *proxy.Config) Chorus {
	t.Helper()
	r := require.New(t)

	workerConf, err := DeepCopyStruct(workerConf)
	r.NoError(err, "unable to copy Worker settings")
	workerConf.Worker = workerRetryConf(workerConf.Worker)

	e := Chorus{
		WaitShort:  waitShort,
		RetryShort: retryShort,
		WaitLong:   waitLong,
		RetryLong:  retryLong,
	}

	var ports servicePorts
	workerConf.Api.HttpPort, e.UrlHttpApi = ports.reserve(t, workerConf.Api.HttpPort)
	e.UrlHttpApi = httpEndpoint(e.UrlHttpApi)

	if redisAddr == "" {
		redisAddr = testutil.SetupRedisAddr(t)
	}
	workerConf.Redis.Addresses = []string{redisAddr}
	e.RedisAddr = redisAddr

	if proxyConf != nil {
		proxyConf, err = DeepCopyStruct(proxyConf)
		r.NoError(err, "unable to copy Proxy settings")

		proxyConf.Redis.Addresses = []string{redisAddr}
		proxyConf.Port, e.ProxyAddr = ports.reserve(t, 0)
		e.ProxyPort = proxyConf.Port
		proxyConf.Address = e.ProxyAddr
	}

	workerConf.Api.Enabled = true
	workerConf.Api.Webhook.Enabled = true

	var grpcAddr string
	workerConf.Api.GrpcPort, grpcAddr = ports.reserve(t, 0)

	webhookGrpcAddr := grpcAddr
	if workerConf.Api.Webhook.GrpcPort > 0 {
		workerConf.Api.Webhook.GrpcPort, webhookGrpcAddr = ports.reserve(t, 0)
		workerConf.Api.Webhook.HttpPort, _ = ports.reserve(t, 0)
	}

	ports.release(t)
	ctx, stop := startChorusServices(t, workerConf, proxyConf)
	e.StopServices = stop

	grpcConn := connectGRPC(t, ctx, grpcAddr)
	e.PolicyClient = pb.NewPolicyClient(grpcConn)
	e.ChorusClient = pb.NewChorusClient(grpcConn)

	webhookConn := grpcConn
	if webhookGrpcAddr != grpcAddr {
		webhookConn = connectGRPC(t, ctx, webhookGrpcAddr)
	}
	e.WebhookClient = pb.NewWebhookClient(webhookConn)
	return e
}

// Both services run in one process. Initialize the shared defaults before
// starting either service, just as standalone does.
func startChorusServices(t testing.TB, workerConf *worker.Config, proxyConf *proxy.Config) (context.Context, func()) {
	t.Helper()
	r := require.New(t)

	r.NoError(workerConf.Validate(), "invalid Worker configuration")
	if proxyConf != nil {
		r.NoError(proxyConf.Validate(), "invalid Proxy configuration")
	}

	features.Set(workerConf.Features)

	workerApp := dom.AppInfo{
		Version: "test",
		App:     "worker",
		AppID:   xid.New().String(),
	}
	workerLogger := log.GetLogger(workerConf.Log, workerApp.App, workerApp.AppID)

	lifetime, cancel := context.WithCancel(t.Context())
	group, ctx := errgroup.WithContext(lifetime)
	if proxyConf != nil {
		proxyApp := dom.AppInfo{
			Version: "test",
			App:     "proxy",
			AppID:   xid.New().String(),
		}
		proxyLogger := log.CreateLogger(proxyConf.Log, proxyApp.App, proxyApp.AppID)
		group.Go(func() error {
			return proxy.Serve(ctx, proxyApp, proxyConf, proxyLogger)
		})
	}

	group.Go(func() error {
		return worker.Serve(ctx, workerApp, workerConf, workerLogger)
	})
	stop := sync.OnceFunc(func() {
		cancel()
		if err := group.Wait(); util.IsServerError(err) {
			t.Errorf("Chorus services failed: %v", err)
		}
	})
	t.Cleanup(stop)

	if proxyConf != nil {
		waitForProxy(t, ctx, proxyConf.Address)
	}
	return ctx, stop
}

// Proxy and Worker bind independently. A TCP connection checks readiness
// without authenticating a user or warming any credential documents.
func waitForProxy(t testing.TB, ctx context.Context, address string) {
	t.Helper()

	ready, cancel := context.WithTimeout(ctx, serviceStartupTimeout)
	defer cancel()

	var dialer net.Dialer
	for {
		conn, err := dialer.DialContext(ready, "tcp", address)
		if err == nil {
			require.NoError(t, conn.Close())
			return
		}

		select {
		case <-ready.Done():
			t.Fatalf("Proxy at %s did not become ready: %v", address, err)
		case <-time.After(retryShort):
		}
	}
}

func connectGRPC(t testing.TB, ctx context.Context, address string) *grpc.ClientConn {
	t.Helper()
	r := require.New(t)

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	r.NoError(err, "unable to create a gRPC client for %s", address)
	t.Cleanup(func() { r.NoError(conn.Close()) })

	// Tests expect setup to return only once the service is listening.
	ready, cancel := context.WithTimeout(ctx, serviceStartupTimeout)
	defer cancel()

	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		if state == connectivity.Idle {
			conn.Connect()
		}
		if !conn.WaitForStateChange(ready, state) {
			t.Fatalf("gRPC service at %s did not become ready: %v", address, ready.Err())
		}
	}
	return conn
}
