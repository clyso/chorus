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
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/hibiken/asynq"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
)

const (
	embeddedMain           = "main"
	embeddedFirstFollower  = "f1"
	embeddedSecondFollower = "f2"
)

const (
	user = "test"

	retryShort = 20 * time.Millisecond
	retryLong  = 50 * time.Millisecond
)

var (
	// can override with make test TEST_WAIT_SHORT=10s
	waitShort = getDurationEvar("TEST_WAIT_SHORT", 5*time.Second)
	// can override with make test TEST_WAIT_LONG=60s
	waitLong = getDurationEvar("TEST_WAIT_LONG", 20*time.Second)
)

func getDurationEvar(name string, defaultVal time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		dur, err := time.ParseDuration(v)
		if err != nil {
			panic(fmt.Sprintf("cannot parse duration from env var %s=%s: %v", name, v, err))
		}
		return dur
	}
	return defaultVal
}

type EmbeddedEnv struct {
	MainClient     *mclient.Client
	F1Client       *mclient.Client
	F2Client       *mclient.Client
	ProxyClient    *mclient.Client
	ProxyAwsClient *awss3.Client
	MpMainClient   *mclient.Core
	MpF1Client     *mclient.Core
	MpF2Client     *mclient.Core
	MpProxyClient  *mclient.Core

	TaskClient *asynq.Client
	// Redis is nil when tests run against external Redis.
	Redis *miniredis.Miniredis

	PolicyClient pb.PolicyClient
	ChorusClient pb.ChorusClient
	DiffClient   pb.DiffClient

	UrlHttpApi string

	WaitShort  time.Duration
	RetryShort time.Duration
	WaitLong   time.Duration
	RetryLong  time.Duration
}

func (e *EmbeddedEnv) CreateMainFollowerUserReplications(t testing.TB) {
	t.Helper()
	ctx := t.Context()
	r := require.New(t)

	for _, follower := range []string{
		embeddedFirstFollower,
		embeddedSecondFollower,
	} {
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
			Id: &pb.ReplicationID{
				User:        user,
				FromStorage: embeddedMain,
				ToStorage:   follower,
			},
		})
		r.NoError(err, "unable to create replication to %s", follower)
	}
}

// NewFakeS3Storage starts an in-memory S3 endpoint with a distinct key pair per user.
func NewFakeS3Storage(t testing.TB, users ...string) s3.Storage {
	t.Helper()
	return newFakeS3Storage(t, nil, users...)
}

func newFakeS3Storage(t testing.TB, middleware func(http.Handler) http.Handler, users ...string) s3.Storage {
	t.Helper()

	handler := gofakes3.New(s3mem.New()).Server()
	if middleware != nil {
		handler = middleware(handler)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	creds := make(map[string]s3.CredentialsV4, len(users))
	for _, alias := range users {
		creds[alias] = s3.CredentialsV4{
			AccessKeyID:     rand.Text(),
			SecretAccessKey: rand.Text(),
		}
	}

	return s3.Storage{
		StorageAddress: s3.StorageAddress{
			Address:  server.URL,
			Provider: s3.ProviderOther,
		},
		Credentials: creds,
	}
}

type EmbeddedOption func(*embeddedOptions)

type embeddedOptions struct {
	middleware map[string]func(http.Handler) http.Handler
}

// WithStorageMiddleware wraps the fake S3 endpoint of the storage ("main", "f1" or "f2").
func WithStorageMiddleware(storage string, middleware func(http.Handler) http.Handler) EmbeddedOption {
	return func(o *embeddedOptions) {
		o.middleware[storage] = middleware
	}
}

// SetupEmbedded creates the same three storage bindings for Worker and Proxy.
func SetupEmbedded(t testing.TB, workerConf *worker.Config, proxyConf *proxy.Config, opts ...EmbeddedOption) EmbeddedEnv {
	t.Helper()
	r := require.New(t)

	options := embeddedOptions{middleware: map[string]func(http.Handler) http.Handler{}}
	for _, opt := range opts {
		opt(&options)
	}

	e := EmbeddedEnv{
		WaitShort:  waitShort,
		RetryShort: retryShort,
		WaitLong:   waitLong,
		RetryLong:  retryLong,
	}

	workerConf.Worker = workerRetryConf(workerConf.Worker)

	redisAddr, mr := testutil.SetupRedisServer(t)
	e.Redis = mr
	proxyConf.Redis.Addresses = []string{redisAddr}
	workerConf.Redis.Addresses = []string{redisAddr}

	e.TaskClient = asynq.NewClient(util.NewRedisAsynq(workerConf.Redis, workerConf.Redis.QueueDB))
	t.Cleanup(func() { r.NoError(e.TaskClient.Close(), "unable to close the task client") })

	main := newFakeS3Storage(t, options.middleware[embeddedMain], user)
	first := newFakeS3Storage(t, options.middleware[embeddedFirstFollower], user)
	second := newFakeS3Storage(t, options.middleware[embeddedSecondFollower], user)

	storages := map[string]s3.Storage{
		embeddedMain:           main,
		embeddedFirstFollower:  first,
		embeddedSecondFollower: second,
	}

	proxyDC := proxyConf.Storage.DynamicCredentials
	proxyConf.Storage = ProxyS3Config(embeddedMain, storages)
	proxyConf.Storage.DynamicCredentials = proxyDC
	proxyConf.Auth.UseStorage = embeddedMain

	workerDC := workerConf.Storage.DynamicCredentials
	workerConf.Storage = WorkerS3Config(embeddedMain, storages)
	workerConf.Storage.DynamicCredentials = workerDC

	e.MainClient, e.MpMainClient = CreateClient(t, main.StorageAddress, main.Credentials[user])
	e.F1Client, e.MpF1Client = CreateClient(t, first.StorageAddress, first.Credentials[user])
	e.F2Client, e.MpF2Client = CreateClient(t, second.StorageAddress, second.Credentials[user])

	var ports servicePorts
	proxyConf.Port, proxyConf.Address = ports.reserve(t, 0)
	workerConf.Api.Enabled = true

	var grpcAddr string
	workerConf.Api.GrpcPort, grpcAddr = ports.reserve(t, 0)
	workerConf.Api.HttpPort, e.UrlHttpApi = ports.reserve(t, 0)
	e.UrlHttpApi = httpEndpoint(e.UrlHttpApi)

	// Callers inspect these settings while the services normalize their own copies.
	proxyConfCopy, err := DeepCopyStruct(proxyConf)
	r.NoError(err, "unable to copy Proxy settings")

	workerConfCopy, err := DeepCopyStruct(workerConf)
	r.NoError(err, "unable to copy Worker settings")

	ports.release(t)
	ctx, _ := startChorusServices(t, workerConfCopy, proxyConfCopy)

	proxyAddress := s3.StorageAddress{Address: proxyConf.Address}
	e.ProxyClient, e.MpProxyClient = CreateClient(t, proxyAddress, main.Credentials[user])
	// The switch tests also exercise AWS multipart signing through the Proxy.
	e.ProxyAwsClient = s3client.NewAWSClient(proxyAddress, main.Credentials[user])

	grpcConn := connectGRPC(t, ctx, grpcAddr)
	e.PolicyClient = pb.NewPolicyClient(grpcConn)
	e.ChorusClient = pb.NewChorusClient(grpcConn)
	e.DiffClient = pb.NewDiffClient(grpcConn)
	return e
}

func CreateClient(t testing.TB, storAddr s3.StorageAddress, cred s3.CredentialsV4) (*mclient.Client, *mclient.Core) {
	t.Helper()
	r := require.New(t)

	addr := strings.TrimPrefix(storAddr.Address, "http://")
	addr = strings.TrimPrefix(addr, "https://")
	mc, err := mclient.New(addr, &mclient.Options{
		Creds:  credentials.NewStaticV4(cred.AccessKeyID, cred.SecretAccessKey, ""),
		Secure: storAddr.IsSecure,
	})
	r.NoError(err, "unable to create the MinIO client for %s", addr)

	// HealthCheck probes immediately and repeats while the endpoint is offline.
	cancelHC, err := mc.HealthCheck(time.Second)
	r.NoError(err, "unable to start the MinIO health check for %s", addr)
	defer cancelHC()
	if mc.IsOffline() {
		r.Eventually(mc.IsOnline, waitShort, retryLong, "MinIO client for %s did not become ready", addr)
	}

	core, err := mclient.NewCore(addr, &mclient.Options{
		Creds:  credentials.NewStaticV4(cred.AccessKeyID, cred.SecretAccessKey, ""),
		Secure: storAddr.IsSecure,
	})
	r.NoError(err, "unable to create the MinIO core client for %s", addr)

	return mc, core
}

// DeepCopyStruct isolates configuration changes made during service startup.
func DeepCopyStruct[T any](in T) (out T, err error) {
	b, err := yaml.Marshal(in)
	if err != nil {
		return out, err
	}
	err = yaml.Unmarshal(b, &out)
	return out, err
}

func WorkerSwiftConfig(main string, storages map[string]swift.Storage) objstore.Config {
	res := objstore.Config{
		Main:     main,
		Storages: map[string]objstore.GenericStorage[*s3.Storage, *swift.Storage]{},
	}
	for name, stor := range storages {
		s := stor
		res.Storages[name] = objstore.GenericStorage[*s3.Storage, *swift.Storage]{
			Swift: &s,
			CommonConfig: objstore.CommonConfig{
				Type: dom.Swift,
			},
		}
	}
	return res
}

func WorkerS3Config(main string, storages map[string]s3.Storage) objstore.Config {
	res := objstore.Config{
		Main:     main,
		Storages: map[string]objstore.GenericStorage[*s3.Storage, *swift.Storage]{},
	}
	for name, stor := range storages {
		s := stor
		res.Storages[name] = objstore.GenericStorage[*s3.Storage, *swift.Storage]{
			S3: &s,
			CommonConfig: objstore.CommonConfig{
				Type: dom.S3,
			},
		}
	}
	return res
}

func ProxyS3Config(main string, storages map[string]s3.Storage) proxy.Storages {
	res := proxy.Storages{
		Main:     main,
		Storages: map[string]proxy.Storage{},
	}
	for name, stor := range storages {
		res.Storages[name] = proxy.Storage{
			S3: &proxy.S3Storage{Storage: stor},
			CommonConfig: objstore.CommonConfig{
				Type: dom.S3,
			},
		}
	}
	return res
}
