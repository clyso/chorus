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
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	aws_credentials "github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/endpoints"
	"github.com/aws/aws-sdk-go/aws/session"
	aws_s3 "github.com/aws/aws-sdk-go/service/s3"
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
	"github.com/clyso/chorus/pkg/swift"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/proxy/router"
	"github.com/clyso/chorus/service/worker"
)

// SetupEmbedded creates the same three storage bindings for Worker and Proxy.
const (
	EmbeddedMain           = "main"
	EmbeddedFirstFollower  = "f1"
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
	ProxyAwsClient *aws_s3.S3
	MpMainClient   *mclient.Core
	MpF1Client     *mclient.Core
	MpF2Client     *mclient.Core
	MpProxyClient  *mclient.Core

	TaskClient *asynq.Client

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
		EmbeddedFirstFollower,
		embeddedSecondFollower,
	} {
		_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{
			Id: &pb.ReplicationID{
				User:        user,
				FromStorage: EmbeddedMain,
				ToStorage:   follower,
			},
		})
		r.NoError(err, "unable to create replication to %s", follower)
	}
}

// NewFakeS3Storage starts an in-memory S3 endpoint with a distinct key pair per user.
func NewFakeS3Storage(t testing.TB, users ...string) s3.Storage {
	t.Helper()

	backend := gofakes3.New(s3mem.New())
	server := httptest.NewServer(backend.Server())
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

func SetupEmbedded(t testing.TB, workerConf *worker.Config, proxyConf *proxy.Config) EmbeddedEnv {
	t.Helper()
	r := require.New(t)

	e := EmbeddedEnv{
		WaitShort:  waitShort,
		RetryShort: retryShort,
		WaitLong:   waitLong,
		RetryLong:  retryLong,
	}

	workerConf.Worker = &WorkerRetryConf

	redisAddr := testutil.SetupRedisAddr(t)
	proxyConf.Redis.Addresses = []string{redisAddr}
	workerConf.Redis.Addresses = []string{redisAddr}

	e.TaskClient = asynq.NewClient(util.NewRedisAsynq(workerConf.Redis, workerConf.Redis.QueueDB))
	t.Cleanup(func() { r.NoError(e.TaskClient.Close(), "unable to close the task client") })

	main := NewFakeS3Storage(t, user)
	first := NewFakeS3Storage(t, user)
	second := NewFakeS3Storage(t, user)

	storages := map[string]s3.Storage{
		EmbeddedMain:           main,
		EmbeddedFirstFollower:  first,
		embeddedSecondFollower: second,
	}

	proxyDC := proxyConf.Storage.DynamicCredentials
	proxyConf.Storage = ProxyS3Config(EmbeddedMain, storages)
	proxyConf.Storage.DynamicCredentials = proxyDC
	proxyConf.Auth.UseStorage = EmbeddedMain

	workerDC := workerConf.Storage.DynamicCredentials
	workerConf.Storage = WorkerS3Config(EmbeddedMain, storages)
	workerConf.Storage.DynamicCredentials = workerDC

	e.MainClient, e.MpMainClient = CreateClient(t, main.StorageAddress, main.Credentials[user])
	e.F1Client, e.MpF1Client = CreateClient(t, first.StorageAddress, first.Credentials[user])
	e.F2Client, e.MpF2Client = CreateClient(t, second.StorageAddress, second.Credentials[user])

	var ports ServicePorts
	proxyConf.Port, proxyConf.Address = ports.Reserve(t, 0)
	workerConf.Api.Enabled = true

	var grpcAddr string
	workerConf.Api.GrpcPort, grpcAddr = ports.Reserve(t, 0)
	workerConf.Api.HttpPort, e.UrlHttpApi = ports.Reserve(t, 0)
	e.UrlHttpApi = httpEndpoint(e.UrlHttpApi)

	// Callers inspect these settings while the services normalize their own copies.
	proxyConfCopy, err := DeepCopyStruct(proxyConf)
	r.NoError(err, "unable to copy Proxy settings")

	workerConfCopy, err := DeepCopyStruct(workerConf)
	r.NoError(err, "unable to copy Worker settings")

	ports.Release(t)
	ctx, _ := startChorusServices(t, workerConfCopy, proxyConfCopy)

	proxyAddress := s3.StorageAddress{Address: proxyConf.Address}
	e.ProxyClient, e.MpProxyClient = CreateClient(t, proxyAddress, main.Credentials[user])
	e.ProxyAwsClient = newAWSClient(t, proxyAddress, main.Credentials[user])

	grpcConn := connectGRPC(t, ctx, grpcAddr)
	e.PolicyClient = pb.NewPolicyClient(grpcConn)
	e.ChorusClient = pb.NewChorusClient(grpcConn)
	e.DiffClient = pb.NewDiffClient(grpcConn)
	return e
}

func CreateClient(t testing.TB, storAddr s3.StorageAddress, cred s3.CredentialsV4) (*mclient.Client, *mclient.Core) {
	t.Helper()
	addr := strings.TrimPrefix(storAddr.Address, "http://")
	addr = strings.TrimPrefix(addr, "https://")
	mc, err := mclient.New(addr, &mclient.Options{
		Creds:  credentials.NewStaticV4(cred.AccessKeyID, cred.SecretAccessKey, ""),
		Secure: storAddr.IsSecure,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancelHC, err := mc.HealthCheck(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelHC()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = mc.BucketExists(ctx, "probeBucketName")
	ready := !mc.IsOffline()
	for i := 0; !ready && i < 30; i++ {
		time.Sleep(100 * time.Millisecond)
		ready = !mc.IsOffline()
	}
	if !ready {
		t.Fatal("client " + addr + " is not ready")
	}

	core, err := mclient.NewCore(addr, &mclient.Options{
		Creds:  credentials.NewStaticV4(cred.AccessKeyID, cred.SecretAccessKey, ""),
		Secure: storAddr.IsSecure,
	})
	if err != nil {
		t.Fatal(err)
	}

	return mc, core
}

// The migration switch tests still use the AWS multipart request types.
func newAWSClient(t testing.TB, conf s3.StorageAddress, pair s3.CredentialsV4) *aws_s3.S3 {
	t.Helper()
	r := require.New(t)

	cred := aws_credentials.NewStaticCredentials(pair.AccessKeyID, pair.SecretAccessKey, "")
	endpoint := url.URL{
		Scheme: "http",
		Host:   conf.Address,
	}
	if conf.IsSecure {
		endpoint.Scheme = "https"
	}

	awsConfig := aws.NewConfig().
		WithMaxRetries(3).
		WithCredentials(cred).
		WithHTTPClient(&http.Client{Timeout: conf.HttpTimeout}).
		WithS3ForcePathStyle(true).
		WithDisableSSL(!conf.IsSecure).
		WithEndpoint(endpoint.String()).
		WithRegion("us-east-1").
		WithS3UsEast1RegionalEndpoint(endpoints.RegionalS3UsEast1Endpoint)

	ses, err := session.NewSession(awsConfig)
	r.NoError(err, "unable to create the multipart test client")
	return aws_s3.New(ses)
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
		Storages: map[string]objstore.GenericStorage[*s3.Storage, *router.SwiftStorage]{},
	}
	for name, stor := range storages {
		s := stor
		res.Storages[name] = objstore.GenericStorage[*s3.Storage, *router.SwiftStorage]{
			S3: &s,
			CommonConfig: objstore.CommonConfig{
				Type: dom.S3,
			},
		}
	}
	return res
}
