/*
 * Copyright © 2023 Clyso GmbH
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

package standalone

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const groupedProxyUsers = `proxy:
  storage:
    storages:
      one:
        credentialAliases:
          user1: [user1, user2]
      two:
        credentialAliases:
          user1: [user1, user2]`

const (
	standaloneStartupTimeout = 5 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
	testShutdownTimeout      = 500 * time.Millisecond
	standaloneStopLimit      = 2 * time.Second
	noProxyConf              = `proxy:
  enabled: false
  auth: null
api:
  enabled: true
storage:
  storages:
    one:
      type: S3
      credentials:
        user1:
          accessKeyID: testKey1
          secretAccessKey: testSecretKey1
      provider: Other`
)

const standaloneProviderSettings = `credentialProviders:
  mounted:
    type: filesystem
    directory: /run/chorus
storage: &storage
  main: source
  storages:
    source:
      type: S3
      provider: Other
      address: http://127.0.0.1:0
      credentials:
        operator:
          accessKeyID: '${mounted:/id}'
          secretAccessKey: literal
proxy:
  enabled: true
  storage: *storage
  auth:
    useStorage: source`

type standaloneStartCase struct {
	name             string
	wantAlias        string
	src              []config.Opt
	wantDisableProxy bool
	wantStorages     int
}

func TestStandaloneStart(t *testing.T) {
	tests := []standaloneStartCase{
		{
			name:         "default config",
			wantStorages: 2,
		},
		{
			name:         "alias with an unavailable provider",
			wantAlias:    "operator",
			src:          []config.Opt{config.Reader(strings.NewReader(standaloneProviderSettings), "unavailable file")},
			wantStorages: 1,
		},
		{
			name:             "without proxy and main storage",
			src:              []config.Opt{config.Reader(strings.NewReader(noProxyConf), "test")},
			wantDisableProxy: true,
			wantStorages:     1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			conf, err := GetConfig(tt.src...)
			r.NoError(err)
			r.Equal(tt.wantDisableProxy, conf.Storage.DisableProxy)
			r.Equal(defaultShutdownTimeout, conf.ShutdownTimeout)
			conf.ShutdownTimeout = testShutdownTimeout
			address := localhost(conf.Api.GrpcPort)

			t.Log("Starting the configured services with embedded Redis")
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() {
				stopped <- Start(ctx, dom.AppInfo{}, conf)
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case err := <-stopped:
					if util.IsServerError(err) {
						t.Errorf("unable to run standalone: %v", err)
					}
				case <-time.After(standaloneStopLimit):
					t.Error("standalone did not stop in time")
				}
			})

			t.Log("Waiting for the management API to list the configured storages")
			conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			r.NoError(err)
			t.Cleanup(func() {
				r.NoError(conn.Close())
			})

			ready, stop := context.WithTimeout(ctx, standaloneStartupTimeout)
			defer stop()
			client := pb.NewChorusClient(conn)
			res, err := client.GetStorages(ready, &emptypb.Empty{}, grpc.WaitForReady(true))
			r.NoError(err)
			r.Len(res.Storages, tt.wantStorages)
			if tt.wantAlias != "" {
				r.Len(res.Storages[0].Credentials, 1)
				credential := res.Storages[0].Credentials[0]
				r.Equal(tt.wantAlias, credential.Alias)
				r.Empty(credential.AccessKey)
				r.Empty(credential.SecretKey)
			}
		})
	}
}

func TestStandaloneCredentialReferences(t *testing.T) {
	r := require.New(t)
	conf, err := GetConfig(config.Reader(strings.NewReader(standaloneProviderSettings), "standalone references"))
	r.NoError(err)
	r.NoError(conf.Validate())

	t.Log("The startup banner must not print credential references even with fake storage enabled")
	banner := printCreds(conf, true)
	r.Contains(banner, "operator")
	r.NotContains(banner, "${")
	r.NotContains(banner, "literal")

	t.Log("Checking the Proxy copy independently of the Worker storage")
	source := conf.Proxy.Storage.Storages["source"].S3
	pair := source.Credentials["operator"]
	pair.SecretAccessKey = "${missing:private}"
	source.Credentials["operator"] = pair

	r.NoError(conf.Config.Validate())
	r.ErrorIs(conf.Validate(), dom.ErrInvalidStorageConfig)
}

func TestStandaloneMatchesProxyOwnersToWorkerUsers(t *testing.T) {
	r := require.New(t)
	settings := testConfig()
	t.Cleanup(func() {
		r.NoError(settings.Close())
	})

	conf, err := GetConfig(
		config.Reader(settings, "standalone storages"),
		config.Reader(strings.NewReader(groupedProxyUsers), "two callers share one policy"),
	)
	r.NoError(err)

	t.Log("Worker needs only the account used for the replication")
	for _, storage := range conf.Storage.S3Storages() {
		delete(storage.Credentials, "user2")
	}
	r.NoError(conf.Validate())

	t.Log("The connection banner identifies both callers without exposing backend secrets")
	banner := printCreds(conf, false)
	r.Contains(banner, "user1: [testKey1|<hidden>]")
	r.Contains(banner, "user1:user2: [testKey2|<hidden>]")
	r.NotContains(banner, "testSecret")

	t.Log("An independent Worker account still needs a matching Proxy owner")
	worker := conf.Storage.GetMain().S3
	worker.Credentials["unrelated"] = worker.Credentials["user1"]
	r.ErrorContains(conf.Validate(), "do not match")
}
