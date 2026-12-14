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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/config"
	"github.com/clyso/chorus/pkg/dom"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func TestStandaloneStart(t *testing.T) {
	const noProxyConf = `proxy:
  enabled: false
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
	tests := []struct {
		name             string
		src              []config.Opt
		wantDisableProxy bool
		wantStorages     int
	}{
		{
			name:         "default config",
			wantStorages: 2,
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
			r.EqualValues(5*time.Second, conf.ShutdownTimeout)
			conf.ShutdownTimeout = 500 * time.Millisecond

			ctx, cancel := context.WithCancel(context.TODO())
			defer cancel()

			done := false
			go func() {
				_ = Start(ctx, dom.AppInfo{}, conf)
				done = true
			}()

			grpcConn, err := grpc.DialContext(ctx, fmt.Sprintf("localhost:%d", conf.Api.GrpcPort),
				grpc.WithInsecure(),
				grpc.WithBackoffMaxDelay(time.Second),
				grpc.WithBlock(),
				grpc.WithTimeout(5*time.Second),
			)
			r.NoError(err)
			apiClient := pb.NewChorusClient(grpcConn)

			r.Eventually(func() bool {
				res, err := apiClient.GetStorages(ctx, &emptypb.Empty{})
				if err != nil {
					return false
				}
				return len(res.Storages) == tt.wantStorages
			}, 2*time.Second, 10*time.Millisecond, "standalone is not up")

			cancel()
			r.Eventually(func() bool {
				return done
			}, 2*time.Second, 10*time.Millisecond, "unable to shutdown standalone")
		})
	}
}
