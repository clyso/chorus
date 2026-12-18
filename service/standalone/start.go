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
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/alicebob/miniredis/v2"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/util"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
)

const (
	//nolint:staticcheck //character used to set terminal color
	connectInfo = `[92m_________ .__
\_   ___ \|  |__   ___________ __ __  ______
/    \  \/|  |  \ /  _ \_  __ \  |  \/  ___/
\     \___|   Y  (  <_> )  | \/  |  /\___ \
 \______  /___|  /\____/|__|  |____//____  >
        \/     \/                        \/[0m


%s

S3 Proxy URL: 	%s
S3 Proxy Credentials (AccessKey|SecretKey):
%s

GRPC mgmt API:	%s
HTTP mgmt API:	%s
Redis URL:	%s

Storage list:
%s
`
)

func Start(ctx context.Context, app dom.AppInfo, conf *Config) error {
	// detect fake s3 storages in config
	fake := map[string]int{}
	for name, storage := range conf.Storage.Storages {
		if storage.Type != dom.S3 {
			// only fake s3 storages supported
			continue
		}
		var err error
		isFake := false
		fakePort := 0
		if storage.S3.Address == "" {
			_, fakePort, err = getRandomPort()
			if err != nil {
				return fmt.Errorf("%w: unable to get random port", err)
			}
			isFake = true
		} else if strings.HasPrefix(storage.S3.Address, ":") {
			fakePort, err = strconv.Atoi(strings.TrimPrefix(storage.S3.Address, ":"))
			if err != nil {
				return fmt.Errorf("%w: unable to parse storage address %s", err, storage.S3.Address)
			}
			isFake = true
		}
		if isFake {
			fake[name] = fakePort
			conf.Storage.Storages[name].S3.IsSecure = false
			conf.Storage.Storages[name].S3.Address = httpLocalhost(fakePort)
			if conf.Proxy.Enabled {
				conf.Proxy.Storage.Storages[name].S3.IsSecure = false
				conf.Proxy.Storage.Storages[name].S3.Address = httpLocalhost(fakePort)
			}
		}
	}

	// validate config
	if err := conf.Validate(); err != nil {
		return err
	}
	features.Set(conf.Features)
	logger := log.GetLogger(conf.Log, app.App, app.AppID)
	logger.Info().
		Str("version", app.Version).
		Str("commit", app.Commit).
		Msg("app starting...")

	embededRedis := false
	if len(conf.Config.Redis.Addresses) == 0 {
		embededRedis = true
		// start embedded redis:
		redisSvc, err := miniredis.Run()
		if err != nil {
			return fmt.Errorf("%w: unable to start redis", err)
		}
		// Closed only after g.Wait(), services still send redis
		// commands while shutting down, and a dead server makes those dials retry.
		defer redisSvc.Close()
		conf.Config.Redis.Addresses = []string{redisSvc.Addr()}
	}

	if embededRedis && len(fake) > 0 {
		// enable dynamic creds without encryption for fake redis + s3 setup
		conf.Storage.DynamicCredentials.Enabled = true
		conf.Storage.DynamicCredentials.DisableEncryption = true
		conf.Storage.DynamicCredentials.PollInterval = time.Second * 3
		conf.Proxy.Storage.DynamicCredentials.Enabled = true
		conf.Proxy.Storage.DynamicCredentials.DisableEncryption = true
		conf.Proxy.Storage.DynamicCredentials.PollInterval = time.Second * 3
	}

	// start fake s3 storages
	lifetime := ctx
	g, ctx := errgroup.WithContext(ctx)
	for _, fakePort := range fake {
		port := fakePort
		g.Go(func() error {
			return serveFakeS3(ctx, port)
		})
	}

	proxyURL := "\u001B[91m<disabled in config>\u001B[0m"
	var proxyCredentials string
	if conf.Proxy.Enabled {
		proxyURL = httpLocalhost(conf.Proxy.Port)
		if auth := conf.Proxy.Auth; auth != nil {
			_, useFakeStorageCreds := fake[auth.UseStorage]
			proxyCredentials = printCreds(conf, useFakeStorageCreds)
		}
	}

	// Validation and process-wide initialization above cover both services.
	// Keep the shared settings read-only once either service is running.
	g.Go(func() error {
		return worker.Serve(ctx, app, &conf.Config, logger)
	})

	if conf.Proxy.Enabled {
		proxyConf := conf.proxyConfig()
		g.Go(func() error {
			return proxy.Serve(ctx, app, &proxyConf, logger)
		})
	}

	uiURL := ""
	uiServer, err := serveUI(ctx, conf.UIPort)
	if err == nil {
		// start UI
		g.Go(func() error {
			return uiServer()
		})
		uiURL = fmt.Sprintf("Mgmt UI URL:	%s", httpLocalhost(conf.UIPort))
	} else if !errors.Is(err, dom.ErrNotFound) {
		return err
	}

	redisURL := conf.Redis.GetAddresses()[0]
	if embededRedis {
		redisURL += "  \u001B[33m(embedded)\u001B[0m"
	}
	fmt.Printf(connectInfo,
		uiURL,
		proxyURL,
		proxyCredentials,
		localhost(conf.Api.GrpcPort),
		httpLocalhost(conf.Api.HttpPort),
		redisURL,
		printStorages(fake, conf.Storage),
	)

	if err := g.Wait(); !util.IsShutdown(lifetime, err) {
		return err
	}
	return nil
}

func httpLocalhost(port int) string {
	return fmt.Sprintf("http://127.0.0.1:%d", port)
}

func localhost(port int) string {
	return fmt.Sprintf("127.0.0.1:%d", port)
}

func printCreds(conf *Config, printSecrets bool) string {
	auth := conf.Proxy.Auth
	storage := conf.Proxy.Storage.GetMain().S3
	pairs := auth.Custom
	if name := auth.UseStorage; name != "" {
		storage = conf.Proxy.Storage.Storages[name].S3
		if storage != nil {
			pairs = storage.Credentials
		}
	}
	if storage == nil || len(pairs) == 0 {
		return "<no credentials provided in config>"
	}

	res := make([]string, 0, len(pairs))
	for _, pair := range storage.DisplayCredentials(pairs) {
		id := pair.AccessKey
		if id == "" {
			id = "<hidden>"
		}

		secret := "<hidden>"
		if printSecrets && pair.SecretKey != "" {
			secret = pair.SecretKey
		}
		res = append(res, fmt.Sprintf(" - %s: [%s|%s]", pair.Alias, id, secret))
	}

	slices.Sort(res)
	return strings.Join(res, "\n")
}

func printStorages(fake map[string]int, conf objstore.Config) string {
	if len(conf.Storages) == 0 {
		return "<no storages provided in config>"
	}
	res := make([]string, 0, len(conf.Storages))
	for name, stor := range conf.S3Storages() {
		f := ""
		if _, ok := fake[name]; ok {
			f = "[\u001B[33mFAKE\u001B[0m] "
		}
		m := ""
		if name == conf.Main {
			m = " < \u001B[94mMAIN\u001B[0m"
		}
		res = append(res, fmt.Sprintf(" - %s%s: %s [S3]%s", f, name, stor.Address, m))
	}
	for name, stor := range conf.SwiftStorages() {
		m := ""
		if name == conf.Main {
			m = " < \u001B[94mMAIN\u001B[0m"
		}
		res = append(res, fmt.Sprintf(" - %s: %s [SWIFT]%s", name, stor.AuthURL, m))
	}
	return strings.Join(res, "\n")
}

func getRandomPort() (string, int, error) {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return "", 0, err
	}
	addr := l.Addr().String()
	addrs := strings.Split(addr, ":")
	err = l.Close()
	if err != nil {
		return "", 0, err
	}

	port, err := strconv.Atoi(addrs[len(addrs)-1])
	if err != nil {
		return "", 0, err
	}
	return addr, port, nil
}
