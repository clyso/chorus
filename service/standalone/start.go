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
	"strconv"
	"strings"
	"time"

	"github.com/alicebob/miniredis/v2"
	"golang.org/x/sync/errgroup"
	"gopkg.in/yaml.v3"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
)

const (
	demoPollInterval = 3 * time.Second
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

// Each service validates and normalizes its own settings. Complete both copies
// before starting either service so their maps and pointers cannot be shared.
func (c *Config) serviceConfigs() (*worker.Config, *proxy.Config, error) {
	workerConfig, err := copyServiceConfig(c.Config)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to copy Worker settings: %w", err)
	}
	if err := workerConfig.Validate(); err != nil {
		return nil, nil, fmt.Errorf("invalid Worker settings: %w", err)
	}

	if !c.Proxy.Enabled {
		return workerConfig, nil, nil
	}

	proxyConfig, err := copyServiceConfig(proxy.Config{
		Common:              c.Common,
		CredentialProviders: c.CredentialProviders,
		Auth:                c.Proxy.Auth,
		Port:                c.Proxy.Port,
		Address:             c.Proxy.Address,
		Storage:             c.Proxy.Storage,
		Cors:                c.Proxy.Cors,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("unable to copy Proxy settings: %w", err)
	}

	if err := proxyConfig.Validate(); err != nil {
		return nil, nil, fmt.Errorf("invalid Proxy settings: %w", err)
	}

	return workerConfig, proxyConfig, nil
}

func copyServiceConfig[T worker.Config | proxy.Config](in T) (*T, error) {
	raw, err := yaml.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("unable to encode service configuration: %w", err)
	}

	var out T
	if err := yaml.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("unable to decode service configuration: %w", err)
	}
	return &out, nil
}

func (c *Config) startEmbeddedRedis(hasFakeS3 bool) (*miniredis.Miniredis, error) {
	redisSvc, err := miniredis.Run()
	if err != nil {
		return nil, fmt.Errorf("unable to start embedded Redis: %w", err)
	}
	c.Redis.Addresses = []string{redisSvc.Addr()}

	// Only the bundled demo needs the plaintext Redis overlay. Applying it
	// to a named provider could change encryption and write permissions.
	if hasFakeS3 && len(c.CredentialProviders) == 0 {
		c.Storage.DynamicCredentials = objstore.DynamicCredentialsConfig{
			Enabled:           true,
			DisableEncryption: true,
			PollInterval:      demoPollInterval,
		}
		c.Proxy.Storage.DynamicCredentials = c.Storage.DynamicCredentials
	}

	return redisSvc, nil
}

func Start(ctx context.Context, app dom.AppInfo, conf *Config) error {
	// detect fake s3 storages in config
	fake := map[string]int{}
	for name, storage := range conf.Storage.Storages {
		if storage.Type != dom.S3 || storage.S3 == nil {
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
			storage.S3.IsSecure = false
			storage.S3.Address = httpLocalhost(fakePort)

			if target := conf.Proxy.Storage.Storages[name].S3; conf.Proxy.Enabled && target != nil {
				target.IsSecure = false
				target.Address = storage.S3.Address
			}
		}
	}

	// validate config
	if err := conf.Validate(); err != nil {
		return err
	}
	features.Set(conf.Features)
	logger := log.GetLogger(conf.Log, "", "")
	logger.Info().
		Str("version", app.Version).
		Str("commit", app.Commit).
		Msg("app starting...")

	embeddedRedis := len(conf.Config.Redis.Addresses) == 0
	if embeddedRedis {
		redisSvc, err := conf.startEmbeddedRedis(len(fake) > 0)
		if err != nil {
			return err
		}
		// Shutdown still needs Redis until both services have stopped.
		defer redisSvc.Close()
	}

	workerConf, proxyConf, err := conf.serviceConfigs()
	if err != nil {
		return err
	}

	// start fake s3 storages
	g, ctx := errgroup.WithContext(ctx)
	for _, fakePort := range fake {
		port := fakePort
		g.Go(func() error {
			return serveFakeS3(ctx, port)
		})
	}

	g.Go(func() error {
		return worker.Serve(ctx, app, workerConf, logger)
	})

	proxyURL := "\u001B[91m<disabled in config>\u001B[0m"
	if proxyConf != nil {
		proxyURL = httpLocalhost(proxyConf.Port)
		g.Go(func() error {
			return proxy.Serve(ctx, app, proxyConf, logger)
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

	var useFakeStorageCreds bool
	if proxyConf != nil && proxyConf.Auth != nil {
		_, useFakeStorageCreds = fake[proxyConf.Auth.UseStorage]
	}

	redisURL := conf.Redis.GetAddresses()[0]
	if embeddedRedis {
		redisURL += "  \u001B[33m(embedded)\u001B[0m"
	}
	fmt.Printf(connectInfo,
		uiURL,
		proxyURL,
		printCreds(conf, useFakeStorageCreds),
		localhost(conf.Api.GrpcPort),
		httpLocalhost(conf.Api.HttpPort),
		redisURL,
		printStorages(fake, conf.Storage),
	)

	return g.Wait()
}

func httpLocalhost(port int) string {
	return fmt.Sprintf("http://127.0.0.1:%d", port)
}

func localhost(port int) string {
	return fmt.Sprintf("127.0.0.1:%d", port)
}

func printCreds(conf *Config, printSecrets bool) string {
	if !conf.Proxy.Enabled || conf.Proxy.Auth == nil {
		return ""
	}

	var creds map[string]s3.CredentialsV4
	if conf.Proxy.Auth.UseStorage != "" {
		if storage, ok := conf.Proxy.Storage.S3Storages()[conf.Proxy.Auth.UseStorage]; ok {
			creds = storage.Credentials
		}
	} else {
		creds = conf.Proxy.Auth.Custom
	}

	if len(creds) == 0 {
		return "<no credentials provided in config>"
	}
	res := make([]string, 0, len(creds))
	for s, v4 := range creds {
		secret := "<hidden>"
		if printSecrets {
			secret = v4.SecretAccessKey
		}
		res = append(res, fmt.Sprintf(" - %s: [%s|%s]", s, v4.AccessKeyID, secret))
	}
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
