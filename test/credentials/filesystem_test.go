// Copyright 2026 Clyso GmbH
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

package credentials

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/testutil"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

const (
	modeCheckTimeout = 5 * time.Second
	fileProvider     = "files"
	accessFile       = "access"
	accountFile      = "account"
	fileAccess       = "${files:/access}"
	fileSecret       = `${files:/account:signing.current\.key}`
	fileAccessID     = "file-owner"
	fileSigningKey   = "file-owner-signing-key"
	dynamicUser      = "external"
	dynamicAccessID  = "redis-alias"
	dynamicIDFile    = "dynamic"
	dynamicAccess    = "${files:dynamic}"
	dynamicEscaped   = `\${literal:key}`
	dynamicSecret    = "${literal:key}"
	dynamicMaster    = "test-master-password"
	dynamicInterval  = 100 * time.Millisecond
)

type accountSecret struct {
	Signing signingKeys `json:"signing"`
}

func fileSettings(t *testing.T, directory string) migrationSettings {
	t.Helper()
	providers := credentials.Providers{
		fileProvider: {
			Type:      credentials.Filesystem,
			Directory: directory,
			CacheTTL:  new(time.Duration),
		},
	}
	return newMigration(t, providers, s3.CredentialsV4{
		AccessKeyID:     fileAccess,
		SecretAccessKey: fileSecret,
	})
}

func writeFilePair(t *testing.T, directory string, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)
	secret := accountSecret{
		Signing: signingKeys{Current: pair.SecretAccessKey},
	}
	data, err := json.Marshal(secret)
	r.NoError(err)

	r.NoError(os.WriteFile(filepath.Join(directory, accessFile), []byte(pair.AccessKeyID), secretFileMode))
	r.NoError(os.WriteFile(filepath.Join(directory, accountFile), data, secretFileMode))
}

func TestFilesystemCredentials(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	settings := fileSettings(t, directory)

	t.Log("Starting Worker and Proxy before either file exists")
	deployment := app.SetupChorus(t, settings.worker, settings.proxy)
	pair := s3.CredentialsV4{
		AccessKeyID:     fileAccessID,
		SecretAccessKey: fileSigningKey,
	}
	client := signedProxy(t, deployment, pair)
	_, err := client.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)
	_, err = deployment.PolicyClient.AvailableBuckets(ctx, &pb.AvailableBucketsRequest{
		User:        ownerAlias,
		FromStorage: sourceStorage,
		ToStorage:   followerStorage,
	})
	r.Equal(codes.Unavailable, status.Code(err))

	t.Log("Supplying a raw ID and a nested signing key without restarting either service")
	writeFilePair(t, directory, pair)
	settings.requireInitialCopy(t, deployment, client)

	t.Log("Rotating the secret with a stable ID denies the old signature")
	pair.SecretAccessKey = "replacement-signing-key"
	writeFilePair(t, directory, pair)
	_, err = client.ListBuckets(ctx)
	r.Equal(http.StatusForbidden, minio.ToErrorResponse(err).StatusCode)
	rotated := signedProxy(t, deployment, pair)
	_, err = rotated.ListBuckets(ctx)
	r.NoError(err)

	t.Log("Removing the signing file also blocks a request made with a warmed client")
	r.NoError(os.Remove(filepath.Join(directory, accountFile)))
	_, err = rotated.ListBuckets(ctx)
	r.Equal(http.StatusServiceUnavailable, minio.ToErrorResponse(err).StatusCode)

	t.Log("Replacing both files restores access only to the new ID")
	pair.AccessKeyID = "replacement-id"
	writeFilePair(t, directory, pair)
	_, err = rotated.ListBuckets(ctx)
	r.Equal(http.StatusForbidden, minio.ToErrorResponse(err).StatusCode)
	_, err = signedProxy(t, deployment, pair).ListBuckets(ctx)
	r.NoError(err)
}

func TestFilesystemCredentialsFromRedis(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	settings := fileSettings(t, directory)
	dynamic := objstore.DynamicCredentialsConfig{
		Enabled:        true,
		MasterPassword: dynamicMaster,
		PollInterval:   dynamicInterval,
	}
	settings.worker.Storage.DynamicCredentials = dynamic
	settings.proxy.Storage.DynamicCredentials = dynamic

	t.Log("Adding references through the management API while the files are absent")
	deployment := app.SetupChorus(t, settings.worker, settings.proxy)
	request := &pb.SetUserCredentialsRequest{
		Storage: sourceStorage,
		User:    dynamicUser,
		S3Cred: &pb.S3Credential{
			AccessKey: "${unknown:private-data}",
			SecretKey: dynamicEscaped,
		},
	}
	_, err := deployment.ChorusClient.SetUserCredentials(ctx, request)
	r.Equal(codes.InvalidArgument, status.Code(err))
	r.NotContains(err.Error(), "private-data")

	request.S3Cred.AccessKey = dynamicAccess
	_, err = deployment.ChorusClient.SetUserCredentials(ctx, request)
	r.NoError(err)
	storages, err := deployment.ChorusClient.GetStorages(ctx, &emptypb.Empty{})
	r.NoError(err)
	r.Contains(storages.String(), dynamicUser)
	r.NotContains(storages.String(), dynamicAccess)
	r.NotContains(storages.String(), dynamicSecret)

	t.Log("Resolving the Redis reference and unescaping the second field exactly once")
	idPath := filepath.Join(directory, dynamicIDFile)
	r.NoError(os.WriteFile(idPath, []byte(dynamicAccessID), secretFileMode))
	pair := s3.CredentialsV4{
		AccessKeyID:     dynamicAccessID,
		SecretAccessKey: dynamicSecret,
	}
	client := signedProxy(t, deployment, pair)
	r.Eventually(func() bool {
		_, err := client.ListBuckets(ctx)
		return err == nil
	}, deployment.WaitShort, deployment.RetryShort)

	t.Log("Restarting both services after replacing the file without changing Redis")
	deployment.StopServices()
	pair.AccessKeyID = "after-restart"
	r.NoError(os.WriteFile(idPath, []byte(pair.AccessKeyID), secretFileMode))
	restarted := app.SetupChorusWithRedis(t, deployment.RedisAddr, settings.worker, settings.proxy)
	_, err = signedProxy(t, restarted, pair).ListBuckets(ctx)
	r.NoError(err)
}

func TestFilesystemCredentialsProxyRestart(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	settings := fileSettings(t, t.TempDir())
	address := testutil.SetupRedisAddr(t)
	wc := settings.worker
	wc.Redis.Addresses = []string{address}
	wc.Api.Enabled = false
	pc := settings.proxy
	pc.Redis.Addresses = []string{address}
	pc.Port = 0

	t.Log("Leaving only a referenced alias for the owner of the saved bucket replication")
	delete(wc.Storage.Storages[followerStorage].S3.Credentials, ownerAlias)
	redisClient := util.NewRedis(wc.Redis, wc.Redis.ConfigDB)
	t.Cleanup(func() {
		r.NoError(redisClient.Close())
	})
	r.NoError(policy.CheckSchemaCompatibility(ctx, "test", redisClient))
	policies, err := policy.NewService(ctx, redisClient, &tasks.QueueServiceMock{}, "", true, nil)
	r.NoError(err)
	id := entity.NewBucketReplicationPolicy(ownerAlias, sourceStorage, copyBucket, followerStorage, copyBucket)
	_, err = policies.AddBucketReplicationPolicy(ctx, id, entity.ReplicationOptions{})
	r.NoError(err)

	t.Run("Worker", func(t *testing.T) {
		r := require.New(t)
		start, cancel := context.WithTimeout(t.Context(), modeCheckTimeout)
		defer cancel()

		t.Log("The saved Worker-only mode must block a restart with proxy support")
		err := worker.Start(start, dom.AppInfo{App: "worker"}, wc)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "storage.disableProxy")
		r.ErrorContains(err, copyBucket)
	})

	t.Run("Proxy", func(t *testing.T) {
		r := require.New(t)
		start, cancel := context.WithTimeout(t.Context(), modeCheckTimeout)
		defer cancel()

		t.Log("An independently started Proxy must observe the same restriction")
		err := proxy.Start(start, dom.AppInfo{App: "proxy"}, pc)
		r.ErrorIs(err, dom.ErrInvalidStorageConfig)
		r.ErrorContains(err, "storage.disableProxy")
		r.ErrorContains(err, copyBucket)
	})
}
