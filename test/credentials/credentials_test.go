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
	"io"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
	miniocreds "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/credentials"
	"github.com/clyso/chorus/pkg/s3"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

const (
	sourceStorage   = "main"
	followerStorage = "backup"
	ownerAlias      = "owner"
	copyBucket      = "credential-migration"
	copyObject      = "accounts/report"
	copyContents    = "stored before the migration"
	secretFileMode  = 0o600
)

type signingKeys struct {
	Current string `json:"current.key"`
}

type migrationSettings struct {
	worker   *worker.Config
	proxy    *proxy.Config
	follower *minio.Client
}

// The signed request must pass Proxy authentication. The Worker then reads
// the source again with its own provider instance during initial migration.
func newMigration(t *testing.T, providers credentials.Providers, sourcePair s3.CredentialsV4) migrationSettings {
	t.Helper()
	r := require.New(t)
	source := app.NewFakeS3Storage(t)
	source.Credentials[ownerAlias] = sourcePair
	follower := app.NewFakeS3Storage(t, ownerAlias)
	storages := map[string]s3.Storage{
		sourceStorage:   source,
		followerStorage: follower,
	}

	wc, err := worker.GetConfig()
	r.NoError(err)
	wc.Features.ACL = false
	wc.Features.Tagging = false
	wc.Metrics.Port = 0
	wc.Api.HttpPort = 0
	wc.Log.Level = "warn"
	wc.CredentialProviders = providers
	wc.Storage = app.WorkerS3Config(sourceStorage, storages)

	pc, err := proxy.GetConfig()
	r.NoError(err)
	pc.Features.ACL = false
	pc.Features.Tagging = false
	pc.Metrics.Port = 0
	pc.Log.Level = "warn"
	pc.CredentialProviders = providers
	pc.Storage = app.ProxyS3Config(sourceStorage, storages)
	pc.Auth.UseStorage = sourceStorage

	client, _ := app.CreateClient(t, follower.StorageAddress, follower.Credentials[ownerAlias])
	return migrationSettings{
		worker:   wc,
		proxy:    pc,
		follower: client,
	}
}

// Use one SDK attempt to observe access revocation and unavailable secrets
// immediately, even when the response is a retryable HTTP 503.
func signedProxy(t *testing.T, deployment app.Chorus, pair s3.CredentialsV4) *minio.Client {
	t.Helper()
	r := require.New(t)
	client, err := minio.New(deployment.ProxyAddr, &minio.Options{
		Creds:      miniocreds.NewStaticV4(pair.AccessKeyID, pair.SecretAccessKey, ""),
		MaxRetries: 1,
		Region:     "us-east-1",
	})
	r.NoError(err)
	return client
}

func (settings migrationSettings) requireInitialCopy(t *testing.T, deployment app.Chorus, client *minio.Client) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()

	t.Log("Uploading a source object through the signed Proxy before enabling replication")
	r.NoError(client.MakeBucket(ctx, copyBucket, minio.MakeBucketOptions{}))
	_, err := client.PutObject(ctx, copyBucket, copyObject, strings.NewReader(copyContents), int64(len(copyContents)), minio.PutObjectOptions{})
	r.NoError(err)
	exists, err := settings.follower.BucketExists(ctx, copyBucket)
	r.NoError(err)
	r.False(exists)

	t.Log("Waiting for the Worker to migrate the bucket from its initial listing")
	id := &pb.ReplicationID{
		User:        ownerAlias,
		FromStorage: sourceStorage,
		ToStorage:   followerStorage,
		FromBucket:  new(copyBucket),
		ToBucket:    new(copyBucket),
	}
	_, err = deployment.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		replication, err := deployment.PolicyClient.GetReplication(ctx, id)
		return err == nil && replication.IsInitDone
	}, deployment.WaitLong, deployment.RetryLong)

	t.Log("Reading the migrated bytes directly from the independent follower")
	object, err := settings.follower.GetObject(ctx, copyBucket, copyObject, minio.GetObjectOptions{})
	r.NoError(err)
	data, readErr := io.ReadAll(object)
	r.NoError(object.Close())
	r.NoError(readErr)
	r.Equal(copyContents, string(data))
}
