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

package credentials_test

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/hibiken/asynq"
	vaultapi "github.com/openbao/openbao/api/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/proxy"
	"github.com/clyso/chorus/service/proxy/auth"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
	"github.com/clyso/chorus/test/env"
)

const (
	vaultData          = "data"
	vaultMetadata      = "metadata"
	vaultAPIVersion    = "/v1"
	vaultSingleSegment = "+" // Vault ACL wildcard for exactly one path segment.
	vaultList          = "LIST"
)

type credentialEnvironment struct {
	vault  *env.VaultAccessConfig
	admin  *vaultapi.Client
	caFile string
	src    backend
	dst    backend
}

type credentialDeployment struct {
	*credentialEnvironment
	sourceRequests      *s3Monitor
	destinationRequests *s3Monitor
	sourceProvider      string
	destinationProvider string

	prefix      string
	pathPrefix  string
	sourcePath  vaultDirectory
	destPath    vaultDirectory
	siblingPath vaultDirectory

	workerToken vaultIdentity
	proxyToken  vaultIdentity
	operator    vaultIdentity

	chorus     app.Chorus
	workerConf *worker.Config
	inspector  *asynq.Inspector
}

// The provider uses paths relative to its mount. ACLs also name the KV v2 endpoint.
type vaultDirectory struct {
	objstore.VaultStoragePath
}

func (d *credentialDeployment) directory(kind dom.StorageType, name string) vaultDirectory {
	return vaultDirectory{
		VaultStoragePath: objstore.VaultStoragePath{
			Prefix:      d.pathPrefix,
			StorageType: kind,
			StorageName: name,
		},
	}
}

func (dir vaultDirectory) data(t *testing.T, alias string) string {
	t.Helper()
	r := require.New(t)

	key, err := dir.Credential(alias)
	r.NoError(err)
	return path.Join(env.CVaultMount, vaultData, key.String())
}

func (dir vaultDirectory) metadata() string {
	return path.Join(env.CVaultMount, vaultMetadata, dir.String())
}

func (dir vaultDirectory) allAliases() string {
	return path.Join(env.CVaultMount, vaultData, dir.String(), vaultSingleSegment)
}

func (dir vaultDirectory) grantList(policy *env.VaultPolicy) {
	// Vault authorizes a directory LIST with a trailing slash.
	location := url.URL{Path: dir.metadata()}
	policy.Grant(location.JoinPath("/").Path, "list")
}

type vaultIdentity struct {
	client *vaultapi.Client
	file   string
}

func (e *credentialEnvironment) issueToken(t *testing.T, policy env.VaultPolicy) vaultIdentity {
	t.Helper()
	r := require.New(t)

	value, err := policy.CreateToken(t.Context(), e.admin)
	r.NoError(err)

	client, err := e.vault.Client(value)
	r.NoError(err)

	return vaultIdentity{client: client}
}

// Only Worker and Proxy consume token files. The operator uses its SDK client.
func (identity *vaultIdentity) tokenFile(t *testing.T) string {
	t.Helper()
	r := require.New(t)

	if identity.file != "" {
		return identity.file
	}

	identity.file = filepath.Join(t.TempDir(), "token")
	token := identity.client.Token()
	r.NoError(os.WriteFile(identity.file, []byte(token+"\n"), privateFileMode))
	return identity.file
}

func (e *credentialEnvironment) newDeployment(t *testing.T, prefix, sourceProvider, destinationProvider string) *credentialDeployment {
	t.Helper()

	deployment := e.newVaultAccess(t, prefix, sourceProvider, destinationProvider)
	deployment.sourceRequests = newS3Monitor(t, e.src.address)
	deployment.destinationRequests = newS3Monitor(t, e.dst.address)
	return deployment
}

// Policy checks exercise the two service identities directly, without running Chorus or S3 monitors.
func (e *credentialEnvironment) newVaultAccess(t *testing.T, prefix, sourceProvider, destinationProvider string) *credentialDeployment {
	t.Helper()
	r := require.New(t)

	deployment := &credentialDeployment{
		credentialEnvironment: e,

		sourceProvider:      sourceProvider,
		destinationProvider: destinationProvider,
		prefix:              prefix,
		pathPrefix:          path.Join("credentials", prefix),
	}

	deployment.sourcePath = deployment.directory(dom.S3, source)
	deployment.destPath = deployment.directory(dom.S3, destination)
	deployment.siblingPath = deployment.directory(dom.S3, "sibling")

	// The operator seeds and revokes keys. Only a writable Worker may rotate them.
	workerPolicy := env.VaultPolicy{Name: prefix + "-worker"}
	proxyPolicy := env.VaultPolicy{Name: prefix + "-proxy"}
	operatorPolicy := env.VaultPolicy{Name: prefix + "-operator"}

	directories := []vaultDirectory{deployment.sourcePath}
	if destinationProvider == readVaultProvider {
		directories = append(directories, deployment.destPath)
	}

	for _, dir := range directories {
		dir.grantList(&proxyPolicy)
		proxyPolicy.Grant(dir.allAliases(), "read")
		operatorPolicy.Grant(dir.allAliases(), "create", "read", "update", "delete")

		dir.grantList(&workerPolicy)
		if dir == deployment.sourcePath && sourceProvider == writeVaultProvider {
			workerPolicy.Grant(dir.allAliases(), "create", "read", "update")
			operatorPolicy.Grant(path.Join(dir.metadata(), observerAlias), "create", "update")
		} else {
			workerPolicy.Grant(dir.allAliases(), "read")
		}
	}
	operatorPolicy.Grant(deployment.siblingPath.allAliases(), "create", "read", "update", "delete")

	deployment.workerToken = e.issueToken(t, workerPolicy)
	deployment.proxyToken = e.issueToken(t, proxyPolicy)
	deployment.operator = e.issueToken(t, operatorPolicy)

	// Compare without printing any token on failure.
	r.True(deployment.workerToken.client.Token() != deployment.proxyToken.client.Token(), "the replicas require separate tokens")
	r.True(deployment.operator.client.Token() != deployment.workerToken.client.Token(), "the operator cannot share the Worker token")
	r.True(deployment.operator.client.Token() != deployment.proxyToken.client.Token(), "the operator cannot share the Proxy token")
	return deployment
}

func (d *credentialDeployment) pair(label string) s3.CredentialsV4 {
	id := d.prefix + "-" + label
	return s3.CredentialsV4{
		AccessKeyID:     id,
		SecretAccessKey: "synthetic-secret-" + id,
	}
}

func (d *credentialDeployment) configForToken(tokenFile string, inlineStorages map[string]objstore.Storage) serviceOverrides {
	cache := objstore.CredentialCacheConfig{
		PollInterval: credentialPoll,
		MaxStale:     credentialMaxStale,
	}

	vaultConf := &objstore.VaultCredentialConfig{
		Address:               d.vault.Address(),
		CAFile:                d.caFile,
		TokenFile:             tokenFile,
		Mount:                 env.CVaultMount,
		PathPrefix:            d.pathPrefix,
		RequestTimeout:        vaultTimeout,
		CredentialCacheConfig: cache,
	}

	providers := objstore.CredentialProviders{
		readVaultProvider: {
			Type:  objstore.CredentialProviderVault,
			Mode:  objstore.CredentialReadOnly,
			Vault: vaultConf,
		},
	}

	if d.sourceProvider == writeVaultProvider {
		providers[writeVaultProvider] = objstore.CredentialProviderConfig{
			Type:  objstore.CredentialProviderVault,
			Mode:  objstore.CredentialReadWrite,
			Vault: vaultConf,
		}
	}

	if d.destinationProvider == redisProvider {
		providers[redisProvider] = objstore.CredentialProviderConfig{
			Type: objstore.CredentialProviderRedis,
			Mode: objstore.CredentialReadWrite,
			Redis: &objstore.RedisCredentialConfig{
				MasterPassword:        redisMasterPassword,
				CredentialCacheConfig: cache,
			},
		}
	}

	storages := map[string]objstore.Storage{
		source:      providerStorage(d.sourceProvider, minioStorageAddress(d.sourceRequests.address)),
		destination: providerStorage(d.destinationProvider, minioStorageAddress(d.destinationRequests.address)),
	}
	maps.Copy(storages, inlineStorages)

	return serviceOverrides{
		Log:                 log.Config{Level: "error"},
		CredentialProviders: providers,
		Storage: objstore.Config{
			Main:     source,
			Storages: storages,
		},
	}
}

func (d *credentialDeployment) start(t *testing.T, custom map[string]s3.CredentialsV4, inlineStorages map[string]objstore.Storage) {
	t.Helper()
	r := require.New(t)

	workerInput := d.configForToken(d.workerToken.tokenFile(t), inlineStorages)
	workerConf, err := worker.GetConfig(workerInput.yamlSource(t))
	r.NoError(err)

	// Let SetupChorus allocate a free HTTP port for this deployment.
	workerConf.Api.HttpPort = 0

	proxyInput := d.configForToken(d.proxyToken.tokenFile(t), inlineStorages)
	proxyInput.Auth = &auth.Config{
		UseStorage: source,
		Custom:     custom,
	}

	proxyConf, err := proxy.GetConfig(proxyInput.yamlSource(t))
	r.NoError(err)

	d.chorus = app.SetupChorus(t, workerConf, proxyConf)
	d.workerConf = workerConf

	// SetupChorus configures a private copy. Point our inspectors at the same Redis.
	d.workerConf.Redis.Addresses = []string{d.chorus.RedisAddr}

	d.inspector = asynq.NewInspector(util.NewRedisAsynq(workerConf.Redis, workerConf.Redis.QueueDB))
	t.Cleanup(func() { r.NoError(d.inspector.Close()) })
}

func configuredYAMLStorage(address string, pair s3.CredentialsV4) objstore.Storage {
	return objstore.Storage{
		CommonConfig: objstore.CommonConfig{Type: dom.S3},
		S3: &s3.Storage{
			StorageAddress: minioStorageAddress(address),
			Credentials:    map[string]s3.CredentialsV4{staticAlias: pair},
		},
	}
}

func minioStorageAddress(address string) s3.StorageAddress {
	return s3.StorageAddress{
		Address:       address,
		Provider:      s3.ProviderMinIO,
		DefaultRegion: region,
		HttpTimeout:   httpRequestTimeout,
	}
}

type kvWriteOptions struct {
	CAS int64 `json:"cas"`
}

type kvWrite[T s3Keys | swiftKeys] struct {
	Data    T               `json:"data"`
	Options *kvWriteOptions `json:"options,omitempty"`
}

type s3Keys struct {
	AccessKeyID     string `json:"accessKeyID"`
	SecretAccessKey string `json:"secretAccessKey"`
}

type swiftKeys struct {
	Username   string `json:"username"`
	Password   string `json:"password"`
	DomainName string `json:"domainName"`
	TenantName string `json:"tenantName"`
}

type kvDeletionSchedule struct {
	DeleteVersionAfter string `json:"delete_version_after"`
}

type kvResponse[T any] struct {
	Data T `json:"data"`
}

type kvListing struct {
	Keys []string `json:"keys"`
}

type kvMetadata struct {
	DeletionTime string `json:"deletion_time"`
	Version      int64  `json:"version"`
}

type kvRecord[T any] struct {
	Data     T          `json:"data"`
	Metadata kvMetadata `json:"metadata"`
}

// Preserve the wire bytes so a rejected update must leave the entire
// stored document unchanged, including fields the reader might otherwise ignore.
type storedS3Keys struct {
	keys s3Keys
	raw  string
}

func (stored *storedS3Keys) UnmarshalJSON(data []byte) error {
	if err := jsonv2.Unmarshal(data, &stored.keys, jsonv2.RejectUnknownMembers(true)); err != nil {
		return err
	}

	stored.raw = string(data)
	return nil
}

func (d *credentialDeployment) publish(t *testing.T, dir vaultDirectory, alias string, pair s3.CredentialsV4, version int64) {
	t.Helper()
	r := require.New(t)

	body := kvPayload(s3Keys(pair), version)
	raw := d.operator.post(t, dir.data(t, alias), body, http.StatusOK)

	var written kvResponse[kvMetadata]
	r.NoError(json.Unmarshal(raw, &written), "invalid KV write response")
	r.Equal(version+1, written.Data.Version)
}

func kvPayload[T s3Keys | swiftKeys](pair T, expectedVersion int64) kvWrite[T] {
	return kvWrite[T]{
		Data:    pair,
		Options: &kvWriteOptions{CAS: expectedVersion},
	}
}

func (identity vaultIdentity) read(t *testing.T, key string, expected int) []byte {
	t.Helper()

	resp, err := identity.client.Logical().ReadRawWithContext(t.Context(), key)
	return requireVaultResponse(t, resp, err, expected)
}

// These tests assert the HTTP method and status, including 403, 404 and 204.
// The SDK's higher-level operations map missing and empty results to a nil secret.
func (identity vaultIdentity) list(t *testing.T, directory string, expected int) []byte {
	t.Helper()

	req := identity.client.NewRequest(vaultList, path.Join(vaultAPIVersion, directory))
	req.URL = req.URL.JoinPath("/")
	resp, err := identity.client.RawRequestWithContext(t.Context(), req)
	return requireVaultResponse(t, resp, err, expected)
}

type vaultWriteBody interface {
	kvWrite[s3Keys] | kvWrite[swiftKeys] | kvDeletionSchedule
}

func (identity vaultIdentity) post[T vaultWriteBody](t *testing.T, key string, body T, expected int) []byte {
	t.Helper()

	req := identity.client.NewRequest(http.MethodPost, path.Join(vaultAPIVersion, key))
	require.New(t).NoError(req.SetJSONBody(body))
	req.Headers.Set("Content-Type", "application/json")

	resp, err := identity.client.RawRequestWithContext(t.Context(), req)
	return requireVaultResponse(t, resp, err, expected)
}

func (identity vaultIdentity) delete(t *testing.T, key string, expected int) {
	t.Helper()

	req := identity.client.NewRequest(http.MethodDelete, path.Join(vaultAPIVersion, key))
	resp, err := identity.client.RawRequestWithContext(t.Context(), req)
	requireVaultResponse(t, resp, err, expected)
}

func requireVaultResponse(t *testing.T, resp *vaultapi.Response, err error, expected int) []byte {
	t.Helper()
	r := require.New(t)

	// A 404 can still carry the deletion version. Keep those bytes for the tombstone assertions.
	if resp == nil {
		r.NoError(err, "unable to reach the credential provider")
		r.FailNow("the credential provider returned no response")
	}

	body := readResponseBody(r, resp.Body)

	if err != nil {
		_, statusError := errors.AsType[*vaultapi.ResponseError](err)
		r.True(statusError, "unexpected provider transport failure")
	}
	r.Equal(expected, resp.StatusCode, "provider response for %s %s", resp.Request.Method, resp.Request.URL.Path)
	return body
}

func (identity vaultIdentity) readS3(t *testing.T, dir vaultDirectory, alias string, expectedStatus int) kvRecord[*storedS3Keys] {
	t.Helper()
	r := require.New(t)

	raw := identity.read(t, dir.data(t, alias), expectedStatus)
	var response kvResponse[kvRecord[*storedS3Keys]]
	r.NoError(json.Unmarshal(raw, &response), "invalid KV read response")

	if expectedStatus == http.StatusOK {
		r.NotNil(response.Data.Data, "a live alias must have an S3 credential document")
	} else {
		r.True(response.Data.Data == nil, "a deleted alias must have no live credential")
	}

	return response.Data
}

func requireKVPair(t *testing.T, stored *storedS3Keys, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)

	r.True(stored.keys == s3Keys(pair), "expected the access-key ID and secret directly in the KV alias record")
}

func replicationID(from, to string) *pb.ReplicationID {
	return &pb.ReplicationID{
		User:        dynamicAlias,
		FromStorage: source,
		ToStorage:   destination,
		FromBucket:  &from,
		ToBucket:    &to,
	}
}

func asEntity(id *pb.ReplicationID) entity.UniversalReplicationID {
	return entity.UniversalFromBucketReplication(entity.BucketReplicationPolicy{
		User:        id.GetUser(),
		FromStorage: id.GetFromStorage(),
		ToStorage:   id.GetToStorage(),
		FromBucket:  id.GetFromBucket(),
		ToBucket:    id.GetToBucket(),
	})
}

func (d *credentialDeployment) replicate(t *testing.T, id *pb.ReplicationID) {
	t.Helper()
	r := require.New(t)

	_, err := d.chorus.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id})
	r.NoError(err)

	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)

		p, err := d.chorus.PolicyClient.GetReplication(t.Context(), id)
		check.NoError(err)
		check.True(p.GetIsInitDone(), "initial replication is still in progress")
	}, waitBudget, poll)
}

// Wait for one successful copy before pausing the queue. This isolates the
// next upload from initial replication and any queue creation delay.
func (d *credentialDeployment) warmEventQueue(t *testing.T, id *pb.ReplicationID, srcPair, dstPair s3.CredentialsV4) string {
	t.Helper()
	r := require.New(t)

	putObject(t, minioClient(t, d.chorus.ProxyAddr, srcPair), id.GetFromBucket(), warmEventKey, warmEventPayload)

	queue := tasks.EventMigrationQueue(asEntity(id))
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)

		info, err := d.inspector.GetQueueInfo(queue)
		check.NoError(err)
		check.Zero(info.Size)
		check.Equal(1, info.ProcessedTotal-info.FailedTotal)
	}, waitBudget, poll)

	expectDirectGet(t, d.dst, id.GetToBucket(), warmEventKey, dstPair, warmEventPayload)
	return queue
}

func (d *credentialDeployment) pendingCopy(
	t *testing.T, queue string, id *pb.ReplicationID, key string,
) (*asynq.TaskInfo, tasks.ObjectSyncPayload) {
	t.Helper()
	r := require.New(t)

	pending, err := d.inspector.ListPendingTasks(queue)
	r.NoError(err)
	r.Len(pending, 1, "the original upload must enqueue one pending copy")

	task := pending[0]
	r.Equal(asynq.TaskStatePending, task.State)
	r.Equal(tasks.TypeObjectSync, task.Type)
	r.Equal(queue, task.Queue)
	r.Zero(task.Retried)
	r.NotEmpty(task.ID)

	var event tasks.ObjectSyncPayload
	r.NoError(json.Unmarshal(task.Payload, &event))
	r.Equal(asEntity(id), event.ID)
	r.Equal(id.GetFromBucket(), event.Object.Bucket)
	r.Equal(key, event.Object.Name)
	r.Positive(event.Generation)

	return task, event
}

func (d *credentialDeployment) waitForCopy(t *testing.T, queue, taskID string) *asynq.QueueInfo {
	t.Helper()
	r := require.New(t)

	var end *asynq.QueueInfo
	r.EventuallyWithT(func(c *assert.CollectT) {
		check := require.New(c)

		_, err := d.inspector.GetTaskInfo(queue, taskID)
		check.ErrorIs(err, asynq.ErrTaskNotFound)

		info, err := d.inspector.GetQueueInfo(queue)
		check.NoError(err)
		check.Zero(info.Size, "no pending, active, delayed, or archived copy may remain")
		end = info
	}, waitBudget, poll)

	return end
}
