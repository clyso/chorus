package objstore

import (
	"context"
	"errors"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	concurrentMigrations = 50
	registryStartupLimit = 10 * time.Second
	regionForProbe       = "us-east-1"
	versioningResponse   = "<VersioningConfiguration/>"
	replacementContents  = `{"id":"id-from-file","keys":{"secret":"rotated-secret"}}`
	privateAccount       = `{"id":"rejected-private-id","keys":{"secret":"rejected-private-secret"},"domain":"project.example","tenant":"restricted-tenant"}`
	s3LoginFailure       = `<Error><Code>InvalidAccessKeyId</Code><Message>Unknown access key rejected-private-id</Message></Error>`
	swiftLoginFailure    = `{"error":{"code":401,"message":"Access denied for restricted-tenant"}}`
)

type listStub struct {
	CommonBase
	listed []CommonObjectInfo
	err    error
	prefix string
}

func (s *listStub) ListObjects(_ context.Context, _ string, opts ...func(o *commonListOptions)) iter.Seq2[CommonObjectInfo, error] {
	listOpts := &commonListOptions{}
	for _, opt := range opts {
		opt(listOpts)
	}
	s.prefix = listOpts.prefix
	return func(yield func(CommonObjectInfo, error) bool) {
		for _, object := range s.listed {
			if !yield(object, nil) {
				return
			}
		}
		if s.err != nil {
			yield(CommonObjectInfo{}, s.err)
		}
	}
}

func TestObjectVersions(t *testing.T) {
	r := require.New(t)
	stub := &listStub{
		listed: []CommonObjectInfo{
			{Key: "a", VersionID: "a2"},
			{Key: "a", VersionID: "a1"},
			{Key: "a/b", VersionID: "a/b1"},
			{Key: "ab", VersionID: "ab1"},
		},
		err: errors.New("list error"),
	}

	var versions []string
	var listErr error
	for object, err := range (commonClient{stub}).ObjectVersions(t.Context(), "bucket", "a") {
		if err != nil {
			listErr = err
			continue
		}
		versions = append(versions, object.VersionID)
	}
	r.Equal("a", stub.prefix)
	r.Equal([]string{"a2", "a1"}, versions)
	r.ErrorIs(listErr, stub.err)
}

// Count the credential checks separately from the S3 client's startup probe.
// Turning off document reuse must not read each pair twice on a cache miss.
type credentialChecks struct {
	CredsService
	reads atomic.Int32
}

func (c *credentialChecks) GetS3Credentials(ctx context.Context, storage, user string) (s3.CredentialsV4, error) {
	c.reads.Add(1)
	return c.CredsService.GetS3Credentials(ctx, storage, user)
}

func TestRegistryLoginErrors(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	r.NoError(os.WriteFile(filepath.Join(directory, referenceDocument), []byte(privateAccount), credentialsMode))

	t.Log("Both storage endpoints include a provider value in a failed login response")
	var acceptingS3 atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			http.Error(w, swiftLoginFailure, http.StatusUnauthorized)
			return
		}

		if acceptingS3.Load() {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		http.Error(w, s3LoginFailure, http.StatusForbidden)
	}))
	t.Cleanup(server.Close)

	config := referenceStorageConfig()
	config.Storages[referenceS3].S3.Address = server.URL
	config.Storages[referenceS3].S3.DefaultRegion = regionForProbe
	authURL, err := url.JoinPath(server.URL, "v3")
	r.NoError(err)
	config.Storages[referenceSwift].Swift.AuthURL = authURL
	service, err := NewCredsSvcWithProviders(ctx, config, nil, localProviders(directory))
	r.NoError(err)
	registry, err := NewRegistry(ctx, service, metrics.NewS3Service(false))
	r.NoError(err)

	t.Log("The calling handler needs the failure status without any returned credentials")
	t.Run("S3", func(t *testing.T) {
		r := require.New(t)
		_, err := registry.AsS3(t.Context(), referenceS3, referenceAlias)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.NotContains(err.Error(), "rejected-private-id")
		r.ErrorContains(err, "403")
	})
	t.Run("Swift", func(t *testing.T) {
		r := require.New(t)
		_, err := registry.AsSwift(t.Context(), referenceSwift, referenceAlias)
		r.Error(err)
		r.NotContains(err.Error(), "restricted-tenant")
		r.ErrorContains(err, "401")
	})

	t.Log("An invalid inline credential still fails the original startup check")
	inline := redisTestConfig(false)
	inline.DynamicCredentials.Enabled = false
	inline.Storages[referenceS3].S3.Address = server.URL
	inline.Storages[referenceS3].S3.DefaultRegion = regionForProbe
	inline.Storages[referenceS3].S3.Credentials = map[string]s3.CredentialsV4{
		referenceAlias: redisTestPair(),
	}
	literalService, err := NewCredsSvc(ctx, inline, nil)
	r.NoError(err)
	_, err = NewRegistry(ctx, literalService, metrics.NewS3Service(false))
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.ErrorContains(err, "unable to initialize S3 client")

	t.Log("The next task can start once the replacement credentials are active on S3")
	r.NoError(os.WriteFile(filepath.Join(directory, referenceDocument), []byte(referenceContents), credentialsMode))
	acceptingS3.Store(true)
	client, err := registry.AsS3(ctx, referenceS3, referenceAlias)
	r.NoError(err)
	r.NotNil(client)
}

func TestRegistryStartupDuringRotation(t *testing.T) {
	r := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), registryStartupLimit)
	defer cancel()
	directory := t.TempDir()
	config := redisTestConfig(false)

	// Whichever alias is first, delay the probe until both Redis records
	// have changed. The second probe must use the same startup snapshot.
	firstProbe := make(chan struct{})
	resume := make(chan struct{})
	var probes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if probes.Add(1) == 1 {
			close(firstProbe)
			select {
			case <-resume:
			case <-req.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	address := &config.Storages[referenceS3].S3.StorageAddress
	address.Address = server.URL
	address.DefaultRegion = regionForProbe
	service, err := NewCredsSvcWithProviders(ctx, config, testutil.SetupRedis(t), localProviders(directory))
	r.NoError(err)

	t.Log("Registering two literal accounts that can be checked at startup")
	aliases := []string{
		referenceAlias,
		secondAlias,
	}
	for _, alias := range aliases {
		pair := s3.CredentialsV4{
			AccessKeyID:     alias,
			SecretAccessKey: fixedSecret,
		}
		r.NoError(service.SetS3Credentials(ctx, referenceS3, alias, pair))
	}

	var registry *clients
	started := make(chan error, 1)
	go func() {
		var startErr error
		registry, startErr = NewRegistry(ctx, service, metrics.NewS3Service(false))
		started <- startErr
	}()

	select {
	case <-firstProbe:
	case err := <-started:
		t.Fatalf("registry returned before checking the literal accounts: %v", err)
	case <-ctx.Done():
		t.Fatalf("unable to start the first probe: %v", ctx.Err())
	}

	t.Log("Both aliases now reference a file the operator has yet to mount")
	for _, alias := range aliases {
		pair := s3.CredentialsV4{
			AccessKeyID:     alias,
			SecretAccessKey: referenceSecret,
		}
		r.NoError(service.SetS3Credentials(ctx, referenceS3, alias, pair))
	}

	close(resume)
	select {
	case err := <-started:
		r.NoError(err)
	case <-ctx.Done():
		t.Fatalf("registry startup did not complete: %v", ctx.Err())
	}
	r.EqualValues(len(aliases), probes.Load())

	t.Log("A runtime request sees the new reference even if a literal client was initialized")
	for _, alias := range aliases {
		_, err := registry.AsS3(ctx, referenceS3, alias)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	}

	r.NoError(os.WriteFile(filepath.Join(directory, referenceDocument), []byte(referenceContents), credentialsMode))
	_, err = registry.AsS3(ctx, referenceS3, referenceAlias)
	r.NoError(err)
	r.EqualValues(len(aliases)+1, probes.Load())
}

func TestRegistryUsesCurrentCredentials(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	path := filepath.Join(directory, referenceDocument)

	var probes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		probes.Add(1)
		_, err := io.WriteString(w, versioningResponse)
		if err != nil {
			t.Errorf("unable to send the S3 probe response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	t.Log("Registering S3 and Swift aliases before the operator mounts the secrets")
	config := referenceStorageConfig()
	address := &config.Storages[referenceS3].S3.StorageAddress
	address.Address = server.URL
	address.DefaultRegion = regionForProbe
	service, err := NewCredsSvcWithProviders(ctx, config, nil, localProviders(directory))
	r.NoError(err)
	checks := &credentialChecks{CredsService: service}
	registry, err := NewRegistry(ctx, checks, metrics.NewS3Service(false))
	r.NoError(err)
	r.Zero(checks.reads.Load())

	t.Log("Concurrent tasks for one alias share a single S3 client")
	r.NoError(os.WriteFile(path, []byte(referenceContents), credentialsMode))
	var tasks sync.WaitGroup
	var clients [concurrentMigrations]s3client.Client
	var failures [concurrentMigrations]error
	for i := range concurrentMigrations {
		tasks.Go(func() {
			clients[i], failures[i] = registry.AsS3(ctx, referenceS3, referenceAlias)
		})
	}
	tasks.Wait()

	for i := range concurrentMigrations {
		r.NoError(failures[i])
		r.Same(clients[0], clients[i])
	}
	r.EqualValues(concurrentMigrations, checks.reads.Load())
	r.EqualValues(1, probes.Load())

	t.Log("Rotating only the secret replaces the client on the next task")
	r.NoError(os.WriteFile(path, []byte(replacementContents), credentialsMode))
	rotated, err := registry.AsS3(ctx, referenceS3, referenceAlias)
	r.NoError(err)
	r.NotSame(clients[0], rotated)
	r.EqualValues(2, probes.Load())

	t.Log("Revoking access prevents the registry from returning its warm client")
	r.NoError(os.Remove(path))
	missing, err := registry.AsS3(ctx, referenceS3, referenceAlias)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.Nil(missing)
	r.EqualValues(2, probes.Load())
}
