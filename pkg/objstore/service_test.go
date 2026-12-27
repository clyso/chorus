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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/testutil"
)

const (
	testObjectETag       = `"snapshot"`
	testObjectData       = "abcdefghijklmnop"
	testObjectType       = "application/x-sample"
	testObjectBucket     = "bucket"
	testObjectName       = "item"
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
	s.prefix = listOptions(opts).prefix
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

type objectProvider struct {
	storageType   dom.StorageType
	versionParam  string
	versionHeader string
	metaPrefix    string
}

var s3Provider = objectProvider{
	storageType:   dom.S3,
	versionParam:  "versionId",
	versionHeader: "X-Amz-Version-Id",
	metaPrefix:    "X-Amz-Meta-",
}

var swiftProvider = objectProvider{
	storageType:   dom.Swift,
	versionParam:  "version-id",
	versionHeader: "X-Object-Version-Id",
	metaPrefix:    "X-Object-Meta-",
}

var objectProviders = []objectProvider{
	s3Provider,
	swiftProvider,
}

func (p objectProvider) client(t *testing.T, handler http.HandlerFunc) Common {
	t.Helper()
	if p.storageType == dom.Swift {
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		return WrapSwiftCommon(&gophercloud.ServiceClient{
			ProviderClient: &gophercloud.ProviderClient{},
			Endpoint:       server.URL + "/",
		})
	}
	return WrapS3common(newS3TestClient(t, handler))
}

func TestGetObjectRevision(t *testing.T) {
	for _, provider := range objectProviders {
		t.Run(string(provider.storageType), func(t *testing.T) {
			for _, version := range []string{
				"",
				"null",
				"v2",
			} {
				t.Run("version="+version, func(t *testing.T) {
					r := require.New(t)
					client := provider.client(t, func(w http.ResponseWriter, req *http.Request) {
						match := testObjectETag
						id := ""
						if version == "v2" {
							match = ""
							id = version
						}

						if req.Header.Get("If-Match") != match || req.URL.Query().Get(provider.versionParam) != id || req.Header.Get("Range") != "bytes=0-5" {
							t.Error("unexpected object selection")
							w.WriteHeader(http.StatusBadRequest)
							return
						}

						w.Header().Set("ETag", testObjectETag)
						w.Header().Set(provider.versionHeader, version)
						w.Header().Set("Content-Type", testObjectType)
						w.Header().Set("Content-Encoding", "")
						w.Header().Set(provider.metaPrefix+"Review", "canary")
						w.Header().Set("Content-Range", "bytes 0-5/16")
						w.WriteHeader(http.StatusPartialContent)
						_, _ = io.WriteString(w, testObjectData[:6])
					})

					info := CommonObjectInfo{
						Key:       testObjectName,
						Etag:      "snapshot",
						VersionID: version,
						Size:      uint64(len(testObjectData)),
					}

					body, err := client.GetObject(t.Context(), testObjectBucket, info.Key, WithRevision(info), WithRange(0, 6))
					r.NoError(err)

					r.Equal(ObjectHeaders{
						VersionID:       version,
						ContentType:     new(testObjectType),
						ContentEncoding: new(""),
						Metadata:        map[string]string{"review": "canary"},
					}, body.Headers())
					data, err := io.ReadAll(body)
					r.NoError(err)
					r.Equal(testObjectData[:6], string(data))
					r.NoError(body.Close())
					_, err = body.Read(make([]byte, 1))
					r.ErrorIs(err, io.ErrClosedPipe)
				})
			}
		})
	}
}

func TestGetObjectRejectsChangedRevision(t *testing.T) {
	for _, provider := range objectProviders {
		t.Run(string(provider.storageType), func(t *testing.T) {
			r := require.New(t)

			client := provider.client(t, func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("ETag", testObjectETag)
				w.Header().Set("Content-Length", "0")
			})
			for _, stale := range []CommonObjectInfo{
				{Etag: "changed"},
				{
					Etag: testObjectETag,
					Size: 1,
				},
				{VersionID: "v2"},
				{
					VersionID: "null",
					Etag:      testObjectETag,
				},
			} {
				reader, err := client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(stale))
				r.ErrorIs(err, dom.ErrStorageUnavailable)
				r.True(reader == nil)
			}

			current := CommonObjectInfo{Etag: testObjectETag}
			_, err := client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(CommonObjectInfo{}))
			r.ErrorIs(err, dom.ErrInvalidArg)
			_, err = client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(current), WithVersionID("v2"))
			r.ErrorIs(err, dom.ErrInvalidArg)
			_, err = client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(current), WithRange(0, 1))
			r.ErrorIs(err, dom.ErrInvalidArg)
			body, err := client.GetObject(t.Context(), testObjectBucket, testObjectName, WithRevision(current))
			r.NoError(err)
			data, err := io.ReadAll(body)
			r.NoError(err)
			r.Empty(data)
			r.NoError(body.Close())
		})
	}
}

func TestObjectWriter(t *testing.T) {
	for _, provider := range objectProviders {
		t.Run(string(provider.storageType), func(t *testing.T) {
			r := require.New(t)
			ctx := t.Context()
			var published atomic.Int32

			client := provider.client(t, func(w http.ResponseWriter, req *http.Request) {
				published.Add(1)
				data, err := io.ReadAll(req.Body)
				if err != nil || req.Method != http.MethodPut || string(data) != "example" ||
					req.Header.Get("Content-Type") != testObjectType || req.Header.Get("Content-Disposition") != "inline" ||
					req.Header.Get("Content-Encoding") != "identity" || req.Header.Get("Cache-Control") != "no-cache" ||
					req.Header.Get(provider.metaPrefix+"Review") != "canary" {
					t.Error("object body or metadata did not match the source")
				}
				w.Header().Set("ETag", testObjectETag)
				w.Header().Set(provider.versionHeader, "written")
				if provider.storageType == dom.Swift {
					w.WriteHeader(http.StatusCreated)
				}
			})

			headers := ObjectHeaders{
				ContentType:        new(testObjectType),
				ContentDisposition: new("inline"),
				ContentEncoding:    new("identity"),
				CacheControl:       new("no-cache"),
				Metadata:           map[string]string{"review": "canary"},
			}

			open := func() ObjectWriter {
				w, err := client.NewObjectWriter(ctx, testObjectBucket, testObjectName, uint64(len("example")), headers, ObjectWriteOptions{})
				r.NoError(err)
				return w
			}

			for _, data := range []string{
				"example",
				"short",
				"too long",
			} {
				w := open()
				_, err := io.WriteString(w, data)
				switch data {
				case "example":
					r.NoError(err)
				case "short":
					r.NoError(err)
					_, err = w.Commit(ctx)
					r.ErrorIs(err, dom.ErrStorageUnavailable)
				default:
					r.ErrorIs(err, dom.ErrInvalidArg)
					_, err = w.Commit(ctx)
					r.Error(err)
				}

				r.NoError(w.Abort(ctx))
				r.NoError(w.Abort(ctx))
				_, err = w.Commit(ctx)
				r.Error(err)
			}

			w := open()
			_, err := io.WriteString(w, "example")
			r.NoError(err)
			r.Zero(published.Load())

			info, err := w.Commit(ctx)
			r.NoError(err)
			r.Equal("written", info.VersionID)
			r.Equal(testObjectName, info.Key)
			r.EqualValues(len("example"), info.Size)
			r.Equal(strings.Trim(testObjectETag, `"`), info.Etag)

			r.NoError(w.Abort(ctx))
			_, err = w.Commit(ctx)
			r.Error(err)
			r.EqualValues(1, published.Load())
		})
	}
}

func TestListObjectPrefixes(t *testing.T) {
	for _, provider := range objectProviders {
		t.Run(string(provider.storageType), func(t *testing.T) {
			r := require.New(t)
			var calls atomic.Int32

			client := provider.client(t, func(w http.ResponseWriter, req *http.Request) {
				calls.Add(1)
				q := req.URL.Query()
				if q.Get("delimiter") != "/" {
					t.Error("missing delimiter")
				}
				if provider.storageType == dom.Swift {
					if limit := q.Get("limit"); limit != "2" {
						t.Errorf("limit = %q, want 2", limit)
					}
					w.Header().Set("Content-Type", "application/json")
					switch q.Get("marker") {
					case "":
						_, _ = io.WriteString(w, `[{"name":"folder/"},{"subdir":"one/"}]`)
					case "one/":
						_, _ = io.WriteString(w, `[{"subdir":"two/"}]`)
					default:
						_, _ = io.WriteString(w, "[]")
					}
					return
				}
				if limit := q.Get("max-keys"); limit != "2" {
					t.Errorf("max-keys = %q, want 2", limit)
				}
				w.Header().Set("Content-Type", "application/xml")
				if token := q.Get("continuation-token"); token == "" {
					_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken><Contents><Key>folder/</Key><Size>0</Size></Contents><CommonPrefixes><Prefix>one/</Prefix></CommonPrefixes></ListBucketResult>`)
					return
				} else if token != "next" {
					t.Errorf("continuation-token = %q, want next", token)
				}
				_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>two/</Prefix></CommonPrefixes></ListBucketResult>`)
			})
			ctx := t.Context()
			for entry, err := range client.ListObjects(ctx, testObjectBucket, WithLimit(2), WithDelimiter("/")) {
				r.NoError(err)
				r.Equal("folder/", entry.Key)
				r.False(entry.IsPrefix)
				break
			}
			r.EqualValues(1, calls.Load())

			var entries []CommonObjectInfo
			for entry, err := range client.ListObjects(ctx, testObjectBucket, WithLimit(2), WithDelimiter("/")) {
				r.NoError(err)
				entries = append(entries, entry)
				r.LessOrEqual(len(entries), 3)
			}
			r.Equal([]CommonObjectInfo{
				{Key: "folder/"},
				{
					Key:      "one/",
					IsPrefix: true,
				},
				{
					Key:      "two/",
					IsPrefix: true,
				},
			}, entries)
		})
	}
}

func TestListObjectPrefixesEmptyAndSingle(t *testing.T) {
	for _, provider := range objectProviders {
		t.Run(string(provider.storageType), func(t *testing.T) {
			r := require.New(t)

			client := provider.client(t, func(w http.ResponseWriter, req *http.Request) {
				q := req.URL.Query()
				if provider.storageType == dom.Swift {
					w.Header().Set("Content-Type", "application/json")
					if q.Get("prefix") == "empty" || q.Get("marker") != "" {
						_, _ = io.WriteString(w, "[]")
						return
					}
					_, _ = io.WriteString(w, `[{"subdir":"one/"}]`)
					return
				}
				if q.Get("prefix") == "empty" {
					_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
					return
				}
				_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>one/</Prefix></CommonPrefixes></ListBucketResult>`)
			})
			for _, err := range client.ListObjects(t.Context(), testObjectBucket, WithDelimiter("/"), WithPrefix("empty")) {
				r.FailNow("unexpected entry in an empty listing", "error %v", err)
			}

			var entries []CommonObjectInfo
			for info, err := range client.ListObjects(t.Context(), testObjectBucket, WithDelimiter("/")) {
				r.NoError(err)
				entries = append(entries, info)
				r.Len(entries, 1)
			}
			r.Equal([]CommonObjectInfo{{
				Key:      "one/",
				IsPrefix: true,
			}}, entries)
		})
	}
}

func TestSwiftWriterRejectsUnsupportedProperties(t *testing.T) {
	r := require.New(t)
	client := swiftProvider.client(t, func(http.ResponseWriter, *http.Request) {
		t.Error("unsupported writes must fail locally")
	})
	for _, h := range []ObjectHeaders{
		{Metadata: map[string]string{"review_field": "canary"}},
		{Metadata: map[string]string{
			"review": "first",
			"Review": "second",
		}},
		{ContentLanguage: new("de")},
		{ContentType: new("")},
		{Expires: new(time.Now())},
	} {
		_, err := client.NewObjectWriter(t.Context(), testObjectBucket, testObjectName, 0, h, ObjectWriteOptions{})
		r.ErrorIs(err, dom.ErrNotImplemented)
	}
	for _, opts := range []ObjectWriteOptions{
		{Tags: map[string]string{"tag": "value"}},
		{ACL: &dom.ObjectACL{Owner: "owner"}},
		{KeepOwner: true},
		{VersionID: "original"},
	} {
		_, err := client.NewObjectWriter(t.Context(), testObjectBucket, testObjectName, 0, ObjectHeaders{}, opts)
		r.ErrorIs(err, dom.ErrNotImplemented)
	}
	supported, err := client.SupportsObjectTags(t.Context(), testObjectBucket, testObjectName)
	r.NoError(err)
	r.False(supported)
	_, err = client.NewObjectWriter(t.Context(), testObjectBucket, testObjectName, (16<<20)+1, ObjectHeaders{}, ObjectWriteOptions{})
	r.ErrorIs(err, dom.ErrNotImplemented)
}

func TestSwiftObjectConfirmation(t *testing.T) {
	ctx := t.Context()
	client := swiftProvider.client(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("ETag", testObjectETag)
		if req.Method == http.MethodPut {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusNotModified)
	})

	t.Run("not modified", func(t *testing.T) {
		r := require.New(t)
		body, err := client.GetObject(ctx, testObjectBucket, testObjectName)
		if body != nil {
			r.NoError(body.Close())
		}
		r.ErrorIs(err, dom.ErrStorageUnavailable)
	})

	t.Run("accepted", func(t *testing.T) {
		r := require.New(t)
		writer, err := client.NewObjectWriter(ctx, testObjectBucket, testObjectName, 0, ObjectHeaders{}, ObjectWriteOptions{})
		r.NoError(err)
		_, err = writer.Commit(ctx)
		r.ErrorIs(err, dom.ErrStorageUnavailable)
		r.NoError(writer.Abort(ctx))
	})
}

func TestSwiftRejectsObjectTagsAndGrants(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	client := swiftProvider.client(t, func(http.ResponseWriter, *http.Request) {
		t.Error("object tags and grants have no Swift equivalent")
	})

	_, err := client.ObjectTags(ctx, testObjectBucket, testObjectName)
	r.ErrorIs(err, dom.ErrNotImplemented)
	r.ErrorIs(client.SetObjectTags(ctx, testObjectBucket, testObjectName, nil), dom.ErrNotImplemented)

	_, err = client.ObjectACL(ctx, testObjectBucket, testObjectName)
	r.ErrorIs(err, dom.ErrNotImplemented)
	r.ErrorIs(client.SetObjectACL(ctx, testObjectBucket, testObjectName, dom.ObjectACL{}, ObjectACLOptions{}), dom.ErrNotImplemented)
}
