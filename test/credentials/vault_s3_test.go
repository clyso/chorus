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
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/minio/madmin-go/v4"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/test/env"
)

const (
	region               = "us-east-1"
	minioReadWritePolicy = "readwrite"
	unsignedPayload      = "UNSIGNED-PAYLOAD"
)

type backend struct {
	address string
	root    *mclient.Client
	admin   *madmin.AdminClient
}

func minioEndpoint(t *testing.T, e *env.TestEnvironment, name string) backend {
	t.Helper()
	r := require.New(t)

	cfg, err := e.GetMinioAccessConfig(name)
	r.NoError(err)

	address := cfg.Host.LocalAddress(cfg.S3Port)
	admin, err := madmin.NewWithOptions(address, &madmin.Options{
		Creds:  credentials.NewStaticV4(cfg.User, cfg.Password, ""),
		Secure: false,
	})
	r.NoError(err)

	return backend{
		address: address,
		root: minioClient(t, address, s3.CredentialsV4{
			AccessKeyID:     cfg.User,
			SecretAccessKey: cfg.Password,
		}),
		admin: admin,
	}
}

func minioClient(t *testing.T, address string, pair s3.CredentialsV4) *mclient.Client {
	t.Helper()
	r := require.New(t)

	client, err := mclient.New(address, &mclient.Options{
		Creds:  credentials.NewStaticV4(pair.AccessKeyID, pair.SecretAccessKey, ""),
		Region: region,
	})
	r.NoError(err)

	return client
}

func (b backend) addUser(t *testing.T, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)

	b.setUserSecret(t, pair)
	ctx, cancel := context.WithTimeout(t.Context(), waitBudget)
	defer cancel()

	_, err := b.admin.AttachPolicy(ctx, madmin.PolicyAssociationReq{
		User:     pair.AccessKeyID,
		Policies: []string{minioReadWritePolicy},
	})
	r.NoError(err, "unable to assign the readwrite policy to %q", pair.AccessKeyID)
}

func (b backend) setUserSecret(t *testing.T, pair s3.CredentialsV4) {
	t.Helper()
	r := require.New(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBudget)
	defer cancel()

	r.NoError(b.admin.AddUser(ctx, pair.AccessKeyID, pair.SecretAccessKey),
		"MinIO rejected user %q", pair.AccessKeyID)
}

func (b backend) makeBucket(t *testing.T, name string) {
	t.Helper()
	r := require.New(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBudget)
	defer cancel()

	r.NoError(b.root.MakeBucket(ctx, name, mclient.MakeBucketOptions{Region: region}))
}

type s3Observation struct {
	method    string
	path      string
	accessKey string
	status    int
}

type s3Monitor struct {
	address string
	lock    sync.Mutex
	seen    []s3Observation
}

type observationIndex struct{}

// Record requests at arrival so a denied call cannot look clean merely
// because its backend response is still in flight.
func newS3Monitor(t *testing.T, upstream string) *s3Monitor {
	t.Helper()

	m := &s3Monitor{}
	target := &url.URL{
		Scheme: "http",
		Host:   upstream,
	}

	reverse := &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			// The signer included the original Host in the canonical request.
			req.Out.Host = req.In.Host
		},
		ModifyResponse: func(resp *http.Response) error {
			m.finish(resp.Request, resp.StatusCode)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, _ error) {
			m.finish(req, http.StatusBadGateway)
			w.WriteHeader(http.StatusBadGateway)
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// Record unsigned probes as well. They still count as backend traffic.
		var access string
		signature, err := s3.ParseSignV4(req.Header.Get(s3.Authorization))
		if err == nil {
			access = signature.Credential.AccessKey
		}

		observation := s3Observation{
			method:    req.Method,
			path:      req.URL.Path,
			accessKey: access,
		}

		m.lock.Lock()
		index := len(m.seen)
		m.seen = append(m.seen, observation)
		m.lock.Unlock()

		ctx := context.WithValue(req.Context(), observationIndex{}, index)
		reverse.ServeHTTP(w, req.WithContext(ctx))
	}))
	t.Cleanup(server.Close)

	m.address = server.Listener.Addr().String()

	return m
}

func (m *s3Monitor) finish(req *http.Request, status int) {
	index := req.Context().Value(observationIndex{}).(int)

	m.lock.Lock()
	m.seen[index].status = status
	m.lock.Unlock()
}

func (m *s3Monitor) count() int {
	m.lock.Lock()
	defer m.lock.Unlock()

	return len(m.seen)
}

func (m *s3Monitor) requireSigned(t *testing.T, since int, method, bucket, key, accessKey string) {
	t.Helper()
	r := require.New(t)

	m.lock.Lock()
	defer m.lock.Unlock()

	recent := m.seen[since:]
	found := slices.ContainsFunc(recent, func(request s3Observation) bool {
		// Repeated slashes are part of the object key. Only split off the bucket.
		name, object, ok := strings.Cut(strings.TrimPrefix(request.path, "/"), "/")
		if !ok || name != bucket || object != key {
			return false
		}

		success := request.status >= http.StatusOK && request.status < http.StatusMultipleChoices
		return success && request.method == method && request.accessKey == accessKey
	})

	r.True(found, "missing successful %s of bucket %s key %q signed by %s (observed %v)", method, bucket, key, accessKey, recent)
}

type requestCounts struct {
	source      int
	destination int
}

func (d *credentialDeployment) counters() requestCounts {
	return requestCounts{
		source:      d.sourceRequests.count(),
		destination: d.destinationRequests.count(),
	}
}

func readResponseBody(r *require.Assertions, body io.ReadCloser) []byte {
	data, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	r.NoError(errors.Join(err, body.Close()), "unable to read the response body")
	r.LessOrEqual(len(data), maxResponseBytes, "response exceeded the test limit")
	return data
}

// Observe the response before the SDK accepts partial content or substitutes an error header.
type objectGETTransport struct {
	pair        s3.CredentialsV4
	errorBody   bytes.Buffer
	payloadHash string
	status      int
}

type s3ErrorBody struct {
	io.Reader
	io.Closer
}

func (tr *objectGETTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Core.GetObject normally signs the empty body hash. Use MinIO's signer
	// here to exercise the Proxy's UNSIGNED-PAYLOAD path with one signature.
	request := req.Clone(req.Context())
	request.Header.Set(s3.AmzContentSha256, unsignedPayload)
	signed := signer.SignV4(*request, tr.pair.AccessKeyID, tr.pair.SecretAccessKey, "", region)
	tr.payloadHash = signed.Header.Get(s3.AmzContentSha256)

	resp, err := http.DefaultTransport.RoundTrip(signed)
	if err != nil {
		return nil, err
	}

	tr.status = resp.StatusCode
	resp.Body = http.MaxBytesReader(nil, resp.Body, maxResponseBytes)
	if resp.StatusCode >= http.StatusBadRequest {
		resp.Body = s3ErrorBody{
			Reader: io.TeeReader(resp.Body, &tr.errorBody),
			Closer: resp.Body,
		}
	}

	return resp, nil
}

type expectedObjectGET struct {
	status       int
	payload      string
	errorCode    string
	errorMessage string
}

func objectWithPayload(payload string) expectedObjectGET {
	return expectedObjectGET{
		status:  http.StatusOK,
		payload: payload,
	}
}

var (
	invalidAccessKey = expectedObjectGET{
		status:    http.StatusForbidden,
		errorCode: "InvalidAccessKeyId",
	}
	signatureMismatch = expectedObjectGET{
		status:    http.StatusForbidden,
		errorCode: "SignatureDoesNotMatch",
	}
	credentialsUnavailable = expectedObjectGET{
		status:    http.StatusServiceUnavailable,
		errorCode: "ServiceUnavailable",
		// Check the public S3 error document even if the HTTP status matches.
		errorMessage: "Storage credentials are temporarily unavailable.",
	}
)

func requireObjectGET(
	ctx context.Context,
	r *require.Assertions,
	address, bucket, key string,
	pair s3.CredentialsV4,
	want expectedObjectGET,
) {
	transport := &objectGETTransport{pair: pair}
	client, err := mclient.NewCore(address, &mclient.Options{
		Region:       region,
		BucketLookup: mclient.BucketLookupPath,
		MaxRetries:   1, // Observe one request per polling attempt.
		Transport:    transport,
	})
	r.NoError(err)

	ctx, cancel := context.WithTimeout(ctx, httpRequestTimeout)
	defer cancel()

	body, _, _, err := client.GetObject(ctx, bucket, key, mclient.GetObjectOptions{})
	if err == nil {
		data := readResponseBody(r, body)
		r.Equal(want.status, transport.status)
		r.Equal(want.payload, string(data))
	} else {
		var apiError mclient.ErrorResponse
		r.ErrorAs(err, &apiError, "unable to complete S3 GET for %s/%s", bucket, key)
		r.Equal(want.status, transport.status)
		r.Equal(want.errorCode, apiError.Code)

		// MinIO can populate Code and Message from headers even when the XML is missing.
		var document mclient.ErrorResponse
		r.NoError(xml.Unmarshal(transport.errorBody.Bytes(), &document), "invalid S3 error document")
		r.Equal(want.errorCode, document.Code)
		if want.errorMessage != "" {
			r.True(want.errorMessage == document.Message, "unexpected public S3 error message")
		}
	}

	r.Equal(unsignedPayload, transport.payloadHash)
}

func (d *credentialDeployment) expectProxyDenied(t *testing.T, bucket, key string, pair s3.CredentialsV4, want expectedObjectGET) {
	t.Helper()
	r := require.New(t)

	before := d.counters()
	requireObjectGET(t.Context(), r, d.chorus.ProxyAddr, bucket, key, pair, want)
	r.Equal(before, d.counters(), "denied request must have zero S3 egress, including readiness probes")
}

func (d *credentialDeployment) waitProxy(t *testing.T, bucket, key string, pair s3.CredentialsV4, want expectedObjectGET) {
	t.Helper()
	r := require.New(t)

	r.EventuallyWithT(func(c *assert.CollectT) {
		requireObjectGET(t.Context(), require.New(c), d.chorus.ProxyAddr, bucket, key, pair, want)
	}, waitBudget, poll)
}

func putObject(t *testing.T, client *mclient.Client, bucket, key, payload string) {
	t.Helper()
	r := require.New(t)

	ctx, cancel := context.WithTimeout(t.Context(), waitBudget)
	defer cancel()

	_, err := client.PutObject(ctx, bucket, key, strings.NewReader(payload), int64(len(payload)), mclient.PutObjectOptions{
		DisableContentSha256: true,
		DisableMultipart:     true,
	})
	r.NoError(err)
}

func expectDirectGet(t *testing.T, b backend, bucket, key string, pair s3.CredentialsV4, payload string) {
	t.Helper()
	r := require.New(t)

	requireObjectGET(t.Context(), r, b.address, bucket, key, pair, objectWithPayload(payload))
}
