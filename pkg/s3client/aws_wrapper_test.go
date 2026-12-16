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

package s3client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
)

const (
	awsTestStorage  = "regional"
	awsTestRegion   = "eu-central-1"
	awsTestBucket   = "chorus-test"
	awsTestTimeout  = 5 * time.Second
	awsTestAttempts = 4
)

type awsOperation struct {
	flow    xctx.Flow
	storage string
	method  string
}

type awsMetrics struct {
	metrics.Service
	operations []awsOperation
}

func (m *awsMetrics) Count(flow xctx.Flow, storage, method string) {
	m.operations = append(m.operations, awsOperation{
		flow:    flow,
		storage: storage,
		method:  method,
	})
}

func TestAWSRetryAtQueueBoundary(t *testing.T) {
	r := require.New(t)

	// The SDK stops on cancellation. A Worker can retry the task with a fresh context.
	r.True(AwsErrRetry(fmt.Errorf("request canceled: %w", context.Canceled)))
	r.True(AwsErrRetry(context.DeadlineExceeded))
	r.True(AwsErrRetry(&smithy.GenericAPIError{Code: "SlowDown"}))

	r.False(AwsErrRetry(&smithy.GenericAPIError{Code: "AccessDenied"}))
	r.False(AwsErrRetry(nil))
}

type aclReply struct {
	name           string
	body           string
	status         int
	short          bool
	retry          bool
	recoverOnRetry bool
}

func TestAWSRetriesIncompleteACLRead(t *testing.T) {
	cases := []aclReply{
		{
			name:   "short HTTP response",
			body:   "<AccessControlPolicy/>",
			status: http.StatusOK,
			short:  true,
			retry:  true,
		},
		{
			name:   "incomplete XML received in full",
			body:   "<AccessControlPolicy><Owner>",
			status: http.StatusOK,
			retry:  true,
		},
		{
			name:           "second response has complete XML",
			body:           "<AccessControlPolicy><Owner>",
			status:         http.StatusOK,
			recoverOnRetry: true,
		},
		{
			name:   "terminal denial",
			body:   "<Error><Code>AccessDenied</Code></Error>",
			status: http.StatusForbidden,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)

			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if attempts.Add(1) > 1 && tc.recoverOnRetry {
					if _, err := io.WriteString(w, "<AccessControlPolicy><Owner><ID>owner</ID></Owner></AccessControlPolicy>"); err != nil {
						t.Errorf("unable to complete the ACL response: %v", err)
					}
					return
				}

				if tc.short {
					w.Header().Set("Content-Length", strconv.Itoa(len(tc.body)+1))
				}
				w.WriteHeader(tc.status)
				if _, err := io.WriteString(w, tc.body); err != nil {
					t.Errorf("unable to send the ACL response: %v", err)
				}
			}))
			t.Cleanup(server.Close)

			client := NewAWSClient(s3.StorageAddress{
				Address:     server.URL,
				HttpTimeout: awsTestTimeout,
			}, s3.CredentialsV4{
				AccessKeyID:     "test-id",
				SecretAccessKey: "test-key",
			})

			policy, err := client.GetObjectAcl(t.Context(), &awss3.GetObjectAclInput{
				Bucket: aws.String(awsTestBucket),
				Key:    aws.String("object"),
			})
			if tc.recoverOnRetry {
				r.NoError(err)
				r.EqualValues(2, attempts.Load())
				r.NotNil(policy.Owner)
				r.Equal("owner", aws.ToString(policy.Owner.ID))
				return
			}

			r.Error(err)
			if tc.retry {
				r.EqualValues(awsTestAttempts, attempts.Load())
			} else {
				r.EqualValues(1, attempts.Load())
			}
			if tc.short {
				r.ErrorIs(err, io.ErrUnexpectedEOF)
			}
			r.Equal(tc.retry, AwsErrRetry(err))
		})
	}
}

func TestAWSRetryBudgetIsPerOperation(t *testing.T) {
	r := require.New(t)
	client := NewAWSClient(s3.StorageAddress{Address: "example.org"}, s3.CredentialsV4{})
	policy := client.Options().Retryer
	r.Equal(awsTestAttempts, policy.MaxAttempts())

	t.Log("Simulating enough failed operations to exhaust the default client-wide retry quota")
	failure := &smithy.GenericAPIError{Code: "InternalError"}
	for range retry.DefaultRetryRateTokens + 1 {
		release, err := policy.GetRetryToken(t.Context(), failure)
		r.NoError(err, "previous jobs must not consume the next job's retry budget")
		r.NoError(release(failure))
	}
}

func TestAWSServiceEndpoints(t *testing.T) {
	r := require.New(t)
	ctx := xctx.SetFlow(t.Context(), xctx.Migration)
	var attempts atomic.Int32
	s3Request := make(chan *http.Request, 1)
	snsRequest := make(chan *http.Request, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var response string
		switch req.Method {
		case http.MethodHead:
			// Three transient failures exercise the last attempt before the Worker takes over.
			if attempts.Add(1) < awsTestAttempts {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			s3Request <- req
			return
		case http.MethodPost:
			snsRequest <- req
			response = "<ListTopicsResponse><ListTopicsResult/></ListTopicsResponse>"
		case http.MethodGet:
			// MinIO probes the storage before the other SDK clients are constructed.
			response = "<VersioningConfiguration/>"
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		if _, err := io.WriteString(w, response); err != nil {
			t.Errorf("unable to send the test service response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	address := s3.StorageAddress{
		Address:       server.URL,
		DefaultRegion: awsTestRegion,
		HttpTimeout:   awsTestTimeout,
	}
	pair := s3.CredentialsV4{
		AccessKeyID:     "test-id",
		SecretAccessKey: "test-key",
	}
	recorder := &awsMetrics{Service: metrics.NewS3Service(false)}
	clients, err := NewClient(ctx, recorder, address, pair, awsTestStorage, "user")
	r.NoError(err)

	t.Log("Checking path-style S3 signing and one operation count across SDK retries")
	recorder.operations = nil
	_, err = clients.AWS().HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(awsTestBucket)})
	r.NoError(err)
	r.EqualValues(awsTestAttempts, attempts.Load())
	r.Len(s3Request, 1)

	req := <-s3Request
	r.Equal(server.Listener.Addr().String(), req.Host)
	r.Equal("/chorus-test", req.URL.Path)
	r.Contains(req.Header.Get("Authorization"), "/eu-central-1/s3/aws4_request")

	r.Equal([]awsOperation{{
		flow:    xctx.Migration,
		storage: awsTestStorage,
		method:  s3.HeadBucket.String(),
	}}, recorder.operations)

	t.Log("Checking that SNS uses the configured storage endpoint and its original region")
	_, err = clients.SNS().ListTopics(ctx, &sns.ListTopicsInput{})
	r.NoError(err)
	r.Len(snsRequest, 1)

	req = <-snsRequest
	r.Equal(server.Listener.Addr().String(), req.Host)
	r.Contains(req.Header.Get("Authorization"), "/default/sns/aws4_request")
}

func TestAWSClientDefaults(t *testing.T) {
	r := require.New(t)
	conf := s3.StorageAddress{
		Address:     "storage.example.org:9000",
		HttpTimeout: awsTestTimeout,
		IsSecure:    true,
	}

	options := NewAWSClient(conf, s3.CredentialsV4{}).Options()
	r.Equal("https://storage.example.org:9000", aws.ToString(options.BaseEndpoint))
	r.Equal("us-east-1", options.Region)
	r.Equal(awsTestTimeout, options.HTTPClient.(*http.Client).Timeout)
	r.True(options.UsePathStyle)

	conf.IsSecure = false
	options = NewAWSClient(conf, s3.CredentialsV4{}).Options()
	r.Equal("http://storage.example.org:9000", aws.ToString(options.BaseEndpoint))

	conf.Address = "http-storage.example.org:9000"
	options = NewAWSClient(conf, s3.CredentialsV4{}).Options()
	r.Equal("http://http-storage.example.org:9000", aws.ToString(options.BaseEndpoint))
}
