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

package s3client

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/s3"
)

// The SDK counts the initial request as an attempt in addition to three retries.
const awsMaxAttempts = 4

// NewAWSClient uses the storage endpoint for S3 operations that require the AWS SDK.
func NewAWSClient(conf s3.StorageAddress, cred s3.CredentialsV4, options ...func(*awss3.Options)) *awss3.Client {
	return awss3.New(awss3.Options{
		BaseEndpoint: aws.String(awsEndpoint(conf)),
		Credentials:  credentials.NewStaticCredentialsProvider(cred.AccessKeyID, cred.SecretAccessKey, ""),
		HTTPClient:   &http.Client{Timeout: conf.HttpTimeout},
		Region:       signingRegion(conf),
		Retryer: retry.NewStandard(func(policy *retry.StandardOptions) {
			// The registry shares this client across tasks. Each task had its own
			// retry budget in v1, even after an extended storage outage.
			policy.MaxAttempts = awsMaxAttempts
			policy.RateLimiter = ratelimit.None
			policy.Retryables = append(policy.Retryables, retry.IsErrorRetryableFunc(retryIncompleteResponse))
		}),
		UsePathStyle: true,
	}, options...)
}

func awsEndpoint(conf s3.StorageAddress) string {
	if strings.HasPrefix(conf.Address, "https://") || strings.HasPrefix(conf.Address, "http://") {
		return conf.Address
	}

	endpoint := url.URL{
		Scheme: "http",
		Host:   conf.Address,
	}
	if conf.IsSecure {
		endpoint.Scheme = "https"
	}
	return endpoint.String()
}

// signingRegion is the SigV4 region of requests to the storage. Some S3 providers
// validate the credential scope and reject any region but their own
// (AuthorizationHeaderMalformed), so the configured default region is used.
// Empty keeps the previous us-east-1.
func signingRegion(conf s3.StorageAddress) string {
	if conf.DefaultRegion != "" {
		return conf.DefaultRegion
	}
	return "us-east-1"
}

// AwsErrRetry reports whether the Worker can try again with a fresh task context.
func AwsErrRetry(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	if retryIncompleteResponse(err).Bool() {
		return true
	}

	return retry.IsErrorRetryables(retry.DefaultRetryables).IsErrorRetryable(err).Bool()
}

// A successful status with a truncated ACL still leaves the policy unknown.
// The SDK and the Worker must both retry this read before advancing the version.
func retryIncompleteResponse(err error) aws.Ternary {
	if _, ok := errors.AsType[*smithy.DeserializationError](err); !ok {
		return aws.UnknownTernary
	}

	response, ok := errors.AsType[*smithyhttp.ResponseError](err)
	if !ok || response.HTTPStatusCode() != http.StatusOK {
		return aws.UnknownTernary
	}
	return aws.TrueTernary
}

// Count the SDK operation once, including all of its HTTP attempts in the same span.
func (c *client) instrumentAWS(stack *middleware.Stack) error {
	operation := stack.ID()
	observe := middleware.InitializeMiddlewareFunc("ChorusS3", func(
		ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler,
	) (middleware.InitializeOutput, middleware.Metadata, error) {
		ctx, span := otel.Tracer("").Start(ctx, operation)
		span.SetAttributes(attribute.String("storage", c.storageName), attribute.String("user", c.userName))
		defer span.End()
		defer c.metricsSvc.Count(xctx.GetFlow(ctx), c.storageName, operation)

		return next.HandleInitialize(ctx, in)
	})

	return stack.Initialize.Add(observe, middleware.Before)
}
