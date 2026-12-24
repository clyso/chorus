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
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
)

type Client interface {
	S3() *S3
	AWS() *awss3.Client
	SNS() *sns.Client
	Do(req *http.Request) (*http.Response, bool, error)
	// Capabilities are detected once, when the client is created.
	Capabilities() Capabilities
	// SupportsObjectTags asks the storage with a request for the object, which may not exist, until the answer is known.
	SupportsObjectTags(ctx context.Context, bucket, object string) (bool, error)
}

type client struct {
	metricsSvc  metrics.Service
	c           *http.Client
	mc          *S3
	aws         *awss3.Client
	sns         *sns.Client
	objectTags  atomic.Pointer[bool]
	cred        s3.CredentialsV4
	storageName string
	userName    string
	caps        Capabilities
	conf        s3.StorageAddress
}

func NewClient(ctx context.Context, metricsSvc metrics.Service, storageConf s3.StorageAddress, cred s3.CredentialsV4, storageName, userName string) (Client, error) {
	c := &client{
		c: &http.Client{
			Timeout: storageConf.HttpTimeout,
		},
		conf:        storageConf,
		storageName: storageName,
		userName:    userName,
		cred:        cred,
		metricsSvc:  metricsSvc,
	}
	host := strings.TrimPrefix(storageConf.Address, "http://")
	host = strings.TrimPrefix(host, "https://")

	mc, err := mclient.New(host, &mclient.Options{
		Creds:  credentials.NewStaticV4(c.cred.AccessKeyID, c.cred.SecretAccessKey, ""),
		Secure: storageConf.IsSecure,
		// Without a region minio looks it up with GetBucketLocation signed with us-east-1,
		// which providers validating the credential scope reject. Empty keeps the lookup.
		Region: storageConf.DefaultRegion,
	})
	if err != nil {
		return nil, err
	}
	c.mc = newMinioClient(storageName, userName, mc, metricsSvc)
	if err = isOnline(ctx, c); err != nil {
		return nil, fmt.Errorf("unable to verify access to S3 storage %q for user %q: %w", storageName, userName, err)
	}

	c.aws = NewAWSClient(storageConf, cred, awss3.WithAPIOptions(c.instrumentAWS))
	c.sns = sns.New(sns.Options{
		BaseEndpoint: aws.String(awsEndpoint(storageConf)),
		Credentials:  awscredentials.NewStaticCredentialsProvider(cred.AccessKeyID, cred.SecretAccessKey, ""),
		Region:       "default",
	})
	c.caps = c.detectCapabilities(ctx)

	return c, nil
}

func isOnline(ctx context.Context, c *client) error {
	// Not GetBucketLocation: with a configured region minio-go answers it without a request.
	_, err := c.mc.GetBucketVersioning(ctx, "probe-health-test")
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// Storage error messages can echo credentials. Only report the status
	// and known error codes when the endpoint rejected the probe.
	errResp, ok := errors.AsType[mclient.ErrorResponse](err)
	if !ok {
		// MinIO validates the endpoint during construction. A probe can
		// still fail in transit or while decoding a successful response.
		// Decoder errors may contain arbitrary text from that response.
		return fmt.Errorf("%w: unable to complete the S3 probe", dom.ErrStorageUnavailable)
	}
	if errResp.StatusCode == http.StatusBadGateway {
		return fmt.Errorf("%w: S3 gateway returned HTTP %d", dom.ErrStorageUnavailable, errResp.StatusCode)
	}

	switch errResp.Code {
	case "":
		return fmt.Errorf("%w: invalid S3 response with HTTP %d", dom.ErrStorageUnavailable, errResp.StatusCode)
	case "InvalidAccessKeyId", "SignatureDoesNotMatch":
		// During rotation the storage and the credential source can change
		// at different times. The next task attempt will look up the pair again.
		return fmt.Errorf("%w: S3 rejected the credentials with HTTP %d (%s)", dom.ErrCredentialsUnavailable, errResp.StatusCode, errResp.Code)
	case "AuthorizationHeaderMalformed":
		return fmt.Errorf("S3 rejected the request with HTTP %d (%s)", errResp.StatusCode, errResp.Code)
	}
	// any other S3 error response (NoSuchBucket, AccessDenied, NotImplemented, ...) means the storage is up
	return nil
}

func (c *client) SNS() *sns.Client {
	return c.sns
}

func (c *client) AWS() *awss3.Client {
	return c.aws
}

func (c *client) S3() *S3 {
	return c.mc
}

func (c *client) Capabilities() Capabilities {
	return c.caps
}
