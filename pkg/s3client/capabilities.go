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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/s3"
)

const (
	rgwUserInfoPath     = "/admin/user"
	rgwUserInfoAttempts = 2
	rgwUserInfoTimeout  = 3 * time.Second / rgwUserInfoAttempts
	rgwUserInfoMaxBytes = 1 << 20
)

// The zero value of Capabilities means that nothing is known, and callers must treat it as an ordinary S3 user.
type Capabilities struct {
	// RGWUserID is the RGW user the credentials belong to, as "<tenant>$<user>" for a user with a tenant.
	// Can be empty: only users that may read the admin ops API can look themselves up.
	RGWUserID string
	// RGW ignores rgwx-* parameters, such as owner or version ID, from any other user without an error.
	SystemUser bool
}

// The response also contains the user's secret keys: never log it.
type rgwUserInfo struct {
	Tenant string `json:"tenant"`
	UserID string `json:"user_id"`
	System bool   `json:"system"`
}

// detectCapabilities never fails: credentials without access to the admin ops API are valid.
func (c *client) detectCapabilities(ctx context.Context) Capabilities {
	if c.conf.Provider != s3.ProviderCeph {
		return Capabilities{}
	}
	logger := zerolog.Ctx(ctx).With().Str("storage", c.storageName).Str("user", c.userName).Logger()

	var info *rgwUserInfo
	var err error
	for range rgwUserInfoAttempts {
		var retry bool
		info, retry, err = c.getRGWUserInfo(ctx)
		if !retry {
			break
		}
	}
	if err != nil {
		logger.Info().Str("reason", err.Error()).Msg("RGW user info is not available: credentials are used as an ordinary S3 user")
		return Capabilities{}
	}

	res := Capabilities{RGWUserID: info.UserID, SystemUser: info.System}
	if info.Tenant != "" {
		res.RGWUserID = info.Tenant + "$" + info.UserID
	}
	logger.Info().Str("rgw_user_id", res.RGWUserID).Bool("system_user", res.SystemUser).Msg("RGW user detected")
	return res
}

// Not a part of Capabilities: a bucket is needed to find it out.
// A write does not tell it, Garage ignores the tags of a new object without an error.
func (c *client) SupportsObjectTags(ctx context.Context, bucket, object string) (bool, error) {
	if known := c.objectTags.Load(); known != nil {
		return *known, nil
	}
	_, err := c.aws.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: &bucket, Key: &object})
	if AwsErrRetry(err) {
		return false, fmt.Errorf("unable to check if storage %q supports object tags: %w", c.storageName, err)
	}
	status := http.StatusOK
	if resp, ok := errors.AsType[*smithyhttp.ResponseError](err); ok {
		status = resp.HTTPStatusCode()
	}
	isSupported := status != http.StatusNotImplemented
	// a missing bucket can be reported before the storage looks at the operation
	apiErr, ok := errors.AsType[smithy.APIError](err)
	isBucketMissing := ok && apiErr.ErrorCode() == "NoSuchBucket"
	if err == nil || !isSupported || status == http.StatusNotFound && !isBucketMissing {
		c.objectTags.Store(&isSupported)
	}
	return isSupported, nil
}

// RGW allows the lookup to system users without any admin caps. go-ceph does not expose the system flag.
// The second result tells whether the error can be temporary.
func (c *client) getRGWUserInfo(ctx context.Context) (*rgwUserInfo, bool, error) {
	// The client outlives the request that created it, so a disconnected
	// caller must not leave a system user undetected.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rgwUserInfoTimeout)
	defer cancel()

	query := url.Values{
		"access-key": {c.cred.AccessKeyID},
		"format":     {"json"},
	}
	endpoint, err := url.JoinPath(awsEndpoint(c.conf), rgwUserInfoPath)
	if err != nil {
		return nil, false, errors.New("invalid storage address")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return nil, false, errors.New("invalid admin ops API URL")
	}
	req, err = signV4(*req, c.cred.AccessKeyID, c.cred.SecretAccessKey, "", signingRegion(c.conf))
	if err != nil {
		return nil, false, errors.New("unable to sign the request")
	}

	resp, err := c.c.Do(req)
	if err != nil {
		// url.Error prints the URL with the access key.
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			err = urlErr.Err
		}
		return nil, true, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode >= http.StatusInternalServerError, fmt.Errorf("admin ops API returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, rgwUserInfoMaxBytes))
	if err != nil {
		return nil, true, fmt.Errorf("unable to read the response: %w", err)
	}
	var info rgwUserInfo
	if err := json.Unmarshal(body, &info); err != nil || info.UserID == "" {
		return nil, false, errors.New("unexpected admin ops API response")
	}
	return &info, false, nil
}
