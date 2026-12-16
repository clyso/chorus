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

package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"net/http"

	mclient "github.com/minio/minio-go/v7"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/util"
)

func Middleware(conf *Config, credsSvc objstore.CredsService, endpointAddress string) *middleware {
	return &middleware{
		allowV2:     conf.AllowV2Signature,
		custom:      credsSvc.IndexS3Credentials(conf.Custom),
		storageName: conf.UseStorage,
		credsSvc:    credsSvc,
		endpoint:    endpointAddress,
	}
}

type credMeta struct {
	cred s3.CredentialsV4
	user string
}

type middleware struct {
	allowV2     bool
	custom      *objstore.S3CredentialIndex
	storageName string
	credsSvc    objstore.CredsService
	endpoint    string
}

func (m *middleware) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, payloadHash, err := m.isReqAuthenticated(r)
		if err != nil {
			util.WriteError(r.Context(), w, err)
			return
		}
		// The proxy re-signs the request for the storage in pkg/s3client, so the
		// payload hash the signature was verified against must be declared as a
		// header: it is part of the new signature, and the storage would
		// otherwise fall back to sha256("") and reject it.
		r.Header.Set(s3.AmzContentSha256, payloadHash)
		if !isRequestSignatureV4(r) && isRequestPresignedSignatureV4(r) {
			// the presigned query-string auth params were validated:
			// strip them so that the request forwarded to the backend
			// carries only the Authorization header computed by the proxy.
			removePresignParams(r)
		}
		ctx := log.WithUser(r.Context(), user)

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

var authDeniedErr = mclient.ErrorResponse{
	XMLName:    xml.Name{},
	Code:       "InvalidAccessKeyId",
	Message:    "The AWS access key ID that you provided does not exist in our records.",
	StatusCode: http.StatusForbidden,
}

func (m *middleware) getCred(ctx context.Context, accessKey string) (credMeta, error) {
	if m.storageName != "" {
		user, cred, err := m.credsSvc.FindS3Credentials(ctx, m.storageName, accessKey)
		if err == nil {
			return credMeta{
				cred: cred,
				user: user,
			}, nil
		}

		// Only a definite miss can fall through. A matching storage user
		// may have lost access to its signing key during a rotation.
		if !errors.Is(err, dom.ErrNotFound) {
			return credMeta{}, err
		}
	}

	user, cred, err := m.custom.Find(ctx, accessKey)
	if errors.Is(err, dom.ErrNotFound) {
		return credMeta{}, authDeniedErr
	}
	if err != nil {
		return credMeta{}, err
	}
	return credMeta{
		cred: cred,
		user: user,
	}, nil
}

// isReqAuthenticated verifies the request signature and returns the
// authenticated user together with the payload hash the signature was
// verified against.
func (m *middleware) isReqAuthenticated(r *http.Request) (string, string, error) {
	switch {
	case isRequestSignatureV4(r):
		sha256sum := getContentSha256Cksum(r)
		user, err := m.doesSignatureV4Match(sha256sum, r)
		return user, sha256sum, err
	case isRequestPresignedSignatureV4(r):
		return m.doesPresignedSignatureV4Match(r)
	case m.allowV2 && isRequestSignatureV2(r):
		// a V2 signature does not cover the payload
		user, err := m.doesSignatureV2Match(r)
		return user, unsignedPayload, err
	}
	return "", unsignedPayload, mclient.ErrorResponse{
		XMLName:    xml.Name{},
		Code:       "CredentialsNotSupported",
		Message:    "This request does not support given credentials type.",
		BucketName: xctx.GetBucket(r.Context()),
		Key:        xctx.GetObject(r.Context()),
		StatusCode: http.StatusBadRequest,
	}
}

func getContentSha256Cksum(r *http.Request) string {
	var (
		defaultSha256Cksum string
		v                  []string
		ok                 bool
	)
	defaultSha256Cksum = emptySHA256
	v, ok = r.Header[s3.AmzContentSha256]
	if ok {
		return v[0]
	}
	return defaultSha256Cksum
}

// Streaming AWS Signature Version '4' constants.
const (
	emptySHA256            = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	unsignedPayload        = "UNSIGNED-PAYLOAD"
	unsignedPayloadTrailer = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
)

func sumHMAC(key []byte, data []byte) []byte {
	hash := hmac.New(sha256.New, key)
	hash.Write(data)
	return hash.Sum(nil)
}
