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

// These tests send SigV4 uploads through Proxy to MinIO. The transport
// checks which signing mode the SDK used for single and multipart uploads.
// Reading the objects back verifies the stored data. A corrupt final
// signature must leave no object behind.

package minio

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	mcredentials "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/test/app"
)

const (
	smallUpload      = 1000
	multiChunkUpload = 200 << 10
	minimumPartSize  = 5 << 20
	signedPayload    = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	signedTrailer    = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
)

// Keep the assertions independent of the SDK's choice of signing mode.
type uploadTransport struct {
	transport       *http.Transport
	chunks          atomic.Int32
	trailers        atomic.Int32
	damageSignature bool
}

func newUploadTransport(t *testing.T) *uploadTransport {
	t.Helper()
	r := require.New(t)
	transport, err := mclient.DefaultTransport(false)
	r.NoError(err)
	t.Cleanup(transport.CloseIdleConnections)
	return &uploadTransport{transport: transport}
}

func (tr *uploadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	switch req.Header.Get(s3.AmzContentSha256) {
	case signedPayload:
		tr.chunks.Add(1)
	case signedTrailer:
		tr.trailers.Add(1)
	}

	if tr.damageSignature && req.Method == http.MethodPut {
		defer req.Body.Close()
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		// The zero-length chunk ends with its signature and two CRLFs.
		end, ok := bytes.CutSuffix(body, []byte("\r\n\r\n"))
		if !ok || len(end) == 0 {
			return nil, fmt.Errorf("missing signed terminal chunk")
		}
		lastDigit := len(end) - 1
		if body[lastDigit] == '0' {
			body[lastDigit] = '1'
		} else {
			body[lastDigit] = '0'
		}
		req = req.Clone(req.Context())
		req.Body = io.NopCloser(bytes.NewReader(body))
	}
	return tr.transport.RoundTrip(req)
}

func uploadBytes(t *testing.T, size int) []byte {
	t.Helper()
	r := require.New(t)
	data := make([]byte, size)
	_, err := rand.Read(data)
	r.NoError(err)
	return data
}

func TestProxyStreamingSignature(t *testing.T) {
	r := require.New(t)
	pc, err := app.DeepCopyStruct(proxyConf)
	r.NoError(err)
	inbound := s3.CredentialsV4{
		AccessKeyID:     rand.Text(),
		SecretAccessKey: rand.Text(),
	}
	pc.Auth.Custom = map[string]s3.CredentialsV4{user: inbound}
	e := app.SetupChorus(t, workerConf, pc)

	transport := newUploadTransport(t)
	client, err := mclient.New(e.ProxyAddr, &mclient.Options{
		Creds:      mcredentials.NewStaticV4(storageCreds.AccessKeyID, storageCreds.SecretAccessKey, ""),
		MaxRetries: 1,
		Transport:  transport,
	})
	r.NoError(err)

	bucket := bucketName("streaming-upload")
	r.NoError(client.MakeBucket(t.Context(), bucket, mclient.MakeBucketOptions{}))

	tests := []streamingObject{
		{
			name: "small",
			size: smallUpload,
		},
		{
			name: "multiple-chunks",
			size: multiChunkUpload,
		},
		{
			name: "empty",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			data := uploadBytes(t, tc.size)
			before := transport.chunks.Load()

			t.Log("Uploading through Proxy and reading the stored bytes from both endpoints")
			_, err := client.PutObject(t.Context(), bucket, tc.name, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
			r.NoError(err)
			r.Greater(transport.chunks.Load(), before)
			r.Equal(data, readObject(t, client, bucket, tc.name))
			r.Equal(data, readObject(t, minioClient, bucket, tc.name))
		})
	}

	t.Run("signed parts", func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		core := mclient.Core{Client: client}
		object := "multipart"
		data := uploadBytes(t, minimumPartSize+smallUpload)
		before := transport.chunks.Load()

		t.Log("Signing two UploadPart requests and completing with their returned ETags")
		id, err := core.NewMultipartUpload(ctx, bucket, object, mclient.PutObjectOptions{})
		r.NoError(err)
		var parts []mclient.CompletePart
		for i, partData := range [][]byte{
			data[:minimumPartSize],
			data[minimumPartSize:],
		} {
			part, err := core.PutObjectPart(ctx, bucket, object, id, i+1, bytes.NewReader(partData), int64(len(partData)), mclient.PutObjectPartOptions{})
			r.NoError(err)
			parts = append(parts, mclient.CompletePart{
				PartNumber: part.PartNumber,
				ETag:       part.ETag,
			})
		}
		_, err = core.CompleteMultipartUpload(ctx, bucket, object, id, parts, mclient.PutObjectOptions{})
		r.NoError(err)
		r.EqualValues(len(parts), transport.chunks.Load()-before)
		r.Equal(data, readObject(t, minioClient, bucket, object))
	})

	t.Run("signed part checksums", func(t *testing.T) {
		r := require.New(t)
		checked, err := mclient.New(e.ProxyAddr, &mclient.Options{
			Creds:           mcredentials.NewStaticV4(inbound.AccessKeyID, inbound.SecretAccessKey, ""),
			MaxRetries:      1,
			Transport:       transport,
			TrailingHeaders: true,
		})
		r.NoError(err)

		t.Log("Verifying signed checksum trailers with separate client and destination keys")
		object := "trailer"
		data := uploadBytes(t, minimumPartSize+smallUpload)
		before := transport.trailers.Load()
		_, err = checked.PutObject(t.Context(), bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{
			PartSize: minimumPartSize,
		})
		r.NoError(err)
		r.EqualValues(2, transport.trailers.Load()-before)
		r.Equal(data, readObject(t, checked, bucket, object))
		r.Equal(data, readObject(t, minioClient, bucket, object))
	})

	t.Run("invalid terminal signature", func(t *testing.T) {
		r := require.New(t)
		transport := newUploadTransport(t)
		transport.damageSignature = true
		broken, err := mclient.New(e.ProxyAddr, &mclient.Options{
			Creds:      mcredentials.NewStaticV4(storageCreds.AccessKeyID, storageCreds.SecretAccessKey, ""),
			MaxRetries: 1,
			Transport:  transport,
		})
		r.NoError(err)

		t.Log("A bad final signature must leave no object on MinIO")
		data := uploadBytes(t, multiChunkUpload)
		object := "corrupt"
		_, err = broken.PutObject(t.Context(), bucket, object, bytes.NewReader(data), int64(len(data)), mclient.PutObjectOptions{})
		r.Error(err)
		r.Equal(http.StatusForbidden, mclient.ToErrorResponse(err).StatusCode)
		_, err = minioClient.StatObject(t.Context(), bucket, object, mclient.StatObjectOptions{})
		r.Error(err)
		r.Equal("NoSuchKey", mclient.ToErrorResponse(err).Code)
	})
}

type streamingObject struct {
	name string
	size int
}
