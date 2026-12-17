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

// The MinIO SDK signs the same payload twice with different credentials,
// regions and timestamps. These tests compare the bytes from SignedStream
// with the destination stream. Corrupt and truncated inputs check that
// only verified chunks reach the destination.

package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"testing/iotest"
	"time"

	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	sourceStreamKey   = "caller-secret"
	targetStreamKey   = "storage-secret"
	sourceRegion      = "us-east-1"
	targetRegion      = "eu-west-1"
	streamObject      = "http://storage.example.org/bucket/object"
	streamChecksum    = "sOO8/Q=="
	sdkChunkSize      = 64 << 10
	oversizedChunk    = (16 << 20) + 1
	smallRead         = 7
	terminalPrefix    = "0;chunk-signature="
	checksumSignature = "x-amz-trailer-signature:"
	sdkChecksumEnding = "\n\r\n"
)

type streamHash struct {
	hash.Hash
}

func (streamHash) Close() {}

type sdkUpload struct {
	request *http.Request
	body    []byte
	time    time.Time
}

// Use the MinIO writer independently for both wire images. The destination
// changes the seed, region, timestamp and signing key.
func signedUpload(t *testing.T, data []byte, secret string, trailer bool) sdkUpload {
	t.Helper()
	r := require.New(t)
	when := time.Date(2026, time.March, 4, 23, 59, 59, 0, time.UTC)
	region := sourceRegion
	if secret == targetStreamKey {
		region = targetRegion
		when = when.Add(time.Hour)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, streamObject, bytes.NewReader(data))
	if trailer {
		req.Trailer = make(http.Header)
		req.Trailer.Set(AmzChecksumCRC32C, streamChecksum)
	}

	digest := streamHash{Hash: sha256.New()}
	req = signer.StreamingSignV4(req, "access", secret, "", region, int64(len(data)), when, digest)
	body, err := io.ReadAll(req.Body)
	r.NoError(err)
	r.NoError(req.Body.Close())

	// At the receiving end HTTP has already decoded any transfer framing.
	req.ContentLength = int64(len(body))
	return sdkUpload{
		request: req,
		body:    body,
		time:    when,
	}
}

func (u sdkUpload) stream(t *testing.T, destination sdkUpload, key string) *SignedStream {
	t.Helper()
	r := require.New(t)
	seed, err := ParseSignV4(u.request.Header.Get(Authorization))
	r.NoError(err)
	u.request.Body = io.NopCloser(iotest.HalfReader(bytes.NewReader(u.body)))
	body, err := NewSignedStream(u.request, seed, u.time, key)
	r.NoError(err)
	r.NoError(body.Resign(destination.request.Header, targetStreamKey))
	t.Cleanup(func() {
		r.NoError(body.Close())
	})
	return body
}

type streamCase struct {
	name    string
	size    int
	trailer bool
}

func TestSignedStreamMatchesMinIO(t *testing.T) {
	tests := []streamCase{
		{name: "empty"},
		{
			name: "single chunk",
			size: smallRead,
		},
		{
			name: "exact chunk boundary",
			size: sdkChunkSize,
		},
		{
			name: "multiple chunks",
			size: 3*sdkChunkSize + smallRead,
		},
		{
			name:    "signed checksum",
			size:    sdkChunkSize + smallRead,
			trailer: true,
		},
		{
			name:    "checksum on empty object",
			trailer: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			data := bytes.Repeat([]byte("a"), tc.size)
			in := signedUpload(t, data, sourceStreamKey, tc.trailer)
			out := signedUpload(t, data, targetStreamKey, tc.trailer)
			r.NotEqual(in.body, out.body, "an unchanged signature must fail this comparison")

			t.Log("Reading the forwarded stream across header and chunk boundaries")
			body := in.stream(t, out, sourceStreamKey)
			r.False(body.Complete())
			var got bytes.Buffer
			_, err := io.CopyBuffer(smallReadWriter{Writer: &got}, body, make([]byte, smallRead))
			r.NoError(err)
			r.True(body.Complete())
			r.Equal(in.request.ContentLength, int64(got.Len()))
			r.Equal(out.body, got.Bytes())
		})
	}
}

// Hide bytes.Buffer.ReadFrom so CopyBuffer honors the small read size.
type smallReadWriter struct {
	io.Writer
}

func TestSignedStreamChecksumLineEndings(t *testing.T) {
	r := require.New(t)
	data := []byte("with-trailer")
	in := signedUpload(t, data, sourceStreamKey, true)
	out := signedUpload(t, data, targetStreamKey, true)

	t.Log("Receiving standard CRLF after the checksum instead of the SDK's LF and CRLF")
	in.body = bytes.Replace(in.body, []byte(sdkChecksumEnding), []byte("\r\n"), 1)
	in.request.ContentLength = -1
	out.body = bytes.Replace(out.body, []byte(sdkChecksumEnding), []byte("\r\n"), 1)
	body := in.stream(t, out, sourceStreamKey)
	got, err := io.ReadAll(body)
	r.NoError(err)
	r.Equal(out.body, got)
}

type streamFault struct {
	name   string
	change func(*sdkUpload)
	want   error
}

func TestSignedStreamRejectsInvalidFrames(t *testing.T) {
	data := []byte("unchanged payload")
	out := signedUpload(t, data, targetStreamKey, true)
	tests := []streamFault{
		{
			name: "changed data",
			change: func(u *sdkUpload) {
				u.body[bytes.Index(u.body, data)] ^= 1
			},
			want: dom.ErrAuth,
		},
		{
			name: "changed signature",
			change: func(u *sdkUpload) {
				u.body[bytes.IndexByte(u.body, '=')+1] ^= 1
			},
			want: dom.ErrAuth,
		},
		{
			name: "partial data",
			change: func(u *sdkUpload) {
				u.body = u.body[:bytes.Index(u.body, data)+1]
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "missing delimiter",
			change: func(u *sdkUpload) {
				u.body[bytes.IndexByte(u.body, ';')] = ' '
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "malformed chunk ending",
			change: func(u *sdkUpload) {
				u.body[bytes.Index(u.body, data)+len(data)] = '!'
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "excess data",
			change: func(u *sdkUpload) {
				u.request.Header.Set(AmzDecodedContentLength, "1")
			},
			want: dom.ErrInvalidArg,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			in := signedUpload(t, data, sourceStreamKey, true)
			tc.change(&in)

			body := in.stream(t, out, sourceStreamKey)
			got, err := io.ReadAll(body)
			r.ErrorIs(err, tc.want)
			r.Empty(got, "no part of a failed frame may reach the destination")
			r.False(body.Complete())
			_, err = body.Read(make([]byte, smallRead))
			r.ErrorIs(err, tc.want)
			r.NotContains(err.Error(), sourceStreamKey)
		})
	}

	t.Run("oversized chunk", func(t *testing.T) {
		r := require.New(t)
		in := signedUpload(t, data, sourceStreamKey, true)

		t.Log("Only the per-chunk limit can reject this header before reading the payload")
		in.request.ContentLength = -1
		in.request.Header.Set(AmzDecodedContentLength, strconv.Itoa(oversizedChunk))
		size := strconv.FormatInt(oversizedChunk, 16)
		in.body = append([]byte(size), in.body[bytes.IndexByte(in.body, ';'):]...)

		got, err := io.ReadAll(in.stream(t, out, sourceStreamKey))
		r.ErrorIs(err, dom.ErrInvalidArg)
		r.ErrorContains(err, "exceeds the allowed size")
		r.Empty(got)
	})

	t.Run("wrong key", func(t *testing.T) {
		r := require.New(t)
		in := signedUpload(t, data, sourceStreamKey, false)
		got, err := io.ReadAll(in.stream(t, out, targetStreamKey))
		r.ErrorIs(err, dom.ErrAuth)
		r.Empty(got)
	})
}

func TestSignedStreamWithholdsFinalChunk(t *testing.T) {
	r := require.New(t)
	data := []byte("verified payload")
	out := signedUpload(t, data, targetStreamKey, true)
	first := bytes.LastIndex(out.body, []byte(terminalPrefix))
	r.Greater(first, len(data))

	tests := []streamFault{
		{
			name: "no terminal frame",
			change: func(u *sdkUpload) {
				u.body = u.body[:first]
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "invalid final signature",
			change: func(u *sdkUpload) {
				u.body[first+len(terminalPrefix)] ^= 1
			},
			want: dom.ErrAuth,
		},
		{
			name: "changed checksum",
			change: func(u *sdkUpload) {
				u.body[bytes.Index(u.body, []byte(streamChecksum))] ^= 1
			},
			want: dom.ErrAuth,
		},
		{
			name: "altered trailer signature",
			change: func(u *sdkUpload) {
				u.body[bytes.Index(u.body, []byte(checksumSignature))+len(checksumSignature)] ^= 1
			},
			want: dom.ErrAuth,
		},
		{
			name: "missing checksum terminator",
			change: func(u *sdkUpload) {
				u.body = bytes.Replace(u.body, []byte(sdkChecksumEnding), []byte("\n"), 1)
				u.request.ContentLength = -1
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "extra line after checksum",
			change: func(u *sdkUpload) {
				u.body = bytes.Replace(u.body, []byte(sdkChecksumEnding), []byte("\r\n\r\n"), 1)
				u.request.ContentLength = -1
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "wrong trailer header",
			change: func(u *sdkUpload) {
				u.request.Header.Set(AmzTrailer, AmzChecksumSHA256)
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "truncated trailer",
			change: func(u *sdkUpload) {
				u.body = u.body[:len(u.body)-1]
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "bytes after trailer",
			change: func(u *sdkUpload) {
				u.body = append(u.body, 'x')
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "incomplete decoded payload",
			change: func(u *sdkUpload) {
				u.request.Header.Set(AmzDecodedContentLength, strconv.Itoa(len(data)+1))
			},
			want: dom.ErrInvalidArg,
		},
		{
			name: "incomplete encoded payload",
			change: func(u *sdkUpload) {
				u.request.ContentLength++
			},
			want: dom.ErrInvalidArg,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			in := signedUpload(t, data, sourceStreamKey, true)
			tc.change(&in)
			body := in.stream(t, out, sourceStreamKey)

			got, err := io.ReadAll(body)
			r.ErrorIs(err, tc.want)
			r.Equal(out.body[:first], got, "only the verified data frame may have been forwarded")
			r.False(body.Complete())
		})
	}
}

func TestSignedStreamCancellation(t *testing.T) {
	r := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	data := bytes.Repeat([]byte("c"), sdkChunkSize+smallRead)
	in := signedUpload(t, data, sourceStreamKey, false)
	out := signedUpload(t, data, targetStreamKey, false)
	in.request = in.request.WithContext(ctx)
	body := in.stream(t, out, sourceStreamKey)
	first := make([]byte, smallRead)
	_, err := io.ReadFull(body, first)
	r.NoError(err)
	r.Equal(out.body[:smallRead], first)

	cancel()
	_, err = body.Read(first)
	r.ErrorIs(err, context.Canceled)
	r.False(body.Complete())
}

func TestSignedStreamEOF(t *testing.T) {
	r := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	in := signedUpload(t, nil, sourceStreamKey, false)
	out := signedUpload(t, nil, targetStreamKey, false)
	in.request = in.request.WithContext(ctx)
	body := in.stream(t, out, sourceStreamKey)

	t.Log("The transport checks EOF after it has sent the declared content length")
	_, err := io.CopyN(io.Discard, body, in.request.ContentLength)
	r.NoError(err)
	r.True(body.Complete())

	cancel()
	_, err = body.Read(make([]byte, 1))
	r.ErrorIs(err, io.EOF)
}
