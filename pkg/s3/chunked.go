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

// Proxy wraps signed PutObject and UploadPart bodies in a SignedStream.
// Authentication supplies the caller's request signature. After routing,
// the S3 client supplies the destination signature. The reader verifies
// each chunk and any signed trailers before re-signing them for storage,
// so Proxy can forward an upload without buffering the whole object.

package s3

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	signedPayload        = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	signedPayloadTrailer = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	chunkSignature       = ";chunk-signature="
	trailerSignature     = "x-amz-trailer-signature:"
	signatureLength      = sha256.Size * 2
	crlf                 = "\r\n"

	// Match the maximum chunk accepted by the MinIO server. Buffer only
	// one frame so the source signature can be checked before any write.
	maxChunkSize   = 16 << 20
	maxTrailerSize = 16 << 10
)

func IsSignedStream(payloadHash string) bool {
	return payloadHash == signedPayload || payloadHash == signedPayloadTrailer
}

// SignedStream verifies and replaces SigV4 signatures without changing the
// encoded length. The header signatures seed independent chains for the
// client and the selected storage.
type SignedStream struct {
	ctx      context.Context
	body     io.ReadCloser
	err      error
	input    *bufio.Reader
	source   *chunkSigner
	target   *chunkSigner
	trailers map[string]struct{}

	frame   []byte
	pending []byte

	decodedRemaining int64
	encodedRemaining int64
	complete         atomic.Bool
	final            bool
}

type chunkSigner struct {
	chunks     *v4.StreamSigner
	time       time.Time
	scope      string
	trailerKey []byte
}

func newChunkSigner(seed SignValues, signedAt time.Time, secret string, trailer bool) (*chunkSigner, error) {
	signature, err := hex.DecodeString(seed.Signature)
	if err != nil || len(signature) != sha256.Size || seed.Credential.Scope.Date.Format(yyyymmdd) != signedAt.Format(yyyymmdd) {
		return nil, fmt.Errorf("%w: invalid streaming signature seed", dom.ErrAuth)
	}

	region := seed.Credential.Scope.Region
	creds := aws.Credentials{SecretAccessKey: secret}
	signer := &chunkSigner{
		chunks: v4.NewStreamSigner(creds, "s3", region, signature),
		time:   signedAt,
		scope:  seed.Credential.GetScope(),
	}
	if trailer {
		signer.trailerKey = SigningKeyV4(secret, signedAt, region)
	}
	return signer, nil
}

// NewSignedStream binds the body to a verified request signature. Resign
// supplies the destination after routing and before the first read.
func NewSignedStream(req *http.Request, seed SignValues, signedAt time.Time, secret string) (*SignedStream, error) {
	length, err := strconv.ParseUint(req.Header.Get(AmzDecodedContentLength), 10, 63)
	if err != nil || len(req.Header.Values(AmzDecodedContentLength)) != 1 {
		return nil, fmt.Errorf("%w: invalid decoded content length", dom.ErrInvalidArg)
	}

	payload := req.Header.Get(AmzContentSha256)
	if !IsSignedStream(payload) || req.Body == nil || req.ContentLength == 0 {
		return nil, fmt.Errorf("%w: missing signed payload", dom.ErrInvalidArg)
	}

	trailers := make(map[string]struct{})
	for _, value := range req.Header.Values(AmzTrailer) {
		for name := range strings.SplitSeq(value, ",") {
			name = strings.ToLower(strings.TrimSpace(name))
			if _, duplicate := trailers[name]; name == "" || duplicate {
				return nil, fmt.Errorf("%w: invalid signed trailer name", dom.ErrInvalidArg)
			}
			trailers[name] = struct{}{}
		}
	}
	withTrailer := payload == signedPayloadTrailer
	if withTrailer != (len(trailers) != 0) {
		return nil, fmt.Errorf("%w: signed trailer declaration does not match the payload", dom.ErrInvalidArg)
	}

	source, err := newChunkSigner(seed, signedAt, secret, withTrailer)
	if err != nil {
		return nil, err
	}
	return &SignedStream{
		ctx:              req.Context(),
		body:             req.Body,
		input:            bufio.NewReader(req.Body),
		source:           source,
		trailers:         trailers,
		decodedRemaining: int64(length),
		encodedRemaining: req.ContentLength,
	}, nil
}

func (s *SignedStream) Resign(headers http.Header, secret string) error {
	seed, err := ParseSignV4(headers.Get(Authorization))
	if err != nil {
		return fmt.Errorf("%w: unable to parse destination signature", dom.ErrInternal)
	}
	when, err := time.Parse(iso8601Format, headers.Get(AmzDate))
	if err != nil {
		return fmt.Errorf("%w: unable to parse destination signing time", dom.ErrInternal)
	}

	s.target, err = newChunkSigner(seed, when, secret, len(s.trailers) != 0)
	return err
}

func (s *SignedStream) Close() error {
	return s.body.Close()
}

// Complete also guards against an HTTP server that replies before reading
// the authenticated final frame.
func (s *SignedStream) Complete() bool {
	return s.complete.Load()
}

func (s *SignedStream) Read(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	if s.final && len(s.pending) == 0 {
		return 0, io.EOF
	}
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	if s.target == nil {
		return 0, fmt.Errorf("%w: missing destination signature", dom.ErrInternal)
	}
	if len(p) == 0 {
		return 0, nil
	}

	if len(s.pending) == 0 {
		if err := s.nextFrame(); err != nil {
			s.err = err
			return 0, err
		}
		s.pending = s.frame
	}

	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	if s.final && len(s.pending) == 0 {
		s.complete.Store(true)
	}
	return n, nil
}

func (s *SignedStream) nextFrame() error {
	payload, signature, err := s.readChunk()
	if err != nil {
		return err
	}
	if err := s.resignChunk(payload, signature); err != nil {
		return err
	}

	s.decodedRemaining -= int64(len(payload))
	if s.encodedRemaining >= 0 {
		s.encodedRemaining -= int64(len(s.frame))
		if s.encodedRemaining < 0 || (s.encodedRemaining == 0) != s.final {
			return fmt.Errorf("%w: signed payload does not match content length", dom.ErrInvalidArg)
		}
	}

	if s.final {
		if _, err := s.input.Peek(1); !errors.Is(err, io.EOF) {
			return fmt.Errorf("%w: unexpected data after final chunk", dom.ErrInvalidArg)
		}
	}
	return nil
}

// readChunk returns the payload and signature as views into the frame.
// The last chunk has an empty payload and may be followed by trailers.
func (s *SignedStream) readChunk() (payload, signature []byte, err error) {
	line, err := s.input.ReadSlice('\n')
	if err != nil || !bytes.HasSuffix(line, []byte(crlf)) {
		return nil, nil, fmt.Errorf("%w: incomplete signed chunk header", dom.ErrInvalidArg)
	}

	sizeHex, signature, ok := bytes.Cut(line[:len(line)-len(crlf)], []byte(chunkSignature))
	size, err := strconv.ParseUint(string(sizeHex), 16, 63)
	if !ok || err != nil || len(signature) != signatureLength {
		return nil, nil, fmt.Errorf("%w: invalid signed chunk header", dom.ErrInvalidArg)
	}

	if size > maxChunkSize || int64(size) > s.decodedRemaining {
		return nil, nil, fmt.Errorf("%w: signed chunk exceeds the allowed size", dom.ErrInvalidArg)
	}

	s.final = size == 0
	if s.final && s.decodedRemaining != 0 {
		return nil, nil, fmt.Errorf("%w: incomplete signed payload", dom.ErrInvalidArg)
	}

	end := len(line) + int(size)
	length := end
	if !s.final || len(s.trailers) == 0 {
		length += len(crlf)
	}
	if s.encodedRemaining >= 0 && int64(length) > s.encodedRemaining {
		return nil, nil, fmt.Errorf("%w: signed chunk exceeds content length", dom.ErrInvalidArg)
	}

	if cap(s.frame) < length {
		s.frame = make([]byte, length)
	}
	s.frame = s.frame[:length]
	copy(s.frame, line)

	if _, err := io.ReadFull(s.input, s.frame[len(line):]); err != nil {
		return nil, nil, fmt.Errorf("%w: incomplete signed chunk", dom.ErrInvalidArg)
	}
	if length != end && string(s.frame[end:]) != crlf {
		return nil, nil, fmt.Errorf("%w: invalid signed chunk terminator", dom.ErrInvalidArg)
	}

	offset := len(sizeHex) + len(chunkSignature)
	return s.frame[len(line):end], s.frame[offset : offset+signatureLength], nil
}

func (s *SignedStream) resignChunk(payload, signature []byte) error {
	// With empty event headers, the AWS SDK signs the same payload and
	// previous signature as an S3 aws-chunked frame.
	incoming, err := s.source.chunks.GetSignature(s.ctx, nil, payload, s.source.time)
	if err != nil {
		return fmt.Errorf("%w: unable to verify signed chunk", dom.ErrAuth)
	}

	var expected [signatureLength]byte
	hex.Encode(expected[:], incoming)
	if !hmac.Equal(signature, expected[:]) {
		return fmt.Errorf("%w: chunk signature does not match", dom.ErrAuth)
	}

	outgoing, err := s.target.chunks.GetSignature(s.ctx, nil, payload, s.target.time)
	if err != nil {
		return fmt.Errorf("%w: unable to sign destination chunk", dom.ErrInternal)
	}
	hex.Encode(signature, outgoing)

	if s.final && len(s.trailers) != 0 {
		return s.resignTrailers(incoming, outgoing)
	}
	return nil
}

// The signed trailer uses the zero chunk's signature and a single hash of
// the LF-delimited trailing headers. It has a different string to sign from
// the data frames. See the S3 SigV4 streaming trailers specification.
func (c *chunkSigner) trailerSignature(lastChunk, digest []byte) string {
	input := strings.Join([]string{
		"AWS4-HMAC-SHA256-TRAILER",
		c.time.Format(iso8601Format),
		c.scope,
		hex.EncodeToString(lastChunk),
		hex.EncodeToString(digest),
	}, "\n")
	return SignatureV4(c.trailerKey, input)
}

func (s *SignedStream) readTrailerHeaders() ([]byte, error) {
	start := len(s.frame)
	var canonical []byte
	for len(s.trailers) != 0 {
		line, err := s.input.ReadSlice('\n')
		if err != nil || len(s.frame)-start+len(line) > maxTrailerSize {
			return nil, fmt.Errorf("%w: incomplete or oversized signed trailer", dom.ErrInvalidArg)
		}
		header := bytes.TrimSuffix(line[:len(line)-1], []byte("\r"))
		name, _, ok := bytes.Cut(header, []byte(":"))
		if _, declared := s.trailers[string(name)]; !ok || !declared || bytes.ContainsRune(header, '\r') {
			return nil, fmt.Errorf("%w: unexpected signed trailer", dom.ErrInvalidArg)
		}

		delete(s.trailers, string(name))
		s.frame = append(s.frame, line...)
		canonical = append(canonical, header...)
		canonical = append(canonical, '\n')
	}

	// The trailer signature follows exactly one CRLF. MinIO includes
	// the optional LF before that delimiter in the last checksum line.
	if !bytes.HasSuffix(s.frame, []byte(crlf)) {
		line, err := s.input.ReadSlice('\n')
		if err != nil || string(line) != crlf {
			return nil, fmt.Errorf("%w: missing signed trailer terminator", dom.ErrInvalidArg)
		}
		s.frame = append(s.frame, line...)
	}
	return canonical, nil
}

func (s *SignedStream) resignTrailers(incoming, outgoing []byte) error {
	canonical, err := s.readTrailerHeaders()
	if err != nil {
		return err
	}

	line, err := s.input.ReadSlice('\n')
	if err != nil || !bytes.HasPrefix(line, []byte(trailerSignature)) || !bytes.HasSuffix(line, []byte(crlf)) {
		return fmt.Errorf("%w: missing trailer signature", dom.ErrInvalidArg)
	}

	signature := line[len(trailerSignature) : len(line)-len(crlf)]
	digest := sha256.Sum256(canonical)
	want := s.source.trailerSignature(incoming, digest[:])
	if !hmac.Equal(signature, []byte(want)) {
		return fmt.Errorf("%w: trailer signature does not match", dom.ErrAuth)
	}

	line, err = s.input.ReadSlice('\n')
	if err != nil || string(line) != crlf {
		return fmt.Errorf("%w: incomplete signed trailer", dom.ErrInvalidArg)
	}

	s.frame = append(s.frame, trailerSignature...)
	s.frame = append(s.frame, s.target.trailerSignature(outgoing, digest[:])...)
	s.frame = append(s.frame, crlf...)
	s.frame = append(s.frame, crlf...)
	return nil
}
