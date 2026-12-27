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

package copy

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"time"
	"unicode/utf8"

	"github.com/secure-io/sio-go"
	"github.com/tink-crypto/tink-go/v2/insecuresecretdataaccess"
	"github.com/tink-crypto/tink-go/v2/key"
	"github.com/tink-crypto/tink-go/v2/keyset"
	"github.com/tink-crypto/tink-go/v2/secretdata"
	"github.com/tink-crypto/tink-go/v2/streamingaead"
	"github.com/tink-crypto/tink-go/v2/streamingaead/aesctrhmac"
	"github.com/tink-crypto/tink-go/v2/streamingaead/aesgcmhkdf"
	"github.com/tink-crypto/tink-go/v2/tink"
	"golang.org/x/crypto/chacha20poly1305"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
)

// Each object identifies its own format so a new Worker can recover a
// bucket without the original replication policy. Only CHRB and the version
// byte are common to all readers. The stream authenticates the entire prefix.

const (
	recordMagic         = "CHRB"
	recordVersion1      = 1
	obfuscatedName      = 0x80                    // High bit of the authenticated v1 cipher byte.
	recordSignatureSize = len(recordMagic) + 1    // Magic and version.
	recordModeSize      = recordSignatureSize + 1 // Includes the cipher and name flag.
	recordPreambleSize  = recordModeSize + 2      // Includes the wrapped key length.
	minPropertiesFrame  = 4 + 1
	dataKeyBytes        = 32
	maxWrappedKey       = 4096
	maxProperties       = 64 << 10
	maxRecordBody       = 1<<51 - maxProperties - 4 // Tink's plaintext limit includes the properties frame.

	recordSegment = 1 << 20
	chachaNonce   = 8
	xchachaNonce  = 20
)

// DataKeys provides a fresh data key and its wrapped form for each new
// encryption stream. Only the wrapped form is stored in the record.
type DataKeys interface {
	Generate(context.Context) ([]byte, string, error)
	Unwrap(context.Context, string) ([]byte, error)
}

type recordID struct {
	encryptedBucket string
	storedKey       string
	cipher          entity.Cipher
	names           *bucketNames
	settings        bool
}

type settingsProperties struct {
	WrappedNameKey string `json:"wrappedNameKey,omitzero"`
}

type backupProperties struct {
	ETag string            `json:"etag"`
	ACL  *dom.ObjectACL    `json:"acl,omitzero"`
	Tags map[string]string `json:"tags,omitempty"`
}

type objectProperties struct {
	Backup             *backupProperties   `json:"backup,omitzero"`
	Settings           *settingsProperties `json:"settings,omitzero"`
	Key                string              `json:"key"`
	NameKey            string              `json:"nameKey,omitzero"`
	Size               *int64              `json:"size"`
	VersionID          string              `json:"versionId,omitzero"`
	LastModified       *time.Time          `json:"lastModified,omitzero"`
	ContentType        *string             `json:"contentType,omitzero"`
	ContentEncoding    *string             `json:"contentEncoding,omitzero"`
	ContentLanguage    *string             `json:"contentLanguage,omitzero"`
	ContentDisposition *string             `json:"contentDisposition,omitzero"`
	CacheControl       *string             `json:"cacheControl,omitzero"`
	Expires            *time.Time          `json:"expires,omitzero"`
	Metadata           map[string]string   `json:"metadata,omitzero"`
}

// The destination needs its properties before initiating an upload.
// Only a successful writeTo authorizes the caller to publish it.
type recordStream struct {
	names      *bucketNames
	properties objectProperties
	writeTo    func(io.Writer) error
}

func (id recordID) encrypt(ctx context.Context, format string, keys DataKeys, props objectProperties, src io.Reader) (*recordStream, error) {
	switch format {
	case entity.FormatChorusV1:
		return id.encryptV1(ctx, keys, props, src)
	default:
		return nil, fmt.Errorf("%w: unsupported encryption format", dom.ErrInvalidArg)
	}
}

func (id recordID) encryptV1(ctx context.Context, keys DataKeys, props objectProperties, src io.Reader) (*recordStream, error) {
	suite, ok := cipherSuites[id.cipher]
	if !ok {
		return nil, fmt.Errorf("%w: unknown backup cipher", dom.ErrInvalidArg)
	}
	if id.names != nil {
		props.NameKey = id.names.wrapped
	}
	if err := id.checkProperties(props); err != nil {
		return nil, err
	}

	header, err := json.Marshal(props)
	if err != nil || len(header) > maxProperties {
		return nil, fmt.Errorf("%w: invalid or oversized backup properties", dom.ErrInvalidArg)
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)))
	frame = append(frame, header...)

	raw, wrapped, err := keys.Generate(ctx)
	if err != nil {
		return nil, err
	}

	var nonce []byte
	if suite.nonceBytes != 0 {
		nonce = make([]byte, suite.nonceBytes)
		rand.Read(nonce)
	}

	code := suite.code
	if id.names != nil {
		code |= obfuscatedName
	}
	prefix, aad, err := id.bindingV1(code, wrapped, nonce)
	if err != nil {
		return nil, err
	}
	cipher, err := suite.cipher(raw, nonce)
	if err != nil {
		return nil, err
	}

	size, err := cipher.size(len(prefix), len(frame), *props.Size)
	if err != nil {
		return nil, err
	}

	return &recordStream{
		properties: objectProperties{
			Key:         id.storedKey,
			Size:        &size,
			ContentType: new("application/octet-stream"),
		},
		writeTo: func(dst io.Writer) error {
			// Tink expects the destination to turn short writes into errors.
			out := io.MultiWriter(dst)
			if _, err := out.Write(prefix); err != nil {
				return err
			}

			writer, err := cipher.writer(out, aad)
			if err != nil {
				return err
			}
			if _, err := writer.Write(frame); err != nil {
				return err
			}

			// Keep io.Copy on Write. SIO's ReadFrom would overwrite the
			// properties already buffered by the frame write.
			if err := copyRecordBody(io.MultiWriter(writer), &recordInput{src: src}, *props.Size); err != nil {
				return err
			}
			return writer.Close()
		},
	}, nil
}

// A bucket can contain ordinary files whose keys resemble obfuscated names.
// Only records with the Chorus prefix need a supported version.
func recordFormat(header []byte) (string, error) {
	if len(header) < recordSignatureSize || string(header[:len(recordMagic)]) != recordMagic {
		return "", nil
	}
	switch version := header[len(recordMagic)]; version {
	case recordVersion1:
		return entity.FormatChorusV1, nil
	default:
		return "", fmt.Errorf("%w: unsupported backup format version %d", dom.ErrInvalidArg, version)
	}
}

func recordHidesName(header [recordModeSize]byte) (bool, error) {
	format, err := recordFormat(header[:])
	if err != nil || format == "" {
		return false, err
	}
	return header[recordSignatureSize]&obfuscatedName != 0, nil
}

func (id recordID) decrypt(ctx context.Context, keys DataKeys, size int64, src io.Reader) (*recordStream, error) {
	input := &recordInput{src: src}
	var signature [recordSignatureSize]byte
	if _, err := io.ReadFull(input, signature[:]); err != nil {
		return nil, err
	}

	format, err := recordFormat(signature[:])
	if err != nil {
		return nil, err
	}
	switch format {
	case entity.FormatChorusV1:
		return id.decryptV1(ctx, keys, size, input)
	default:
		return nil, fmt.Errorf("%w: invalid backup prefix", dom.ErrInvalidArg)
	}
}

func (id recordID) decryptV1(ctx context.Context, keys DataKeys, size int64, input *recordInput) (*recordStream, error) {
	var fields [3]byte
	if _, err := io.ReadFull(input, fields[:]); err != nil {
		return nil, err
	}
	suite, err := cipherSuiteByCode(fields[0] &^ obfuscatedName)
	if err != nil {
		return nil, err
	}

	n := int(binary.BigEndian.Uint16(fields[1:]))
	minimum := recordPreambleSize + n + suite.nonceBytes + suite.headerSize() + minPropertiesFrame + suite.tagSize()
	if n == 0 || n > maxWrappedKey || size < int64(minimum) {
		return nil, fmt.Errorf("%w: invalid backup prefix", dom.ErrInvalidArg)
	}

	envelope := make([]byte, n+suite.nonceBytes)
	if _, err := io.ReadFull(input, envelope); err != nil {
		return nil, err
	}

	wrapped := string(envelope[:n])
	nonce := envelope[n:]
	prefix, aad, err := id.bindingV1(fields[0], wrapped, nonce)
	if err != nil {
		return nil, err
	}

	raw, err := keys.Unwrap(ctx, wrapped)
	if err != nil {
		return nil, err
	}
	cipher, err := suite.cipher(raw, nonce)
	if err != nil {
		return nil, err
	}
	reader, err := cipher.reader(input, aad)
	if err != nil {
		return nil, err
	}

	var length [4]byte
	_, err = io.ReadFull(reader, length[:])
	if input.failure != nil {
		return nil, input.failure
	}
	if err != nil {
		return nil, err
	}

	headerSize := binary.BigEndian.Uint32(length[:])
	if headerSize == 0 || headerSize > maxProperties {
		return nil, fmt.Errorf("%w: invalid backup properties length", dom.ErrInvalidArg)
	}
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(reader, header); err != nil {
		return nil, err
	}

	var props objectProperties
	if err := json.Unmarshal(header, &props, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("%w: invalid backup properties", dom.ErrInvalidArg)
	}
	hidden := fields[0]&obfuscatedName != 0
	if hidden != (props.NameKey != "") {
		return nil, fmt.Errorf("%w: inconsistent backup name mode", dom.ErrInvalidArg)
	}
	if hidden && id.names == nil {
		id.names, err = openBucketNames(ctx, keys, id.encryptedBucket, props.NameKey)
		if err != nil {
			return nil, err
		}
	}
	if err := id.checkProperties(props); err != nil {
		return nil, err
	}

	expected, err := cipher.size(len(prefix), len(length)+len(header), *props.Size)
	if err != nil {
		return nil, err
	}
	if size != expected {
		return nil, fmt.Errorf("%w: unexpected encrypted object size", dom.ErrInvalidArg)
	}

	return &recordStream{
		properties: props,
		names:      id.names,
		writeTo: func(dst io.Writer) error {
			err := copyRecordBody(dst, reader, *props.Size)
			if input.failure != nil {
				return input.failure
			}
			if err != nil {
				return err
			}
			if input.n != size {
				return fmt.Errorf("%w: incomplete encrypted object", dom.ErrInvalidArg)
			}
			return nil
		},
	}, nil
}

func (id recordID) checkProperties(p objectProperties) error {
	if p.Key == "" || len(p.Key) > maxObjectNameBytes || !utf8.ValidString(p.Key) ||
		p.Size == nil || *p.Size < 0 || *p.Size > maxRecordBody {
		return fmt.Errorf("%w: invalid backup object identity or size", dom.ErrInvalidArg)
	}
	if id.settings != (p.Settings != nil) || id.settings && (id.names != nil || p.Backup != nil) {
		return fmt.Errorf("%w: unexpected encrypted record type", dom.ErrInvalidArg)
	}

	stored := p.Key
	if id.names != nil {
		if id.names.bucket != id.encryptedBucket || p.NameKey != id.names.wrapped {
			return fmt.Errorf("%w: inconsistent object name key", dom.ErrInvalidArg)
		}
		stored = id.names.stored(p.Key)
	} else if p.NameKey != "" {
		return fmt.Errorf("%w: unexpected object name key", dom.ErrInvalidArg)
	}
	if stored != id.storedKey {
		return fmt.Errorf("%w: backup object name does not match the stored key", dom.ErrInvalidArg)
	}
	return nil
}

func (id recordID) bindingV1(code byte, wrapped string, nonce []byte) (prefix, aad []byte, err error) {
	if len(wrapped) == 0 || len(wrapped) > maxWrappedKey {
		return nil, nil, fmt.Errorf("%w: invalid wrapped key size", dom.ErrInvalidArg)
	}
	for i := range len(wrapped) {
		if wrapped[i] < '!' || wrapped[i] > '~' {
			return nil, nil, fmt.Errorf("%w: invalid wrapped key", dom.ErrInvalidArg)
		}
	}

	prefix = append([]byte(recordMagic), recordVersion1, code)
	prefix = binary.BigEndian.AppendUint16(prefix, uint16(len(wrapped)))
	prefix = append(prefix, wrapped...)
	prefix = append(prefix, nonce...)

	aad = prefix
	for _, field := range []string{
		id.encryptedBucket,
		id.storedKey,
	} {
		if len(field) == 0 || len(field) > math.MaxUint16 || !utf8.ValidString(field) {
			return nil, nil, fmt.Errorf("%w: invalid backup identity", dom.ErrInvalidArg)
		}
		aad = binary.BigEndian.AppendUint16(aad, uint16(len(field)))
		aad = append(aad, field...)
	}
	return prefix, aad, nil
}

func copyRecordBody(dst io.Writer, src io.Reader, size int64) error {
	// Reading one byte beyond the expected body forces final authentication,
	// including for a zero-byte object.
	n, err := io.Copy(dst, io.LimitReader(src, size+1))
	if err != nil {
		return err
	}
	if n != size {
		return fmt.Errorf("%w: unexpected backup body length", dom.ErrInvalidArg)
	}
	return nil
}

// ReadFull can lose a transport error returned with the requested bytes.
// Tink also treats ErrUnexpectedEOF as the end of a segment.
type recordInput struct {
	src     io.Reader
	n       int64
	failure error
}

func (r *recordInput) Read(p []byte) (int, error) {
	if r.failure != nil {
		return 0, r.failure
	}
	for range 100 {
		n, err := r.src.Read(p)
		if err != nil && !errors.Is(err, io.EOF) {
			r.failure = err
			return 0, err
		}
		if n > 0 || err != nil || len(p) == 0 {
			r.n += int64(n)
			return n, err
		}
	}
	r.failure = io.ErrNoProgress
	return 0, r.failure
}

// Cipher IDs and segment sizes are part of chorus-v1. Existing records depend on both.
type cipherSuite struct {
	code       byte
	aesBytes   int
	ctrHMAC    bool
	nonceBytes int
}

var cipherSuites = map[entity.Cipher]cipherSuite{
	entity.CipherAES256GCMHKDF: {
		code:     2,
		aesBytes: 32,
	},
	entity.CipherAES128GCMHKDF: {
		code:     3,
		aesBytes: 16,
	},
	entity.CipherAES256CTRHMACSHA256: {
		code:     4,
		aesBytes: 32,
		ctrHMAC:  true,
	},
	entity.CipherAES128CTRHMACSHA256: {
		code:     5,
		aesBytes: 16,
		ctrHMAC:  true,
	},
	entity.CipherChaCha20Poly1305: {
		code:       6,
		nonceBytes: chachaNonce,
	},
	entity.CipherXChaCha20Poly1305: {
		code:       7,
		nonceBytes: xchachaNonce,
	},
}

// ValidRecordCipher reports whether name identifies a supported backup cipher.
func ValidRecordCipher(name entity.Cipher) bool {
	_, ok := cipherSuites[name]
	return ok
}

func cipherSuiteByCode(code byte) (cipherSuite, error) {
	for _, f := range cipherSuites {
		if f.code == code {
			return f, nil
		}
	}
	return cipherSuite{}, fmt.Errorf("%w: unknown backup cipher", dom.ErrInvalidArg)
}

func (f cipherSuite) headerSize() int {
	if f.aesBytes == 0 {
		return 0
	}
	// Tink stores a header length, a salt and a seven-byte nonce prefix.
	return 1 + f.aesBytes + 7
}

func (f cipherSuite) tagSize() int {
	if f.ctrHMAC {
		return sha256.Size
	}
	return 16
}

type recordCipher struct {
	suite  cipherSuite
	aes    tink.StreamingAEAD
	chacha *sio.Stream
	nonce  []byte
}

func (f cipherSuite) cipher(raw, nonce []byte) (*recordCipher, error) {
	if len(raw) != dataKeyBytes {
		return nil, fmt.Errorf("%w: invalid backup data key length", dom.ErrInvalidArg)
	}
	if f.aesBytes != 0 {
		aes, err := f.aesCipher(raw)
		if err != nil {
			return nil, err
		}
		return &recordCipher{
			suite: f,
			aes:   aes,
		}, nil
	}

	newCipher := chacha20poly1305.New
	if f.nonceBytes == xchachaNonce {
		newCipher = chacha20poly1305.NewX
	}
	cipher, err := newCipher(raw)
	if err != nil {
		return nil, err
	}
	stream := sio.NewStream(cipher, recordSegment)
	if len(nonce) != stream.NonceSize() {
		return nil, fmt.Errorf("%w: invalid backup nonce size", dom.ErrInvalidArg)
	}
	return &recordCipher{
		suite:  f,
		chacha: stream,
		nonce:  nonce,
	}, nil
}

func (f cipherSuite) aesCipher(raw []byte) (tink.StreamingAEAD, error) {
	k, err := f.aesKey(raw)
	if err != nil {
		return nil, err
	}
	manager := keyset.NewManager()
	id, err := manager.AddKey(k)
	if err != nil {
		return nil, err
	}
	if err := manager.SetPrimary(id); err != nil {
		return nil, err
	}
	handle, err := manager.Handle()
	if err != nil {
		return nil, err
	}
	return streamingaead.New(handle)
}

func (f cipherSuite) aesKey(raw []byte) (key.Key, error) {
	data := secretdata.NewBytesFromData(raw, insecuresecretdataaccess.Token{})
	if f.ctrHMAC {
		params, err := aesctrhmac.NewParameters(aesctrhmac.ParametersOpts{
			KeySizeInBytes:        dataKeyBytes,
			DerivedKeySizeInBytes: f.aesBytes,
			HkdfHashType:          aesctrhmac.SHA256,
			HmacHashType:          aesctrhmac.SHA256,
			HmacTagSizeInBytes:    f.tagSize(),
			SegmentSizeInBytes:    recordSegment,
		})
		if err != nil {
			return nil, err
		}
		return aesctrhmac.NewKey(params, data)
	}
	params, err := aesgcmhkdf.NewParameters(aesgcmhkdf.ParametersOpts{
		KeySizeInBytes:        dataKeyBytes,
		DerivedKeySizeInBytes: f.aesBytes,
		HKDFHashType:          aesgcmhkdf.SHA256,
		SegmentSizeInBytes:    recordSegment,
	})
	if err != nil {
		return nil, err
	}
	return aesgcmhkdf.NewKey(params, data)
}

func (c *recordCipher) size(prefix, frame int, body int64) (int64, error) {
	payload := int64(frame) + body
	if c.chacha != nil {
		overhead := c.chacha.Overhead(payload)
		if overhead <= 0 {
			return 0, fmt.Errorf("%w: invalid backup stream size", dom.ErrInvalidArg)
		}
		return int64(prefix) + payload + overhead, nil
	}
	// Tink counts ciphertext bytes per segment, including the header in
	// the first segment and a tag in every segment.
	payload += int64(c.suite.headerSize())
	tag := int64(c.suite.tagSize())
	capacity := recordSegment - tag
	return int64(prefix) + payload + tag*((payload+capacity-1)/capacity), nil
}

func (c *recordCipher) writer(dst io.Writer, aad []byte) (io.WriteCloser, error) {
	if c.chacha != nil {
		return c.chacha.EncryptWriter(dst, c.nonce, aad), nil
	}
	return c.aes.NewEncryptingWriter(dst, aad)
}

func (c *recordCipher) reader(src io.Reader, aad []byte) (io.Reader, error) {
	if c.chacha != nil {
		return c.chacha.DecryptReader(src, c.nonce, aad), nil
	}
	return c.aes.NewDecryptingReader(src, aad)
}
