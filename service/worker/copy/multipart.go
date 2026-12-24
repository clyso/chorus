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
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/tags"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/s3client"
)

const (
	partAttempts = 3
	listPageSize = 1000
	abortTimeout = 30 * time.Second
)

var (
	errSourceChanged     = errors.New("source object changed during copy")
	errSourceRead        = errors.New("unable to read source object")
	errSourceCut         = errors.New("source response ended early")
	errLayoutUnsupported = errors.New("source part layout cannot be reproduced")
	errUploadUnverified  = errors.New("resumed upload does not match the source")
)

const partRetryDelay = 500 * time.Millisecond

// source is the object version the copy reads. Every read is pinned to it by ETag or version.
type source struct {
	client  s3client.Client
	bucket  string
	name    string
	version string
	etag    string
	size    int64
}

func (s source) getOptions() minio.GetObjectOptions {
	opts := minio.GetObjectOptions{VersionID: s.version}
	if s.version == "" {
		// SetMatchETag only fails on an empty ETag
		_ = opts.SetMatchETag(s.etag)
	}
	return opts
}

// get reads the source with a single request. Not every storage applies
// If-Match on GET, so the response ETag is checked too.
func (s source) get(ctx context.Context, opts minio.GetObjectOptions) (io.ReadCloser, minio.ObjectInfo, http.Header, error) {
	body, info, header, err := s.client.S3().GetObjectStream(ctx, s.bucket, s.name, opts)
	if err != nil {
		var errResp minio.ErrorResponse
		if opts.PartNumber > 0 && errors.As(err, &errResp) && partNumberRejected(errResp.StatusCode) {
			return nil, minio.ObjectInfo{}, nil, fmt.Errorf("%w: %w", errLayoutUnsupported, err)
		}
		return nil, minio.ObjectInfo{}, nil, sourceErr(err)
	}
	if err := s.checkETag(info.ETag, opts.PartNumber > 0); err != nil {
		body.Close()
		return nil, minio.ObjectInfo{}, nil, err
	}
	return body, info, header, nil
}

// Ceph RGW before v21 answers a part read with the ETag of the part, which is
// never a multipart ETag; such a read is pinned only by If-Match or the version ID.
func (s source) checkETag(etag string, partRead bool) error {
	etag = strings.Trim(etag, `"`)
	if etag == s.etag || partRead && etagPartsCount(etag) == 0 {
		return nil
	}
	return fmt.Errorf("%w: ETag %q, expected %q", errSourceChanged, etag, s.etag)
}

func sourceErr(err error) error {
	switch {
	case isNotFound(err):
		return dom.ErrNotFound
	case isPreconditionFailed(err):
		return fmt.Errorf("%w: %w", errSourceChanged, err)
	}
	return fmt.Errorf("%w: %w", errSourceRead, err)
}

func partNumberRejected(status int) bool {
	switch status {
	case http.StatusForbidden, http.StatusNotFound, http.StatusRequestTimeout,
		http.StatusPreconditionFailed, http.StatusTooManyRequests:
		return false
	}
	return status == http.StatusNotImplemented || status >= http.StatusBadRequest && status < http.StatusInternalServerError
}

// Storages that do not serve single parts with ?partNumber answer with the whole object and no parts count.
func (s source) probeParts(ctx context.Context, l layout) (layout, error) {
	input := &awss3.HeadObjectInput{
		Bucket:     &s.bucket,
		Key:        &s.name,
		PartNumber: aws.Int32(1),
	}
	if s.version != "" {
		input.VersionId = &s.version
	} else {
		input.IfMatch = aws.String(`"` + s.etag + `"`)
	}
	out, err := s.client.AWS().HeadObject(ctx, input)
	if err != nil {
		var respErr *smithyhttp.ResponseError
		if errors.As(err, &respErr) {
			switch status := respErr.HTTPStatusCode(); {
			case status == http.StatusNotFound:
				return layout{}, dom.ErrNotFound
			case status == http.StatusPreconditionFailed:
				return layout{}, fmt.Errorf("%w: %w", errSourceChanged, err)
			case partNumberRejected(status):
				zerolog.Ctx(ctx).Info().Err(err).Msg("source does not serve reads by part number")
				return rangeLayout(s.size)
			}
		}
		return layout{}, fmt.Errorf("%w: unable to get the first part: %w", errSourceRead, err)
	}
	if err := s.checkETag(aws.ToString(out.ETag), true); err != nil {
		return layout{}, err
	}
	if int(aws.ToInt32(out.PartsCount)) != l.parts || !l.fitsPartLimits(1, aws.ToInt64(out.ContentLength)) {
		return rangeLayout(s.size)
	}
	return l, nil
}

type multipartCopy struct {
	src    source
	dst    s3client.Client
	bucket string
	name   string
	layout layout
	opts   minio.PutObjectOptions
	// clientsUpload tells whether clients may upload to the destination object too.
	clientsUpload   func(ctx context.Context) (bool, error)
	resume          Resume
	partConcurrency int
	// resumed is true if the object was completed from an upload of an earlier attempt.
	resumed bool
}

type upload struct {
	parts   map[int]minio.ObjectPart
	id      string
	resumed bool
}

// run keeps an upload of source parts on errors a next attempt can recover from, so that it resumes.
func (c *multipartCopy) run(ctx context.Context) (minio.UploadInfo, error) {
	logger := zerolog.Ctx(ctx)
	previous, err := c.findUpload(ctx)
	if err != nil {
		return minio.UploadInfo{}, fmt.Errorf("unable to find a previous upload: %w", err)
	}
	if previous.id != "" {
		info, err := c.copyTo(ctx, previous)
		if !errors.Is(err, errUploadUnverified) {
			return info, err
		}
		logger.Info().Err(err).Str("upload_id", previous.id).Msg("starting a new multipart upload")
	}

	id, err := c.dst.S3().NewMultipartUpload(ctx, c.bucket, c.name, c.opts)
	if err != nil {
		return minio.UploadInfo{}, fmt.Errorf("unable to create multipart upload: %w", err)
	}
	return c.copyTo(ctx, upload{id: id})
}

// findUpload aborts an upload that cannot be continued: the caller holds the object lock.
// While clients may upload to the destination, the upload may be theirs and is left alone.
func (c *multipartCopy) findUpload(ctx context.Context) (upload, error) {
	if c.resume == ResumeNever {
		return upload{}, nil
	}
	// When the listing is unavailable or finds several uploads, a next attempt
	// cannot resume the upload of this one either.
	uploads, err := findUploads(ctx, c.dst.S3(), c.bucket, c.name)
	if listingUnavailable(err) {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("unable to resume a previous upload")
		c.resume = ResumeNever
		return upload{}, nil
	}
	if err != nil || len(uploads) == 0 {
		return upload{}, err
	}
	if len(uploads) > 1 {
		zerolog.Ctx(ctx).Info().Msg("not resuming multipart upload: several uploads of the object")
		c.resume = ResumeNever
		return upload{}, nil
	}
	previous := uploads[0]
	// Checked after the listing: an upload listed before clients were routed to the destination is not theirs.
	clientsUpload, err := c.clientsUpload(ctx)
	if err != nil {
		return upload{}, fmt.Errorf("unable to get the replication status: %w", err)
	}
	if clientsUpload {
		zerolog.Ctx(ctx).Info().Str("upload_id", previous.UploadID).Msg("not resuming multipart upload: clients upload to the destination")
		c.resume = ResumeNever
		return upload{}, nil
	}
	discard := func(reason string) (upload, error) {
		zerolog.Ctx(ctx).Info().Str("upload_id", previous.UploadID).Str("reason", reason).Msg("not resuming multipart upload")
		abortUpload(ctx, c.dst, c.bucket, c.name, previous.UploadID)
		return upload{}, nil
	}
	if reason := c.rejectUpload(); reason != "" {
		return discard(reason)
	}
	parts, err := listParts(ctx, c.dst.S3(), c.bucket, c.name, previous.UploadID)
	if isNoSuchUpload(err) {
		return upload{}, nil
	}
	if err != nil {
		return upload{}, err
	}
	if c.layout.mode == sourceParts {
		for _, p := range parts {
			if _, ok := md5FromETag(p.ETag); !ok {
				return discard("destination part ETags are not MD5s")
			}
		}
	}
	return upload{id: previous.UploadID, parts: parts, resumed: true}, nil
}

func (c *multipartCopy) rejectUpload() string {
	switch {
	case c.layout.mode == ranges:
		return "ranges cannot be verified"
	case !isMD5MultipartETag(c.src.etag):
		return "source ETag cannot verify the parts"
	}
	return ""
}

func (c *multipartCopy) copyTo(ctx context.Context, up upload) (minio.UploadInfo, error) {
	l := c.layout
	parts := make([]copiedPart, l.parts)
	reused := 0
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(c.partConcurrency)
	for partNumber := 1; partNumber <= l.parts; partNumber++ {
		if p, ok := up.parts[partNumber]; ok && l.reusable(p) {
			parts[partNumber-1] = copiedPart{etag: p.ETag, size: p.Size}
			reused++
			continue
		}
		g.Go(func() error {
			p, err := c.copyPart(gctx, up.id, partNumber)
			parts[partNumber-1] = p
			return err
		})
	}
	zerolog.Ctx(ctx).Debug().Str("upload_id", up.id).Str("copy_mode", l.mode.String()).
		Int("parts", l.parts).Int("parts_reused", reused).Msg("copying object parts")
	err := g.Wait()
	if err == nil {
		err = c.check(parts, up.resumed && reused > 0)
	}
	if err == nil {
		completeParts := make([]minio.CompletePart, len(parts))
		for i, p := range parts {
			completeParts[i] = minio.CompletePart{PartNumber: i + 1, ETag: p.etag}
		}
		// as minio-go PutObject: the rest of the options were sent with NewMultipartUpload
		completeOpts := minio.PutObjectOptions{
			ServerSideEncryption: c.opts.ServerSideEncryption,
			AutoChecksum:         c.opts.AutoChecksum,
			Internal:             c.opts.Internal,
		}
		info, completeErr := c.dst.S3().CompleteMultipartUpload(ctx, c.bucket, c.name, up.id, completeParts, completeOpts)
		if completeErr == nil {
			c.resumed = up.resumed
			if up.resumed && features.Tagging(ctx) {
				c.resetTags(ctx, info.VersionID)
			}
			return info, nil
		}
		err = fmt.Errorf("unable to complete multipart upload: %w", completeErr)
		if l.mode == sourceParts && s3ErrCode(completeErr) == "EntityTooSmall" {
			err = fmt.Errorf("%w: %w", errLayoutUnsupported, err)
		}
	}
	if isNoSuchUpload(err) {
		return minio.UploadInfo{}, fmt.Errorf("multipart upload %q is gone: %w", up.id, err)
	}
	if c.resume == ResumeNever || l.mode == ranges || !uploadReusable(ctx, err) {
		abortUpload(ctx, c.dst, c.bucket, c.name, up.id)
	}
	return minio.UploadInfo{}, err
}

// resetTags replaces the tags of an earlier attempt on an object completed from its upload.
func (c *multipartCopy) resetTags(ctx context.Context, versionID string) {
	var err error
	if len(c.opts.UserTags) == 0 {
		err = c.dst.S3().RemoveObjectTagging(ctx, c.bucket, c.name, minio.RemoveObjectTaggingOptions{VersionID: versionID})
	} else {
		var objTags *tags.Tags
		objTags, err = tags.NewTags(c.opts.UserTags, true)
		if err == nil {
			err = c.dst.S3().PutObjectTagging(ctx, c.bucket, c.name, objTags, minio.PutObjectTaggingOptions{VersionID: versionID})
		}
	}
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("unable to set source tags on the object completed from a resumed upload")
	}
}

// check verifies the parts before the upload is completed. Reused source parts are
// verified with the source ETag, which needs a destination whose part ETags are MD5s.
func (c *multipartCopy) check(parts []copiedPart, reused bool) error {
	var total int64
	for _, p := range parts {
		total += p.size
	}
	if total != c.src.size {
		err := errSourceChanged
		if reused {
			err = errUploadUnverified
		}
		return fmt.Errorf("%w: parts add up to %d bytes, expected %d", err, total, c.src.size)
	}
	if !reused {
		return nil
	}
	etag, verifiable := multipartETag(parts)
	if !verifiable || !isMD5MultipartETag(c.src.etag) {
		return fmt.Errorf("%w: destination part ETags are not MD5s", errUploadUnverified)
	}
	if etag != c.src.etag {
		return fmt.Errorf("%w: parts make ETag %q, expected %q", errUploadUnverified, etag, c.src.etag)
	}
	return nil
}

type copiedPart struct {
	etag string
	// md5 is the hex MD5 of the part content, when it was copied in this attempt.
	md5  string
	size int64
}

func multipartETag(parts []copiedPart) (string, bool) {
	hash := md5.New()
	for _, p := range parts {
		sum, ok := md5FromETag(p.etag)
		if !ok || p.md5 != "" && p.md5 != hex.EncodeToString(sum) {
			return "", false
		}
		hash.Write(sum)
	}
	return hex.EncodeToString(hash.Sum(nil)) + "-" + strconv.Itoa(len(parts)), true
}

func md5FromETag(etag string) ([]byte, bool) {
	sum, err := hex.DecodeString(strings.Trim(etag, `"`))
	return sum, err == nil && len(sum) == md5.Size
}

func isMD5MultipartETag(etag string) bool {
	idx := strings.LastIndexByte(etag, '-')
	if idx < 0 || etagPartsCount(etag) == 0 {
		return false
	}
	sum, err := hex.DecodeString(etag[:idx])
	return err == nil && len(sum) == md5.Size
}

func uploadReusable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	switch {
	case errors.Is(err, dom.ErrNotFound),
		errors.Is(err, errSourceChanged),
		errors.Is(err, errLayoutUnsupported),
		errors.Is(err, errUploadUnverified),
		IsNonRetryableErr(err):
		return false
	}
	switch s3ErrCode(err) {
	case "InvalidPart", "InvalidPartOrder", "EntityTooSmall":
		return false
	}
	return true
}

func abortUpload(ctx context.Context, dst s3client.Client, bucket, name, uploadID string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
	defer cancel()
	if err := dst.S3().AbortMultipartUpload(ctx, bucket, name, uploadID); err != nil && !isNoSuchUpload(err) {
		zerolog.Ctx(ctx).Warn().Err(err).Str("upload_id", uploadID).Msg("unable to abort multipart upload")
	}
}

func (c *multipartCopy) copyPart(ctx context.Context, uploadID string, partNumber int) (copiedPart, error) {
	delay := partRetryDelay
	for attempt := 1; ; attempt++ {
		part, err := c.uploadPart(ctx, uploadID, partNumber)
		if err == nil || attempt == partAttempts || !retryablePartErr(ctx, err) {
			return part, err
		}
		zerolog.Ctx(ctx).Debug().Err(err).Int("part", partNumber).Int("attempt", attempt).Msg("retrying part copy")
		select {
		case <-ctx.Done():
			return part, err
		case <-time.After(delay):
		}
		delay *= 2
	}
}

func (c *multipartCopy) uploadPart(ctx context.Context, uploadID string, partNumber int) (copiedPart, error) {
	l := c.layout
	opts := c.src.getOptions()
	var length int64
	if l.mode == ranges {
		var start int64
		start, length = l.rangeOf(partNumber)
		if err := opts.SetRange(start, start+length-1); err != nil {
			return copiedPart{}, err
		}
	} else {
		opts.PartNumber = partNumber
	}
	body, info, header, err := c.src.get(ctx, opts)
	if err != nil {
		return copiedPart{}, fmt.Errorf("part %d: %w", partNumber, err)
	}
	defer body.Close()

	size := info.Size
	switch l.mode {
	case ranges:
		if size != length {
			return copiedPart{}, fmt.Errorf("%w: part %d: range has %d bytes, expected %d", errSourceRead, partNumber, size, length)
		}
	default:
		if header.Get("X-Amz-Mp-Parts-Count") != strconv.Itoa(l.parts) || !l.fitsPartLimits(partNumber, size) {
			return copiedPart{}, fmt.Errorf("%w: part %d of %d bytes, parts count %q", errLayoutUnsupported,
				partNumber, size, header.Get("X-Amz-Mp-Parts-Count"))
		}
	}

	hash := md5.New()
	reader := &sourceReader{r: io.TeeReader(body, hash), remaining: size}
	uploaded, err := c.dst.S3().PutObjectPart(ctx, c.bucket, c.name, uploadID, partNumber, reader, size,
		minio.PutObjectPartOptions{DisableContentSha256: c.opts.DisableContentSha256})
	if reader.err != nil {
		return copiedPart{}, fmt.Errorf("%w: part %d: %w", errSourceCut, partNumber, reader.err)
	}
	if err != nil {
		return copiedPart{}, fmt.Errorf("unable to upload part %d: %w", partNumber, err)
	}
	return copiedPart{etag: uploaded.ETag, md5: hex.EncodeToString(hash.Sum(nil)), size: size}, nil
}

func retryablePartErr(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, errSourceRead) || errors.Is(err, errSourceCut) {
		return true
	}
	var errResp minio.ErrorResponse
	if !errors.As(err, &errResp) {
		// a network error on the destination
		return !errors.Is(err, errSourceChanged) && !errors.Is(err, dom.ErrNotFound) && !errors.Is(err, errLayoutUnsupported)
	}
	return errResp.StatusCode >= http.StatusInternalServerError || errResp.Code == "RequestTimeout"
}

// findUploads lists the uploads of the object until it finds more than one.
func findUploads(ctx context.Context, client *s3client.S3, bucket, name string) ([]minio.ObjectMultipartInfo, error) {
	var found []minio.ObjectMultipartInfo
	keyMarker, uploadIDMarker := "", ""
	for {
		res, err := client.ListMultipartUploads(ctx, bucket, name, keyMarker, uploadIDMarker, "", listPageSize)
		if s3client.NoUploadsListed(err) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("unable to list multipart uploads: %w", err)
		}
		for _, u := range res.Uploads {
			if u.Key == name {
				found = append(found, u)
			}
		}
		if !res.IsTruncated || len(found) > 1 {
			break
		}
		keyMarker, uploadIDMarker = res.NextKeyMarker, res.NextUploadIDMarker
	}
	return found, nil
}

// listingUnavailable tells whether the destination does not serve or allow ListMultipartUploads.
func listingUnavailable(err error) bool {
	switch s3ErrCode(err) {
	case "NotImplemented", "AccessDenied", "MethodNotAllowed":
		return true
	}
	return false
}

func listParts(ctx context.Context, client *s3client.S3, bucket, name, uploadID string) (map[int]minio.ObjectPart, error) {
	parts := map[int]minio.ObjectPart{}
	marker := 0
	for {
		res, err := client.ListObjectParts(ctx, bucket, name, uploadID, marker, listPageSize)
		if err != nil {
			return nil, fmt.Errorf("unable to list parts of upload %q: %w", uploadID, err)
		}
		for _, part := range res.ObjectParts {
			parts[part.PartNumber] = part
		}
		if !res.IsTruncated || res.NextPartNumberMarker <= marker {
			return parts, nil
		}
		marker = res.NextPartNumberMarker
	}
}

// sourceReader reads one source response of a known size. It keeps the read
// error to tell it apart from a destination write error, and reports a
// response that ends early as io.ErrUnexpectedEOF.
type sourceReader struct {
	r         io.Reader
	err       error
	remaining int64
}

func (s *sourceReader) Read(p []byte) (int, error) {
	if s.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > s.remaining {
		p = p[:s.remaining]
	}
	n, err := s.r.Read(p)
	s.remaining -= int64(n)
	if errors.Is(err, io.EOF) && s.remaining > 0 {
		err = io.ErrUnexpectedEOF
	}
	if err != nil && !errors.Is(err, io.EOF) {
		s.err = err
	}
	return n, err
}

func s3ErrCode(err error) string {
	var errResp minio.ErrorResponse
	if errors.As(err, &errResp) {
		return errResp.Code
	}
	return ""
}

func isNoSuchUpload(err error) bool {
	return s3ErrCode(err) == "NoSuchUpload"
}

func isPreconditionFailed(err error) bool {
	var errResp minio.ErrorResponse
	return errors.As(err, &errResp) && (errResp.Code == "PreconditionFailed" || errResp.StatusCode == http.StatusPreconditionFailed)
}
