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
	"io"
	"net/http"

	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/cors"
	"github.com/minio/minio-go/v7/pkg/lifecycle"
	"github.com/minio/minio-go/v7/pkg/tags"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	xctx "github.com/clyso/chorus/pkg/ctx"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
)

func newMinioClient(name, user string, c *mclient.Client, metricsSvc metrics.Service) *S3 {
	return &S3{c, metricsSvc, name, user}
}

type S3 struct {
	*mclient.Client
	metricsSvc metrics.Service
	name       string
	user       string
}

func (s *S3) MakeBucket(ctx context.Context, bucketName string, opts mclient.MakeBucketOptions) (err error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.CreateBucket.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.CreateBucket.String())
	return s.Client.MakeBucket(ctx, bucketName, opts)
}

func (s *S3) RemoveBucket(ctx context.Context, bucketName string) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.DeleteBucket.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.DeleteBucket.String())
	return s.Client.RemoveBucket(ctx, bucketName)
}

func (s *S3) RemoveObjects(ctx context.Context, bucketName string, objectsCh <-chan mclient.ObjectInfo, opts mclient.RemoveObjectsOptions) <-chan mclient.RemoveObjectError {
	ctx, span := otel.Tracer("").Start(ctx, s3.DeleteObjects.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.DeleteObjects.String())
	return s.Client.RemoveObjects(ctx, bucketName, objectsCh, opts)
}

func (s *S3) BucketExists(ctx context.Context, bucketName string) (bool, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.HeadBucket.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.HeadBucket.String())
	return s.Client.BucketExists(ctx, bucketName)
}

func (s *S3) ListObjects(ctx context.Context, bucketName string, opts mclient.ListObjectsOptions) <-chan mclient.ObjectInfo {
	ctx, span := otel.Tracer("").Start(ctx, s3.ListObjects.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.ListObjects.String())
	return s.Client.ListObjects(ctx, bucketName, opts)
}

func (s *S3) ListIncompleteUploads(ctx context.Context, bucketName, objectPrefix string, recursive bool) <-chan mclient.ObjectMultipartInfo {
	ctx, span := otel.Tracer("").Start(ctx, s3.ListMultipartUploads.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.ListMultipartUploads.String())
	return s.Client.ListIncompleteUploads(ctx, bucketName, objectPrefix, recursive)
}

func (s *S3) ListBuckets(ctx context.Context) ([]mclient.BucketInfo, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.ListBuckets.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.ListBuckets.String())
	return s.Client.ListBuckets(ctx)
}

func (s *S3) GetBucketLifecycle(ctx context.Context, bucketName string) (*lifecycle.Configuration, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetBucketLifecycle.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetBucketLifecycle.String())
	return s.Client.GetBucketLifecycle(ctx, bucketName)
}

func (s *S3) SetBucketLifecycle(ctx context.Context, bucketName string, config *lifecycle.Configuration) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.PutBucketLifecycle.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.PutBucketLifecycle.String())
	return s.Client.SetBucketLifecycle(ctx, bucketName, config)
}
func (s *S3) GetBucketPolicy(ctx context.Context, bucketName string) (string, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetBucketPolicy.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetBucketPolicy.String())
	return s.Client.GetBucketPolicy(ctx, bucketName)
}
func (s *S3) SetBucketPolicy(ctx context.Context, bucketName, policy string) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.PutBucketPolicy.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.PutBucketPolicy.String())
	return s.Client.SetBucketPolicy(ctx, bucketName, policy)
}

func (s *S3) GetBucketCors(ctx context.Context, bucketName string) (*cors.Config, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetBucketCors.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetBucketCors.String())
	return s.Client.GetBucketCors(ctx, bucketName)
}

func (s *S3) SetBucketCors(ctx context.Context, bucketName string, config *cors.Config) error {
	method := s3.PutBucketCors
	if config == nil {
		method = s3.DeleteBucketCors
	}
	ctx, span := otel.Tracer("").Start(ctx, method.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, method.String())
	return s.Client.SetBucketCors(ctx, bucketName, config)
}

func (s *S3) GetBucketTagging(ctx context.Context, bucketName string) (*tags.Tags, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetBucketTagging.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetBucketTagging.String())
	return s.Client.GetBucketTagging(ctx, bucketName)
}

func (s *S3) SetBucketTagging(ctx context.Context, bucketName string, tags *tags.Tags) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.PutBucketTagging.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.PutBucketTagging.String())
	return s.Client.SetBucketTagging(ctx, bucketName, tags)
}

func (s *S3) GetBucketVersioning(ctx context.Context, bucketName string) (mclient.BucketVersioningConfiguration, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetBucketVersioning.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetBucketVersioning.String())
	return s.Client.GetBucketVersioning(ctx, bucketName)
}

func (s *S3) SetBucketVersioning(ctx context.Context, bucketName string, config mclient.BucketVersioningConfiguration) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.PutBucketVersioning.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.PutBucketVersioning.String())
	return s.Client.SetBucketVersioning(ctx, bucketName, config)
}

func (s *S3) GetObjectTagging(ctx context.Context, bucketName, objectName string, opts mclient.GetObjectTaggingOptions) (*tags.Tags, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetObjectTagging.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetObjectTagging.String())
	return s.Client.GetObjectTagging(ctx, bucketName, objectName, opts)
}

func (s *S3) PutObjectTagging(ctx context.Context, bucketName, objectName string, otags *tags.Tags, opts mclient.PutObjectTaggingOptions) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.PutObjectTagging.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.PutObjectTagging.String())
	return s.Client.PutObjectTagging(ctx, bucketName, objectName, otags, opts)
}

func (s *S3) RemoveObject(ctx context.Context, bucketName, objectName string, opts mclient.RemoveObjectOptions) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.DeleteObject.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.DeleteObject.String())
	return s.Client.RemoveObject(ctx, bucketName, objectName, opts)
}

func (s *S3) RemoveBucketTagging(ctx context.Context, bucketName string) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.DeleteBucketTagging.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.DeleteBucketTagging.String())
	return s.Client.RemoveBucketTagging(ctx, bucketName)
}

func (s *S3) RemoveObjectTagging(ctx context.Context, bucketName, objectName string, opts mclient.RemoveObjectTaggingOptions) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.DeleteObjectTagging.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.DeleteObjectTagging.String())
	return s.Client.RemoveObjectTagging(ctx, bucketName, objectName, opts)
}

func (s *S3) StatObject(ctx context.Context, bucketName, objectName string, opts mclient.StatObjectOptions) (mclient.ObjectInfo, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.HeadObject.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.HeadObject.String())
	return s.Client.StatObject(ctx, bucketName, objectName, opts)
}

func (s *S3) GetObject(ctx context.Context, bucketName, objectName string, opts mclient.GetObjectOptions) (*mclient.Object, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetObject.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetObject.String())
	res, err := s.Client.GetObject(ctx, bucketName, objectName, opts)
	if err == nil {
		stat, statErr := res.Stat()
		if statErr == nil {
			s.metricsSvc.Download(xctx.GetFlow(ctx), s.name, bucketName, int(stat.Size))
		}
	}
	return res, err
}

func (s *S3) PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, size int64, opts mclient.PutObjectOptions) (info mclient.UploadInfo, err error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.PutObject.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.PutObject.String())
	defer s.metricsSvc.Upload(xctx.GetFlow(ctx), s.name, bucketName, int(size))
	return s.Client.PutObject(ctx, bucketName, objectName, reader, size, opts)
}

// GetObjectStream does a single GET, without the reopening and seeking of GetObject.
// Pass PartNumber or a Range in opts to read a part.
func (s *S3) GetObjectStream(ctx context.Context, bucketName, objectName string, opts mclient.GetObjectOptions) (io.ReadCloser, mclient.ObjectInfo, http.Header, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.GetObject.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.GetObject.String())
	body, info, header, err := s.core().GetObject(ctx, bucketName, objectName, opts)
	if err == nil {
		s.metricsSvc.Download(xctx.GetFlow(ctx), s.name, bucketName, int(info.Size))
	}
	return body, info, header, err
}

func (s *S3) NewMultipartUpload(ctx context.Context, bucketName, objectName string, opts mclient.PutObjectOptions) (string, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.CreateMultipartUpload.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.CreateMultipartUpload.String())
	return s.core().NewMultipartUpload(ctx, bucketName, objectName, opts)
}

func (s *S3) PutObjectPart(ctx context.Context, bucketName, objectName, uploadID string, partNumber int, reader io.Reader, size int64, opts mclient.PutObjectPartOptions) (mclient.ObjectPart, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.UploadPart.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.UploadPart.String())
	defer s.metricsSvc.Upload(xctx.GetFlow(ctx), s.name, bucketName, int(size))
	return s.core().PutObjectPart(ctx, bucketName, objectName, uploadID, partNumber, reader, size, opts)
}

func (s *S3) ListMultipartUploads(ctx context.Context, bucketName, prefix, keyMarker, uploadIDMarker, delimiter string, maxUploads int) (mclient.ListMultipartUploadsResult, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.ListMultipartUploads.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.ListMultipartUploads.String())
	return s.core().ListMultipartUploads(ctx, bucketName, prefix, keyMarker, uploadIDMarker, delimiter, maxUploads)
}

// NoUploadsListed tells whether a ListMultipartUploads error means the bucket has no uploads.
// gofakes3 answers NoSuchUpload for a bucket without uploads.
func NoUploadsListed(err error) bool {
	switch mclient.ToErrorResponse(err).Code {
	case mclient.NoSuchBucket, mclient.NoSuchUpload:
		return true
	}
	return false
}

func (s *S3) ListObjectParts(ctx context.Context, bucketName, objectName, uploadID string, partNumberMarker, maxParts int) (mclient.ListObjectPartsResult, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.ListParts.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.ListParts.String())
	return s.core().ListObjectParts(ctx, bucketName, objectName, uploadID, partNumberMarker, maxParts)
}

func (s *S3) CompleteMultipartUpload(ctx context.Context, bucketName, objectName, uploadID string, parts []mclient.CompletePart, opts mclient.PutObjectOptions) (mclient.UploadInfo, error) {
	ctx, span := otel.Tracer("").Start(ctx, s3.CompleteMultipartUpload.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.CompleteMultipartUpload.String())
	return s.core().CompleteMultipartUpload(ctx, bucketName, objectName, uploadID, parts, opts)
}

func (s *S3) AbortMultipartUpload(ctx context.Context, bucketName, objectName, uploadID string) error {
	ctx, span := otel.Tracer("").Start(ctx, s3.AbortMultipartUpload.String())
	span.SetAttributes(attribute.String("storage", s.name), attribute.String("user", s.user))
	defer span.End()
	defer s.metricsSvc.Count(xctx.GetFlow(ctx), s.name, s3.AbortMultipartUpload.String())
	return s.core().AbortMultipartUpload(ctx, bucketName, objectName, uploadID)
}

func (s *S3) core() mclient.Core {
	return mclient.Core{Client: s.Client}
}
