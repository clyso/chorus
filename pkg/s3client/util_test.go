package s3client

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProcessHeaders(t *testing.T) {
	t.Parallel()

	// signature over host only: everything else is unsigned by the client
	const authHostOnly = "AWS4-HMAC-SHA256 Credential=access/20260910/us-east-1/s3/aws4_request," +
		"SignedHeaders=host,Signature=0000000000000000000000000000000000000000000000000000000000000000"
	const authHostAndType = "AWS4-HMAC-SHA256 Credential=access/20260910/us-east-1/s3/aws4_request," +
		"SignedHeaders=content-type;host,Signature=0000000000000000000000000000000000000000000000000000000000000000"

	tests := []struct {
		name          string
		origin        http.Header
		wantToSign    []string
		wantNotToSign []string
		wantDropped   []string
	}{
		{
			name: "unsigned content type and amz headers are signed anyway",
			origin: http.Header{
				"Authorization":        {authHostOnly},
				"Content-Type":         {"application/octet-stream"},
				"X-Amz-Content-Sha256": {"UNSIGNED-PAYLOAD"},
				"X-Amz-Meta-Foo":       {"bar"},
				"X-Amz-Acl":            {"public-read"},
			},
			wantToSign: []string{
				"Content-Type",
				"X-Amz-Content-Sha256",
				"X-Amz-Meta-Foo",
				"X-Amz-Acl",
			},
			wantDropped: []string{"Authorization"},
		},
		{
			name: "headers signed by the client stay signed",
			origin: http.Header{
				"Authorization": {authHostAndType},
				"Content-Type":  {"application/octet-stream"},
			},
			wantToSign:  []string{"Content-Type"},
			wantDropped: []string{"Authorization"},
		},
		{
			name: "unsigned non amz headers are forwarded unsigned",
			origin: http.Header{
				"Authorization":   {authHostOnly},
				"Content-Type":    {"application/octet-stream"},
				"Accept-Encoding": {"gzip"},
				"If-Match":        {"etag"},
			},
			wantToSign:    []string{"Content-Type"},
			wantNotToSign: []string{"Accept-Encoding", "If-Match"},
			wantDropped:   []string{"Authorization"},
		},
		{
			name: "proxy hop headers are never signed",
			origin: http.Header{
				"Authorization":   {authHostOnly},
				"X-Forwarded-For": {"10.0.0.1"},
				"X-Real-Ip":       {"10.0.0.1"},
				"Connection":      {"keep-alive"},
			},
			wantNotToSign: []string{"X-Forwarded-For", "X-Real-Ip", "Connection"},
			wantDropped:   []string{"Authorization"},
		},
		{
			name: "date is dropped so the signer sets a fresh one",
			origin: http.Header{
				"Authorization": {authHostOnly},
				"X-Amz-Date":    {"20260910T120000Z"},
			},
			wantDropped: []string{"Authorization", "X-Amz-Date"},
		},
		{
			// a presigned GET from GitLab Workhorse: the storage may replace X-Request-Id on the way
			name: "request id is never signed",
			origin: http.Header{
				"X-Request-Id": {"01M5YWAH7ES3G5MJ81QPPM7WCG"},
				"User-Agent":   {"GitLab-Workhorse"},
			},
			wantToSign:    []string{"User-Agent"},
			wantNotToSign: []string{"X-Request-Id"},
		},
		{
			name: "everything is signed when the client signature is missing",
			origin: http.Header{
				"Content-Type": {"application/octet-stream"},
				"If-Match":     {"etag"},
			},
			wantToSign: []string{"Content-Type", "If-Match"},
		},
		{
			name: "Envoy hop headers are forwarded unsigned for presigned requests",
			origin: http.Header{
				"Content-Type":                   {"image/png"},
				"X-Amz-Content-Sha256":           {"UNSIGNED-PAYLOAD"},
				"X-Envoy-Expected-Rq-Timeout-Ms": {"15000"},
				"X-Envoy-External-Address":       {"192.0.2.10"},
				"X-Envoy-Internal":               {"true"},
			},
			wantToSign: []string{"Content-Type", "X-Amz-Content-Sha256"},
			wantNotToSign: []string{
				"X-Envoy-Expected-Rq-Timeout-Ms",
				"X-Envoy-External-Address",
				"X-Envoy-Internal",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := require.New(t)

			toSign, notToSign := processHeaders(tc.origin)

			for _, name := range tc.wantToSign {
				r.Equal(tc.origin[name], toSign[name], "%s must be signed", name)
				r.NotContains(notToSign, name)
			}
			for _, name := range tc.wantNotToSign {
				r.Equal(tc.origin[name], notToSign[name], "%s must be forwarded unsigned", name)
				r.NotContains(toSign, name)
			}
			for _, name := range tc.wantDropped {
				r.NotContains(toSign, name, "%s must not be forwarded", name)
				r.NotContains(notToSign, name, "%s must not be forwarded", name)
			}
			r.Len(toSign, len(tc.wantToSign))
			r.Len(notToSign, len(tc.wantNotToSign))
		})
	}
}
