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

package handler

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
)

const (
	sseGet   = "GET encryption"
	ssePut   = "PUT encryption"
	sseProbe = "POST upload"
	sseAbort = "DELETE upload"

	sseRuleS3      = `<Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule>`
	sseRuleKMS     = `<Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>key-1</KMSMasterKeyID></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule>`
	sseRuleBlocked = `<Rule><BlockedEncryptionTypes><EncryptionType>SSE-C</EncryptionType></BlockedEncryptionTypes></Rule>`
)

type sseBucket struct {
	t *testing.T
	// fail maps a request to the status of its answer.
	fail       map[string]int
	rule       string
	ignorePut  bool
	calls      []string
	probeAlg   string
	probeKeyID string
}

func (b *sseBucket) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	query := req.URL.Query()
	if !query.Has("encryption") && !query.Has("uploads") && !query.Has("uploadId") {
		// a new client checks access to the storage
		_, _ = io.WriteString(w, "<VersioningConfiguration/>")
		return
	}
	call := req.Method + " upload"
	if query.Has("encryption") {
		call = req.Method + " encryption"
	}
	b.calls = append(b.calls, call)
	if status := b.fail[call]; status != 0 {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "<Error><Code>Rejected</Code><Message>by the test</Message></Error>")
		return
	}
	switch call {
	case sseGet:
		if b.rule == "" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "<Error><Code>"+noSuchEncryptionConfiguration+"</Code></Error>")
			return
		}
		_, _ = fmt.Fprintf(w, "<ServerSideEncryptionConfiguration>%s</ServerSideEncryptionConfiguration>", b.rule)
	case ssePut:
		body, err := io.ReadAll(req.Body)
		if err != nil {
			b.t.Errorf("unable to read encryption config: %v", err)
		}
		if !b.ignorePut {
			_, rest, _ := strings.Cut(string(body), "<Rule>")
			rule, _, _ := strings.Cut(rest, "</Rule>")
			b.rule = "<Rule>" + rule + "</Rule>"
		}
	case sseProbe:
		b.probeAlg = req.Header.Get(s3.AmzServerSideEncryption)
		b.probeKeyID = req.Header.Get(s3.AmzServerSideEncryptionKmsID)
		_, _ = io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>")
	case sseAbort:
		if query.Get("uploadId") != "upload-1" {
			b.t.Errorf("unexpected upload ID %q", query.Get("uploadId"))
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		b.t.Errorf("unexpected request %s", call)
	}
}

func (b *sseBucket) client(name string) s3client.Client {
	b.t.Helper()
	server := httptest.NewServer(b)
	b.t.Cleanup(server.Close)
	client, err := s3client.NewClient(b.t.Context(), metrics.NewS3Service(false), s3.StorageAddress{Address: server.URL},
		s3.CredentialsV4{AccessKeyID: "test-id", SecretAccessKey: "test-key"}, name, "user")
	require.NoError(b.t, err)
	return client
}

func TestSyncBucketSSE(t *testing.T) {
	features.Set(&features.Config{})
	t.Cleanup(func() { features.Set(nil) })

	applied := []string{sseGet, sseProbe, sseAbort, ssePut, sseGet}
	cases := []struct {
		name     string
		mode     dom.SSEMode
		from     sseBucket
		to       sseBucket
		calls    []string
		contains []string
		retried  bool
		failed   bool
	}{
		{name: "none makes no requests", mode: dom.SSEModeNone, from: sseBucket{rule: sseRuleS3}},
		{name: "copy KMS", mode: dom.SSEModeCopy, from: sseBucket{rule: sseRuleKMS}, calls: applied,
			contains: []string{"<SSEAlgorithm>aws:kms<", "<KMSMasterKeyID>key-1<", "<BucketKeyEnabled>true<"}},
		{name: "copy from an unencrypted source", mode: dom.SSEModeCopy},
		{name: "copy does not take blocked types from the source", mode: dom.SSEModeCopy, from: sseBucket{rule: sseRuleBlocked}},
		{name: "copy from a source without support", mode: dom.SSEModeCopy, from: sseBucket{fail: map[string]int{sseGet: 501}}},
		{name: "copy from a forbidden source", mode: dom.SSEModeCopy, from: sseBucket{fail: map[string]int{sseGet: 403}}},
		{name: "copy retries the source", mode: dom.SSEModeCopy, from: sseBucket{fail: map[string]int{sseGet: 507}}, retried: true},
		{name: "always ignores the source", mode: dom.SSEModeAlways, from: sseBucket{rule: sseRuleKMS}, calls: applied,
			contains: []string{"<SSEAlgorithm>AES256<"}},
		{name: "existing setting is kept", mode: dom.SSEModeAlways, to: sseBucket{rule: sseRuleKMS}, calls: []string{sseGet},
			contains: []string{sseRuleKMS}},
		{name: "blocked types are kept", mode: dom.SSEModeAlways, to: sseBucket{rule: sseRuleBlocked}, calls: applied,
			contains: []string{"<SSEAlgorithm>AES256<", "<EncryptionType>SSE-C<"}},
		{name: "unreadable setting is never overwritten", mode: dom.SSEModeAlways, to: sseBucket{fail: map[string]int{sseGet: 403}},
			calls: []string{sseGet}, failed: true},
		{name: "copy with a rejected probe", mode: dom.SSEModeCopy, from: sseBucket{rule: sseRuleS3},
			to: sseBucket{fail: map[string]int{sseProbe: 400}}, calls: []string{sseGet, sseProbe}},
		{name: "always with a rejected probe", mode: dom.SSEModeAlways, to: sseBucket{fail: map[string]int{sseProbe: 501}},
			calls: []string{sseGet, sseProbe}, failed: true},
		{name: "temporary probe error", mode: dom.SSEModeAlways, to: sseBucket{fail: map[string]int{sseProbe: 507}},
			calls: []string{sseGet, sseProbe}, retried: true},
		{name: "copy with a rejected setting", mode: dom.SSEModeCopy, from: sseBucket{rule: sseRuleS3},
			to: sseBucket{fail: map[string]int{ssePut: 400}}, calls: applied[:4]},
		{name: "always without storage support", mode: dom.SSEModeAlways, to: sseBucket{fail: map[string]int{sseGet: 501, ssePut: 501}},
			calls: applied[:4], failed: true},
		{name: "always with an ignored setting", mode: dom.SSEModeAlways, to: sseBucket{ignorePut: true}, calls: applied, failed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			ctx := features.SetSSE(t.Context(), tc.mode)
			tc.from.t, tc.to.t = t, t
			fromClient, toClient := tc.from.client("from-storage"), tc.to.client("to-storage")
			id := entity.UniversalFromBucketReplication(entity.NewBucketReplicationPolicy("user", "from-storage", "from-bucket", "to-storage", "to-bucket"))

			err := syncBucketSSE(ctx, fromClient, toClient, id, "from-bucket")
			switch {
			case tc.failed:
				r.ErrorIs(err, asynq.SkipRetry)
				for _, text := range []string{`"to-bucket"`, `"to-storage"`, "configure encryption", "sse option"} {
					r.ErrorContains(err, text)
				}
			case tc.retried:
				r.Error(err)
				r.NotErrorIs(err, asynq.SkipRetry)
			default:
				r.NoError(err)
			}

			r.Equal(tc.calls, tc.to.calls)
			for _, text := range tc.contains {
				r.Contains(tc.to.rule, text)
			}
			if tc.mode == dom.SSEModeCopy && len(tc.contains) != 0 {
				r.Equal("aws:kms", tc.to.probeAlg)
				r.Equal("key-1", tc.to.probeKeyID)
			}
			if tc.mode != dom.SSEModeCopy {
				r.Empty(tc.from.calls, "only copy reads the source setting")
			}
		})
	}
}

func TestBackupBucketSSE(t *testing.T) {
	features.Set(&features.Config{})
	t.Cleanup(func() { features.Set(nil) })

	kms := func(keyID string) *types.ServerSideEncryptionRule {
		return &types.ServerSideEncryptionRule{
			ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: types.ServerSideEncryptionAwsKms, KMSMasterKeyID: &keyID},
			BucketKeyEnabled:                   new(true),
		}
	}
	old := &types.ServerSideEncryptionRule{
		ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: types.ServerSideEncryptionAes256},
	}
	unreadable := map[string]int{sseGet: 403}
	applied := []string{sseGet, sseProbe, sseAbort, ssePut, sseGet}
	cases := []struct {
		name    string
		mode    dom.SSEMode
		restore bool
		source  sseBucket
		saved   *types.ServerSideEncryptionRule
		want    *types.ServerSideEncryptionRule
		calls   []string
		rule    string
		warning string
		retried bool
	}{
		{name: "save replaces the old value", mode: dom.SSEModeAlways, source: sseBucket{rule: sseRuleKMS}, saved: old, want: kms("key-1"), calls: []string{sseGet}, rule: sseRuleKMS},
		{name: "save clears a removed setting", mode: dom.SSEModeCopy, saved: old, calls: []string{sseGet}},
		{name: "save ignores a rule without an algorithm", mode: dom.SSEModeCopy, source: sseBucket{rule: sseRuleBlocked}, saved: old, calls: []string{sseGet}, rule: sseRuleBlocked},
		{name: "save keeps the old value if the source is unreadable", mode: dom.SSEModeCopy, source: sseBucket{fail: unreadable}, saved: old, want: old, calls: []string{sseGet}, warning: "not backed up"},
		{name: "save retries a temporary error", mode: dom.SSEModeCopy, source: sseBucket{fail: map[string]int{sseGet: 507}}, saved: old, want: old, calls: []string{sseGet}, retried: true},
		{name: "save with none keeps the old value", mode: dom.SSEModeNone, source: sseBucket{rule: sseRuleKMS}, saved: old, want: old, rule: sseRuleKMS},

		{name: "restore keeps another algorithm", mode: dom.SSEModeCopy, restore: true, source: sseBucket{rule: sseRuleS3}, saved: kms("key-1"), want: kms("key-1"), calls: []string{sseGet}, rule: sseRuleS3, warning: "not restored"},
		{name: "restore keeps another key", mode: dom.SSEModeCopy, restore: true, source: sseBucket{rule: sseRuleKMS}, saved: kms("key-2"), want: kms("key-2"), calls: []string{sseGet}, rule: sseRuleKMS, warning: "not restored"},
		{name: "restore finds the saved setting", mode: dom.SSEModeCopy, restore: true, source: sseBucket{rule: sseRuleKMS}, saved: kms("key-1"), want: kms("key-1"), calls: []string{sseGet}, rule: sseRuleKMS},
		{name: "restore finds the default key", mode: dom.SSEModeCopy, restore: true, source: sseBucket{rule: sseRuleKMS}, saved: kms(""), want: kms(""), calls: []string{sseGet}, rule: sseRuleKMS},
		{name: "restore with a missing key", mode: dom.SSEModeAlways, restore: true, source: sseBucket{fail: map[string]int{sseProbe: 404}}, saved: kms("key-1"), want: kms("key-1"), calls: applied[:2], warning: "not restored"},
		{name: "restore retries a temporary error", mode: dom.SSEModeCopy, restore: true, source: sseBucket{fail: map[string]int{sseProbe: 507}}, saved: kms("key-1"), want: kms("key-1"), calls: applied[:2], retried: true},
		{name: "restore with always and nothing saved", mode: dom.SSEModeAlways, restore: true},
		{name: "restore with none", mode: dom.SSEModeNone, restore: true, saved: kms("key-1"), want: kms("key-1")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			var logs bytes.Buffer
			ctx := features.SetSSE(zerolog.New(&logs).WithContext(t.Context()), tc.mode)
			tc.source.t = t
			b := &bucketBackup{from: tc.source.client("source"), fromBucket: "bucket"}
			saved := &bucketSettings{SSE: tc.saved}
			run := b.saveSSE
			if tc.restore {
				run = b.restoreSSE
			}

			err := run(ctx, saved)
			r.Equal(tc.retried, err != nil, "%v", err)
			r.Equal(tc.want, saved.SSE)
			r.Equal(tc.calls, tc.source.calls)
			r.Equal(tc.rule, tc.source.rule)
			if tc.warning == "" {
				r.NotContains(logs.String(), `"level":"warn"`)
			} else {
				r.Contains(logs.String(), tc.warning)
			}
		})
	}
}
