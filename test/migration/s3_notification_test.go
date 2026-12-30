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

package migration

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"

	mclient "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

// fakeNotifications adds SNS topics and bucket notifications, which gofakes3 does not support.
type fakeNotifications struct {
	mu     sync.Mutex
	topics map[string]string
	rules  map[string]string
	calls  int
}

func (f *fakeNotifications) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		bucket := strings.Trim(req.URL.Path, "/")
		if req.URL.Query().Has("notification") {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls++
			if req.Method == http.MethodPut {
				body, _ := io.ReadAll(req.Body)
				f.rules[bucket] = string(body)
				return
			}
			rule := f.rules[bucket]
			if rule == "" {
				rule = "<NotificationConfiguration></NotificationConfiguration>"
			}
			_, _ = io.WriteString(w, rule)
			return
		}
		if bucket != "" || req.Method != http.MethodPost {
			next.ServeHTTP(w, req)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls++
		body, _ := io.ReadAll(req.Body)
		form, _ := url.ParseQuery(string(body))
		const arnPrefix = "arn:aws:sns:default::"
		switch action := form.Get("Action"); action {
		case "ListTopics":
			members := ""
			for name := range f.topics {
				members += "<member><TopicArn>" + arnPrefix + name + "</TopicArn></member>"
			}
			_, _ = fmt.Fprintf(w, "<ListTopicsResponse><ListTopicsResult><Topics>%s</Topics></ListTopicsResult></ListTopicsResponse>", members)
		case "CreateTopic":
			endpoint := ""
			for i := 1; form.Has(fmt.Sprintf("Attributes.entry.%d.key", i)); i++ {
				if form.Get(fmt.Sprintf("Attributes.entry.%d.key", i)) == "push-endpoint" {
					endpoint = form.Get(fmt.Sprintf("Attributes.entry.%d.value", i))
				}
			}
			f.topics[form.Get("Name")] = endpoint
			_, _ = fmt.Fprintf(w, "<CreateTopicResponse><CreateTopicResult><TopicArn>%s</TopicArn></CreateTopicResult></CreateTopicResponse>", arnPrefix+form.Get("Name"))
		case "GetTopicAttributes":
			endpoint := f.topics[strings.TrimPrefix(form.Get("TopicArn"), arnPrefix)]
			_, _ = fmt.Fprintf(w, `<GetTopicAttributesResponse><GetTopicAttributesResult><Attributes><entry><key>EndPoint</key><value>{"EndpointAddress":%q}</value></entry></Attributes></GetTopicAttributesResult></GetTopicAttributesResponse>`, endpoint)
		default:
			http.Error(w, "unexpected action "+action, http.StatusBadRequest)
		}
	})
}

func (f *fakeNotifications) hasRule(bucket string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Contains(f.rules[bucket], "<TopicConfiguration>")
}

func (f *fakeNotifications) topic(name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.topics[name]
}

func (f *fakeNotifications) setTopic(name, endpoint string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics[name] = endpoint
}

func (f *fakeNotifications) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestBucketNotificationSetup(t *testing.T) {
	const baseURL = "http://worker:9671"
	wConf, err := app.DeepCopyStruct(workerConf)
	require.NoError(t, err)
	wConf.Api.Webhook.Enabled = true
	wConf.Api.Webhook.BaseURL = baseURL
	pConf, err := app.DeepCopyStruct(proxyConf)
	require.NoError(t, err)

	fake := &fakeNotifications{topics: map[string]string{}, rules: map[string]string{}}
	e := app.SetupEmbedded(t, wConf, pConf, app.WithStorageMiddleware("main", fake.Middleware))

	replID := func(from, to string) *pb.ReplicationID {
		return &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1", FromBucket: &from, ToBucket: &to}
	}
	add := func(t *testing.T, id *pb.ReplicationID, source pb.EventSource) {
		t.Helper()
		_, err := e.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id, EventSource: source})
		require.NoError(t, err)
	}

	t.Run("rule is kept until the last replication is deleted", func(t *testing.T) {
		r := require.New(t)
		r.NoError(e.MainClient.MakeBucket(t.Context(), "inbox", mclient.MakeBucketOptions{}))
		daily, weekly := replID("inbox", "daily"), replID("inbox", "weekly")
		add(t, daily, pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION)
		add(t, weekly, pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION)
		r.True(fake.hasRule("inbox"))

		_, err := e.PolicyClient.DeleteReplication(t.Context(), daily)
		r.NoError(err)
		r.True(fake.hasRule("inbox"), "weekly still needs the rule")

		_, err = e.PolicyClient.DeleteReplication(t.Context(), weekly)
		r.NoError(err)
		r.False(fake.hasRule("inbox"), "no replication needs the rule")
	})

	t.Run("existing topic", func(t *testing.T) {
		const topic, path = "chorus-" + user, "/webhook/main/s3-notifications"
		require.NoError(t, e.MainClient.MakeBucket(t.Context(), "topics", mclient.MakeBucketOptions{}))
		id := replID("topics", "topics")

		for _, foreign := range []string{"", "http://other:9671/events", "http://worker:9671/webhook/f1/s3-notifications"} {
			r := require.New(t)
			fake.setTopic(topic, foreign)
			_, err := e.PolicyClient.AddReplication(t.Context(), &pb.AddReplicationRequest{Id: id, EventSource: pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION})
			r.Equal(codes.InvalidArgument, status.Code(err), "endpoint %q: %v", foreign, err)
			r.Equal(foreign, fake.topic(topic), "topic must not change")
			r.False(fake.hasRule("topics"))
			_, err = e.PolicyClient.GetReplication(t.Context(), id)
			r.Equal(codes.NotFound, status.Code(err), "the failed replication is removed")
		}

		r := require.New(t)
		fake.setTopic(topic, "https://old.example.com/prefix"+path)
		add(t, id, pb.EventSource_EVENT_SOURCE_S3_NOTIFICATION)
		r.Equal(baseURL+path, fake.topic(topic), "webhook address changed")
		r.True(fake.hasRule("topics"))
		_, err := e.PolicyClient.DeleteReplication(t.Context(), id)
		r.NoError(err)
	})

	t.Run("webhook does not touch the storage", func(t *testing.T) {
		r := require.New(t)
		r.NoError(e.MainClient.MakeBucket(t.Context(), "external", mclient.MakeBucketOptions{}))
		before := fake.callCount()
		id := replID("external", "external")
		add(t, id, pb.EventSource_EVENT_SOURCE_WEBHOOK)
		repl, err := e.PolicyClient.GetReplication(t.Context(), id)
		r.NoError(err)
		r.Equal(baseURL+"/webhook/main/s3-notifications", repl.WebhookUrl)
		_, err = e.PolicyClient.DeleteReplication(t.Context(), id)
		r.NoError(err)
		r.Equal(before, fake.callCount())
	})

	t.Run("user replication returns the webhook URL", func(t *testing.T) {
		r := require.New(t)
		id := &pb.ReplicationID{User: user, FromStorage: "main", ToStorage: "f1"}
		add(t, id, pb.EventSource_EVENT_SOURCE_WEBHOOK)
		repl, err := e.PolicyClient.GetReplication(t.Context(), id)
		r.NoError(err)
		r.Equal(baseURL+"/webhook/main/s3-notifications", repl.WebhookUrl)
		list, err := e.PolicyClient.ListReplications(t.Context(), &pb.ListReplicationsRequest{})
		r.NoError(err)
		r.Len(list.Replications, 1)
		r.Equal(repl.WebhookUrl, list.Replications[0].WebhookUrl)
	})
}
