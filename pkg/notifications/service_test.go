package notifications

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/stretchr/testify/require"
)

func TestUserIDFromNotificationID(t *testing.T) {
	type args struct {
		bucket string
		user   string
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr bool
	}{
		{
			name: "simple case",
			args: args{
				bucket: "bucket",
				user:   "user",
			},
			want:    "user",
			wantErr: false,
		},
		{
			name: "bucket with dash",
			args: args{
				bucket: "bucket-name",
				user:   "user",
			},
			want:    "user",
			wantErr: false,
		},
		{
			name: "user with dash",
			args: args{
				bucket: "bucket",
				user:   "user-name",
			},
			want:    "user-name",
			wantErr: false,
		},
		{
			name: "user and bucket with dash",
			args: args{
				bucket: "bucket-name",
				user:   "user-name",
			},
			want:    "user-name",
			wantErr: false,
		},
		{
			name: "bucket with 2 dash",
			args: args{
				bucket: "bucket--name",
				user:   "user",
			},
			want:    "user",
			wantErr: false,
		},
		{
			name: "user with 2 dash",
			args: args{
				bucket: "bucket",
				user:   "user--name",
			},
			want:    "user--name",
			wantErr: false,
		},
		{
			name: "user and bucket with 2 dash",
			args: args{
				bucket: "bucket--name",
				user:   "user--name",
			},
			want:    "user--name",
			wantErr: false,
		},
		{
			name: "bucket with 3 dash",
			args: args{
				bucket: "bucket---name",
				user:   "user",
			},
			want:    "user",
			wantErr: false,
		},
		{
			name: "user with 3 dash",
			args: args{
				bucket: "bucket",
				user:   "user---name",
			},
			want:    "user---name",
			wantErr: false,
		},
		{
			name: "user and bucket with 3 dash",
			args: args{
				bucket: "bucket---name",
				user:   "user---name",
			},
			want:    "user---name",
			wantErr: false,
		},
		{
			name: "bucket with mixed dash",
			args: args{
				bucket: "bucket-na--m---e",
				user:   "user",
			},
			want:    "user",
			wantErr: false,
		},
		{
			name: "user with mixed dash",
			args: args{
				bucket: "bucket",
				user:   "user-na--m---e",
			},
			want:    "user-na--m---e",
			wantErr: false,
		},
		{
			name: "user and bucket with mixed dash",
			args: args{
				bucket: "bucket-na--m---e",
				user:   "user-na--m---e",
			},
			want:    "user-na--m---e",
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := notificationID(tt.args.user, tt.args.bucket)
			got, err := UserIDFromNotificationID(id)
			if (err != nil) != tt.wantErr {
				t.Errorf("UserIDFromNotificationID() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("UserIDFromNotificationID() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetOrCreateTopic(t *testing.T) {
	const arnPrefix = "arn:aws:sns:default::"
	agentURL := "http://worker" + WebhookPath("main")

	tests := []struct {
		name        string
		existing    []string
		wantCreated bool
	}{
		{name: "same name exists", existing: []string{arnPrefix + "chorus-bob"}},
		{name: "same name after longer name", existing: []string{arnPrefix + "chorus-chorus-bob", arnPrefix + "chorus-bob"}},
		{name: "only longer name exists", existing: []string{arnPrefix + "chorus-chorus-bob"}, wantCreated: true},
		{name: "invalid arn is skipped", existing: []string{"chorus-bob"}, wantCreated: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			var created []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch action := req.FormValue("Action"); action {
				case "ListTopics":
					members := ""
					for _, topicARN := range tt.existing {
						members += "<member><TopicArn>" + topicARN + "</TopicArn></member>"
					}
					_, _ = fmt.Fprintf(w, "<ListTopicsResponse><ListTopicsResult><Topics>%s</Topics></ListTopicsResult></ListTopicsResponse>", members)
				case "CreateTopic":
					created = append(created, req.FormValue("Name"))
					_, _ = fmt.Fprintf(w, "<CreateTopicResponse><CreateTopicResult><TopicArn>%s</TopicArn></CreateTopicResult></CreateTopicResponse>", arnPrefix+req.FormValue("Name"))
				case "GetTopicAttributes":
					_, _ = fmt.Fprintf(w, `<GetTopicAttributesResponse><GetTopicAttributesResult><Attributes><entry><key>EndPoint</key><value>{"EndpointAddress":%q}</value></entry></Attributes></GetTopicAttributesResult></GetTopicAttributesResponse>`, agentURL)
				default:
					http.Error(w, "unexpected action "+action, http.StatusBadRequest)
				}
			}))
			defer srv.Close()
			client := sns.New(sns.Options{
				BaseEndpoint: aws.String(srv.URL),
				Region:       "default",
				Credentials:  credentials.NewStaticCredentialsProvider("key", "secret", ""),
			})

			got, err := NewService(nil).getOrCreateTopic(t.Context(), topicName("bob"), client, "main", agentURL)
			r.NoError(err)
			r.Equal(arnPrefix+"chorus-bob", got)
			if tt.wantCreated {
				r.Equal([]string{"chorus-bob"}, created, "the requested topic should be created")
			} else {
				r.Empty(created, "an existing topic should be reused")
			}
		})
	}
}
