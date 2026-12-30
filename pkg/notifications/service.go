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

package notifications

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/minio/minio-go/v7/pkg/notification"
	"github.com/rs/zerolog"

	"slices"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/objstore"
)

type Service struct {
	clients objstore.Clients
}

func WebhookPath(storage string) string {
	return "/webhook/" + storage + "/s3-notifications"
}

func NewService(clients objstore.Clients) *Service {
	return &Service{clients: clients}
}

func (s *Service) SubscribeToBucketNotifications(ctx context.Context, storage, user, bucket, agentURL string) error {
	client, err := s.clients.AsS3(ctx, storage, user)
	if err != nil {
		return err
	}
	name := topicName(user)
	arn, err := s.getOrCreateTopic(ctx, name, client.SNS(), storage, agentURL)
	if err != nil {
		return err
	}
	notifications, err := client.S3().GetBucketNotification(ctx, bucket)
	if err != nil {
		return err
	}
	id := notificationID(user, bucket)
	found := -1
	for i, topic := range notifications.TopicConfigs {
		if topic.ID == id {
			found = i
			break
		}
	}

	config := notification.TopicConfig{
		Config: notification.Config{
			ID:     id,
			Events: []notification.EventType{notification.ObjectCreatedAll, notification.ObjectRemovedAll},
		},
		Topic: arn,
	}

	if found != -1 {
		notifications.TopicConfigs[found] = config
	} else {
		notifications.TopicConfigs = append(notifications.TopicConfigs, config)
	}
	return client.S3().SetBucketNotification(ctx, bucket, notifications)
}

func (s *Service) DeleteBucketNotification(ctx context.Context, storage, user, bucket string) error {
	client, err := s.clients.AsS3(ctx, storage, user)
	if err != nil {
		return err
	}
	notifications, err := client.S3().GetBucketNotification(ctx, bucket)
	if err != nil {
		return err
	}
	id := notificationID(user, bucket)
	toRemove := -1
	for i, topic := range notifications.TopicConfigs {
		if topic.ID == id {
			toRemove = i
			break
		}
	}
	if toRemove == -1 {
		return nil
	}
	notifications.TopicConfigs = slices.Delete(notifications.TopicConfigs, toRemove, toRemove+1)
	return client.S3().SetBucketNotification(ctx, bucket, notifications)
}

func topicName(user string) string {
	return fmt.Sprintf("chorus-%s", user)
}

func notificationID(user, bucket string) string {
	bucket = strings.ReplaceAll(bucket, "-", "--")
	user = strings.ReplaceAll(user, "-", "--")
	return fmt.Sprintf("chorus-%s-%s", user, bucket)
}

func UserIDFromNotificationID(id string) (string, error) {
	if !strings.HasPrefix(id, "chorus-") {
		return "", fmt.Errorf("%w: notification id should start from 'chorus-': %s", dom.ErrInternal, id)
	}
	id = strings.TrimPrefix(id, "chorus-")
	if len(id) < 5 {
		return "", fmt.Errorf("%w: unable to extract user from notification id: %s", dom.ErrInternal, id)
	}

	for i := 1; i < len(id)-1; i++ {
		if id[i] == '-' && id[i-1] != '-' && id[i+1] != '-' {
			return strings.ReplaceAll(id[:i], "--", "-"), nil
		}
	}
	return "", fmt.Errorf("%w: unable to extract user from notification id: %s", dom.ErrInternal, id)
}

func (s *Service) getOrCreateTopic(ctx context.Context, name string, client *sns.Client, storage, agentURL string) (string, error) {
	arn, err := s.findTopicARNByName(ctx, name, client, nil)
	if err != nil && !errors.Is(err, dom.ErrNotFound) {
		return "", err
	}
	if err == nil {
		endpoint, err := topicEndpoint(ctx, client, arn)
		if err != nil {
			return "", err
		}
		if endpoint == agentURL {
			return arn, nil
		}
		if !isWebhookURL(endpoint, storage) {
			return "", fmt.Errorf("%w: topic %q already exists and does not point to a Chorus webhook of storage %q: delete the topic if it is not used and try again",
				dom.ErrInvalidArg, arn, storage)
		}
		zerolog.Ctx(ctx).Info().Str("topic", arn).Str("push_endpoint", agentURL).Msg("updating push endpoint of the notification topic")
	}
	// CreateTopic replaces the attributes of an existing topic
	attributes := map[string]string{
		"persistent":    "true",
		"push-endpoint": agentURL,
	}
	topic, err := client.CreateTopic(context.Background(), &sns.CreateTopicInput{
		Name:       aws.String(name),
		Attributes: attributes,
	})
	if err != nil {
		return "", err
	}
	if topic.TopicArn == nil {
		return "", fmt.Errorf("%w: topic arn is nil", dom.ErrInternal)
	}
	return *topic.TopicArn, nil
}

func topicEndpoint(ctx context.Context, client *sns.Client, arn string) (string, error) {
	res, err := client.GetTopicAttributes(ctx, &sns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
	if err != nil {
		return "", fmt.Errorf("unable to get attributes of topic %q: %w", arn, err)
	}
	// Ceph RGW extension: a JSON string
	var endpoint struct {
		EndpointAddress string
	}
	if err := json.Unmarshal([]byte(res.Attributes["EndPoint"]), &endpoint); err != nil {
		return "", fmt.Errorf("%w: unable to parse endpoint of topic %q: %w", dom.ErrInternal, arn, err)
	}
	return endpoint.EndpointAddress, nil
}

// The host is ignored: the webhook address of the worker may change.
func isWebhookURL(endpoint, storage string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && strings.HasSuffix(u.Path, WebhookPath(storage))
}

func (s *Service) findTopicARNByName(ctx context.Context, name string, client *sns.Client, nextToken *string) (string, error) {
	topics, err := client.ListTopics(ctx, &sns.ListTopicsInput{NextToken: nextToken})
	if err != nil {
		return "", err
	}
	if len(topics.Topics) == 0 {
		return "", dom.ErrNotFound
	}
	for _, topic := range topics.Topics {
		if topic.TopicArn == nil {
			continue
		}
		parsed, err := arn.Parse(*topic.TopicArn)
		if err == nil && parsed.Resource == name {
			return *topic.TopicArn, nil
		}
	}
	if topics.NextToken != nil && *topics.NextToken != "" {
		return s.findTopicARNByName(ctx, name, client, topics.NextToken)
	}
	return "", dom.ErrNotFound
}
