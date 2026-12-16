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

package objstore

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

const subscriptionRetryDelay = time.Second

func (s *credsSvc) watch(ctx context.Context) {
	settings := s.config.DynamicCredentials
	timer := time.NewTimer(settings.PollInterval)
	defer timer.Stop()

	var changed chan struct{}
	if client, ok := s.client.(*redis.Client); settings.Notifications && ok {
		changed = make(chan struct{}, 1)
		go watchCredentialHash(ctx, client, changed)
	}

	for {
		var err error
		select {
		case <-ctx.Done():
			return
		case <-changed:
			err = s.refresh(ctx)
		case <-timer.C:
			err = s.sync(ctx)
		}

		if err != nil && ctx.Err() == nil {
			zerolog.Ctx(ctx).Error().Err(err).Msg("unable to refresh dynamic credentials")
		}
		// A subscription can stay connected while emission is disabled.
		// Check the revision after every quiet interval, even when subscribed.
		timer.Reset(settings.PollInterval)
	}
}

// go-redis resubscribes on reconnect. Each acknowledgement requires the
// same full read as a change because Redis does not replay missed events.
func watchCredentialHash(ctx context.Context, client *redis.Client, changed chan<- struct{}) {
	channel := fmt.Sprintf("__keyspace@%d__:%s", client.Options().DB, redisHashKey)
	sub := client.Subscribe(ctx, channel)

	// A blocked Receive needs the subscription socket to close at shutdown.
	closeSub := func() {
		if err := sub.Close(); err != nil && ctx.Err() == nil {
			zerolog.Ctx(ctx).Warn().Msg("unable to close the credential subscription")
		}
	}
	stop := context.AfterFunc(ctx, closeSub)
	defer func() {
		if stop() {
			closeSub()
		}
	}()

	for ctx.Err() == nil {
		message, err := sub.Receive(ctx)
		if err != nil {
			if redis.IsPermissionError(err) {
				zerolog.Ctx(ctx).Warn().Msg("Redis denied credential notifications, continuing with polling")
				return
			}

			// A server outage must not turn repeated dial failures into a busy loop.
			select {
			case <-ctx.Done():
				return
			case <-time.After(subscriptionRetryDelay):
				continue
			}
		}

		switch message.(type) {
		case *redis.Subscription, *redis.Message:
			// One pending read covers every update received before it starts.
			select {
			case changed <- struct{}{}:
			default:
			}
		}
	}
}
