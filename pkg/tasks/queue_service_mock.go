// Copyright 2025 Clyso GmbH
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

package tasks

import (
	"context"
	"fmt"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
)

var _ QueueService = (*QueueServiceMock)(nil)

type QueueServiceMock struct {
	Queues map[string]int
	Paused map[string]bool
}

func (q *QueueServiceMock) EnqueueTask(ctx context.Context, task any) error {
	return nil
}

func (q *QueueServiceMock) RemoveTasks(ctx context.Context, queueName string) (int, error) {
	if _, ok := q.Queues[queueName]; ok {
		q.Queues[queueName] = 0
	}
	return 0, nil
}

// InitReplicationInProgress test helper to initialize queues for replication in progress
func (q *QueueServiceMock) InitReplicationInProgress(id entity.UniversalReplicationID) {
	queue := InitMigrationListQueue(id)
	q.Queues[queue] = 1 // not empty
}

// InitReplicationDone test helper to make init replication queues empty
func (q *QueueServiceMock) InitReplicationDone(id entity.UniversalReplicationID) {
	queue := InitMigrationListQueue(id)
	q.Queues[queue] = 0 // empty
	queue = InitMigrationCopyQueue(id)
	q.Queues[queue] = 0 // empty
}

// EventReplicationInProgress test helper to make event replication queue non-empty
func (q *QueueServiceMock) EventReplicationInProgress(id entity.UniversalReplicationID) {
	queue := EventMigrationQueue(id)
	q.Queues[queue] = 1 // not empty
}

func (q *QueueServiceMock) EventReplicationLag(id entity.UniversalReplicationID, lag int) {
	queue := EventMigrationQueue(id)
	q.Queues[queue] = lag
}

// EventReplicationDone test helper to make event replication queue empty
func (q *QueueServiceMock) EventReplicationDone(id entity.UniversalReplicationID) {
	queue := EventMigrationQueue(id)
	q.Queues[queue] = 0 // empty
}

func Reset(q *QueueServiceMock) {
	q.Queues = make(map[string]int)
	q.Paused = make(map[string]bool)
}

func (q *QueueServiceMock) UnprocessedCount(ctx context.Context, ignoreNotfound bool, queueName ...string) (int, error) {
	if len(queueName) == 0 {
		return 0, fmt.Errorf("%w: no queues specified", dom.ErrInvalidArg)
	}
	result := 0
	for _, name := range queueName {
		size, exists := q.Queues[name]
		if ignoreNotfound && !exists {
			continue
		}
		if !exists {
			return 0, fmt.Errorf("%w: queue %s does not exist", dom.ErrNotFound, name)
		}
		result += size
	}
	return result, nil
}

func (q *QueueServiceMock) Stats(ctx context.Context, queueName string) (*QueueStats, error) {
	count, err := q.UnprocessedCount(ctx, false, queueName)
	if err != nil {
		return nil, err
	}
	return &QueueStats{
		Unprocessed: count,
		Paused:      q.Paused[queueName],
		// ignore other stats for mock
	}, nil

}

func (q *QueueServiceMock) Delete(ctx context.Context, queueName string, force bool) error {
	count, err := q.UnprocessedCount(ctx, false, queueName)
	if err != nil {
		return err
	}
	if !force && count > 0 {
		return fmt.Errorf("%w: queue %s is not empty, cannot delete without force", dom.ErrInvalidArg, queueName)
	}
	delete(q.Queues, queueName)
	delete(q.Paused, queueName)
	return nil
}

func (q *QueueServiceMock) Stop(ctx context.Context, queues ...string) error {
	if q.Paused == nil {
		q.Paused = map[string]bool{}
	}
	for _, queue := range queues {
		q.Paused[queue] = true
	}
	return nil
}

func (q *QueueServiceMock) Purge(ctx context.Context, queues ...string) error {
	for _, queue := range queues {
		delete(q.Queues, queue)
		delete(q.Paused, queue)
	}
	return nil
}

func (q *QueueServiceMock) IsPaused(ctx context.Context, queueName string) (bool, error) {
	_, err := q.UnprocessedCount(ctx, false, queueName)
	if err != nil {
		return false, err
	}
	return q.Paused[queueName], nil
}

func (q *QueueServiceMock) Pause(ctx context.Context, queueName string) error {
	_, err := q.UnprocessedCount(ctx, false, queueName)
	if err != nil {
		return err
	}
	q.Paused[queueName] = true
	return nil
}

func (q *QueueServiceMock) Resume(ctx context.Context, queueName string) error {
	_, err := q.UnprocessedCount(ctx, false, queueName)
	if err != nil {
		return err
	}
	q.Paused[queueName] = false
	return nil
}
