/*
 * Copyright © 2024 Clyso GmbH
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

package handler

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/hibiken/asynq"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/notifications"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/service/worker/copy"
)

type Config struct {
	SwiftRetryInterval       time.Duration  `yaml:"swiftRetryInterval"`
	PauseRetryInterval       time.Duration  `yaml:"pauseRetryInterval"`
	SwitchRetryInterval      time.Duration  `yaml:"switchRetryInterval"`
	SchedulePollInterval     time.Duration  `yaml:"schedulePollInterval"`
	QueueUpdateInterval      time.Duration  `yaml:"queueUpdateInterval"`
	TaskCheckInterval        time.Duration  `yaml:"taskCheckInterval"`
	DelayedTaskCheckInterval time.Duration  `yaml:"delayedTaskCheckInterval"`
	CopyPartConcurrency      int            `yaml:"copyPartConcurrency"`
	InitHistorySize          int            `yaml:"initHistorySize"`
	BackupPrefix             string         `yaml:"backupPrefix"`
	CustomErrRetryInterval   *time.Duration `yaml:"customErrRetryInterval,omitempty"`
	// CustomMaxRetry lowers the max retry of replication tasks: a task is dropped after this many retries.
	CustomMaxRetry *int `yaml:"customMaxRetry,omitempty"`
}

func (c *Config) Validate() error {
	if c.SwiftRetryInterval <= 0 {
		return fmt.Errorf("swiftRetryInterval must be greater than 0")
	}
	if c.PauseRetryInterval <= 0 {
		return fmt.Errorf("pauseRetryInterval must be greater than 0")
	}
	if c.SwitchRetryInterval <= 0 {
		return fmt.Errorf("switchRetryInterval must be greater than 0")
	}
	if c.SchedulePollInterval <= 0 {
		return fmt.Errorf("schedulePollInterval must be greater than 0")
	}
	if c.InitHistorySize < 0 {
		return fmt.Errorf("initHistorySize must not be negative")
	}
	if c.QueueUpdateInterval <= 0 {
		return fmt.Errorf("queueUpdateInterval must be greater than 0")
	}
	if c.TaskCheckInterval <= 0 {
		return fmt.Errorf("taskCheckInterval must be greater than 0")
	}
	if c.DelayedTaskCheckInterval <= 0 {
		return fmt.Errorf("delayedTaskCheckInterval must be greater than 0")
	}
	if c.CopyPartConcurrency <= 0 {
		return fmt.Errorf("copyPartConcurrency must be greater than 0")
	}
	prefix, isDir := strings.CutSuffix(c.BackupPrefix, "/")
	if !isDir || prefix == "." || !fs.ValidPath(prefix) {
		return fmt.Errorf("backupPrefix must be a relative path ending with '/', e.g. '.chorus/', got %q", c.BackupPrefix)
	}
	if c.CustomMaxRetry != nil && *c.CustomMaxRetry < 0 {
		return fmt.Errorf("customMaxRetry must not be negative")
	}
	return nil
}

type objectCopier interface {
	CopyObjectWithOptions(ctx context.Context, id entity.UniversalReplicationID, from, to copy.File, opts copy.Options) error
	CopyACLs(ctx context.Context, id entity.UniversalReplicationID, from, to copy.File) error
	BackupTags(ctx context.Context, id entity.UniversalReplicationID, from, to copy.File) (bool, error)
}

type svc struct {
	credsSvc                objstore.CredsService
	clients                 objstore.Clients
	versionSvc              meta.VersionService
	listStateStore          *store.MigrationObjectListStateStore
	copySvc                 objectCopier
	queueSvc                tasks.QueueService
	limit                   ratelimit.RPM
	objectLocker            *store.ObjectLocker
	bucketLocker            *store.BucketLocker
	replicationstatusLocker *store.ReplicationStatusLocker
	versionedSvc            *VersionedMigrationSvc
	notificationSvc         *notifications.Service
	policySvc               policy.Service
	conf                    *Config
}

func New(conf *Config, credsSvc objstore.CredsService, clients objstore.Clients, versionSvc meta.VersionService,
	copySvc objectCopier, queueSvc tasks.QueueService,
	limit ratelimit.RPM, listStateStore *store.MigrationObjectListStateStore,
	objectLocker *store.ObjectLocker, bucketLocker *store.BucketLocker,
	replicationstatusLocker *store.ReplicationStatusLocker, versionedSvc *VersionedMigrationSvc,
	notificationSvc *notifications.Service, policySvc policy.Service) *svc {
	return &svc{
		conf:                    conf,
		credsSvc:                credsSvc,
		clients:                 clients,
		versionSvc:              versionSvc,
		listStateStore:          listStateStore,
		copySvc:                 copySvc,
		queueSvc:                queueSvc,
		limit:                   limit,
		objectLocker:            objectLocker,
		bucketLocker:            bucketLocker,
		versionedSvc:            versionedSvc,
		replicationstatusLocker: replicationstatusLocker,
		notificationSvc:         notificationSvc,
		policySvc:               policySvc,
	}
}

func (s *svc) getClients(ctx context.Context, user, fromStorage, toStorage string) (fromClient s3client.Client, toClient s3client.Client, err error) {
	fromClient, err = s.clients.AsS3(ctx, fromStorage, user)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get S3 client for source storage %q: %w", fromStorage, applyS3ClientRetryPolicy(err))
	}

	toClient, err = s.clients.AsS3(ctx, toStorage, user)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get S3 client for destination storage %q: %w", toStorage, applyS3ClientRetryPolicy(err))
	}
	return
}

// applyS3ClientRetryPolicy allows another attempt when the credentials or
// endpoint are unavailable or the task was interrupted. Invalid settings and
// unknown users need operator action and stop the migration.
func applyS3ClientRetryPolicy(err error) error {
	if errors.Is(err, dom.ErrCredentialsUnavailable) ||
		errors.Is(err, dom.ErrStorageUnavailable) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	return fmt.Errorf("%w: %w", err, asynq.SkipRetry)
}

func (s *svc) rateLimit(ctx context.Context, storage string, methods ...s3.Method) error {
	if len(methods) == 0 {
		return nil
	}
	opts := make([]ratelimit.Opt, 0, len(methods))
	for _, m := range methods {
		opts = append(opts, ratelimit.S3Method(m))
	}
	return s.limit.StorReqN(ctx, storage, len(methods), opts...)
}
