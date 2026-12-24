/*
 * Copyright © 2026 Clyso GmbH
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

package replication

import (
	"context"
	"fmt"
	"net/http"

	"github.com/minio/minio-go/v7"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/s3client"
)

// BackupSettingsKey is the object with the bucket settings that every backup bucket has.
func BackupSettingsKey(backupPrefix string) string {
	return backupPrefix + "bucket-settings"
}

// Restore requires the caller to hold the user and replication locks.
// Returns the same errors as policy.Service CheckModeChange, and dom.ErrInvalidArg if a storage is not accessible
// or has no backup. See startRun for other errors.
func (m *Manager) Restore(ctx context.Context, uid entity.UniversalReplicationID, force bool) error {
	prev, err := m.policySvc.CheckModeChange(ctx, uid, entity.ModeRestore, force)
	if err != nil {
		return err
	}
	if err := m.checkRestoreStorages(ctx, uid); err != nil {
		return err
	}
	return m.startRun(ctx, uid, prev, entity.ModeRestore)
}

// EndRestore requires the caller to hold the user and replication locks.
// Returns the same errors as policy.Service CheckModeChange. See startRun for other errors.
func (m *Manager) EndRestore(ctx context.Context, uid entity.UniversalReplicationID, force bool) error {
	prev, err := m.policySvc.CheckModeChange(ctx, uid, entity.ModeBackup, force)
	if err != nil {
		return err
	}
	return m.startRun(ctx, uid, prev, entity.ModeBackup)
}

func (m *Manager) checkRestoreStorages(ctx context.Context, uid entity.UniversalReplicationID) error {
	storageErr := func(storage string, err error) error {
		return fmt.Errorf("%w: cannot restore: unable to access storage %q: %s", dom.ErrInvalidArg, storage, err.Error())
	}
	source, err := m.clients.AsS3(ctx, uid.FromStorage(), uid.User())
	if err != nil {
		return storageErr(uid.FromStorage(), err)
	}
	backup, err := m.clients.AsS3(ctx, uid.ToStorage(), uid.User())
	if err != nil {
		return storageErr(uid.ToStorage(), err)
	}
	var backupBuckets []string
	where := ""
	if bucketRepl, ok := uid.AsBucketID(); ok {
		if _, err := source.S3().BucketExists(ctx, bucketRepl.FromBucket); err != nil {
			return storageErr(uid.FromStorage(), err)
		}
		backupBuckets = []string{bucketRepl.ToBucket}
		where = fmt.Sprintf(" in bucket %q", bucketRepl.ToBucket)
	} else {
		if _, err := source.S3().ListBuckets(ctx); err != nil {
			return storageErr(uid.FromStorage(), err)
		}
		buckets, err := backup.S3().ListBuckets(ctx)
		if err != nil {
			return storageErr(uid.ToStorage(), err)
		}
		for _, bucket := range buckets {
			backupBuckets = append(backupBuckets, bucket.Name)
		}
	}
	for _, bucket := range backupBuckets {
		ok, err := m.hasBackup(ctx, backup, bucket)
		if err != nil {
			return storageErr(uid.ToStorage(), err)
		}
		if ok {
			return nil
		}
	}
	return fmt.Errorf("%w: cannot restore: no backup found on storage %q%s: worker.backupPrefix is %q and must be the same as when the backup was made",
		dom.ErrInvalidArg, uid.ToStorage(), where, m.backupPrefix)
}

func (m *Manager) hasBackup(ctx context.Context, client s3client.Client, bucket string) (bool, error) {
	_, err := client.S3().StatObject(ctx, bucket, BackupSettingsKey(m.backupPrefix), minio.StatObjectOptions{})
	if err == nil {
		return true, nil
	}
	if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
		return false, nil
	}
	return false, err
}
