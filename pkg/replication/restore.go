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
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
)

const settingsPrefixBytes = 512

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
	if err := m.checkRestoreStorages(ctx, uid, prev.Encryption); err != nil {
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

func (m *Manager) checkRestoreStorages(ctx context.Context, uid entity.UniversalReplicationID, encryption *entity.ReplicationEncryption) error {
	source, err := m.clients.AsCommon(ctx, uid.FromStorage(), uid.User())
	if err == nil {
		if bucket, ok := uid.AsBucketID(); ok {
			_, err = source.BucketExists(ctx, bucket.FromBucket)
		} else {
			_, err = source.ListBuckets(ctx)
		}
	}
	if err != nil {
		return fmt.Errorf("%w: cannot restore: unable to access storage %q: %w", dom.ErrInvalidArg, uid.FromStorage(), err)
	}
	if encryption == nil {
		return m.CheckPlainBackup(ctx, uid, entity.ModeRestore)
	}
	if m.checkEncryptedBackup == nil {
		return fmt.Errorf("%w: encrypted backup validation unavailable", dom.ErrInternal)
	}
	if err := m.checkEncryptedBackup(ctx, uid, encryption); err != nil {
		return fmt.Errorf("%w: cannot restore: unable to open backup on storage %q: %w", dom.ErrInvalidArg, uid.ToStorage(), err)
	}
	return nil
}

// CheckPlainBackup prevents a missing key option from admitting a plaintext
// writer. A live PUT could otherwise run even if the settings task failed.
func (m *Manager) CheckPlainBackup(ctx context.Context, uid entity.UniversalReplicationID, mode entity.ReplicationMode) error {
	backup, err := m.clients.AsCommon(ctx, uid.ToStorage(), uid.User())
	if err != nil {
		return fmt.Errorf("%w: unable to access storage %q: %w", dom.ErrInvalidArg, uid.ToStorage(), err)
	}
	var buckets []string
	where := ""
	if id, ok := uid.AsBucketID(); ok {
		buckets = []string{id.ToBucket}
		where = fmt.Sprintf(" in bucket %q", id.ToBucket)
	} else {
		// A user backup follows the source listing. A restore must also find
		// buckets that no longer exist on the source.
		inventory := backup
		if mode == entity.ModeBackup {
			inventory, err = m.clients.AsCommon(ctx, uid.FromStorage(), uid.User())
			if err != nil {
				return fmt.Errorf("%w: unable to access storage %q: %w", dom.ErrInvalidArg, uid.FromStorage(), err)
			}
		}
		buckets, err = inventory.ListBuckets(ctx)
		if err != nil {
			return fmt.Errorf("%w: unable to list buckets: %w", dom.ErrInvalidArg, err)
		}
	}
	found := false
	for _, bucket := range buckets {
		ok, err := m.hasPlainBackup(ctx, backup, bucket)
		if err != nil {
			return fmt.Errorf("%w: unable to open backup of bucket %q: %w", dom.ErrInvalidArg, bucket, err)
		}
		found = found || ok
	}
	if !found && mode == entity.ModeRestore {
		return fmt.Errorf("%w: cannot restore: no backup found on storage %q%s: worker.backupPrefix is %q and must be the same as when the backup was made",
			dom.ErrInvalidArg, uid.ToStorage(), where, m.backupPrefix)
	}
	return nil
}

func (m *Manager) hasPlainBackup(ctx context.Context, client objstore.Common, bucket string) (bool, error) {
	key := BackupSettingsKey(m.backupPrefix)
	body, err := client.GetObject(ctx, bucket, key)
	if errors.Is(err, dom.ErrNotFound) || errors.Is(err, objstore.ErrBucketDoesntExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// Plain settings are a JSON object. The first token distinguishes
	// them without depending on any particular encryption format.
	first, err := json.NewDecoder(io.LimitReader(body, settingsPrefixBytes)).Token()
	if closeErr := body.Close(); closeErr != nil {
		return false, closeErr
	}
	if err != nil || first != json.Delim('{') {
		return false, fmt.Errorf("%w: saved bucket settings are encrypted or invalid", dom.ErrInvalidArg)
	}
	return true, nil
}
