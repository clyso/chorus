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

package copy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/replication"
)

// A backup keeps its settings and wrapped name key even when the bucket
// is empty. Restore can reopen them without the original replication policy.

// Settings are decoded as one JSON document. Bound the allocation on both
// write and read so that every saved document can be restored.
const maxSettingsSize = 16 << 20

// A user may have lost every source bucket and the original policy. Inspect
// the backup buckets themselves, including those with no data objects.
func (e *Encryption) inspectBackup(ctx context.Context, client objstore.Common, id entity.UniversalReplicationID) (string, error) {
	var buckets []string
	if bucket, ok := id.AsBucketID(); ok {
		buckets = []string{bucket.ToBucket}
	} else {
		var err error
		buckets, err = client.ListBuckets(ctx)
		if err != nil {
			return "", fmt.Errorf("unable to list backup buckets: %w", err)
		}
	}

	found := false
	wrapped := e.Options.WrappedNameKey
	for _, bucket := range buckets {
		data, key, err := e.readSettings(ctx, client, bucket, nil)
		if err != nil {
			return "", fmt.Errorf("unable to open backup of bucket %q: %w", bucket, err)
		}
		if data == nil {
			continue
		}

		found = true
		if wrapped != "" && key != wrapped {
			return "", fmt.Errorf("%w: backup buckets have different object name keys", dom.ErrInvalidArg)
		}
		wrapped = key

		reader := Encryption{
			Options:      e.Options,
			Keys:         e.Keys,
			Mode:         e.Mode,
			BackupPrefix: e.BackupPrefix,
		}
		reader.Options.WrappedNameKey = key
		if err := reader.CheckBucketNames(ctx, client, bucket); err != nil {
			return "", err
		}
	}
	if !found && e.Mode == entity.ModeRestore {
		return "", fmt.Errorf("%w: no encrypted backup found under %q", dom.ErrInvalidArg, e.BackupPrefix)
	}
	return wrapped, nil
}

func (e *Encryption) ReadBackupSettings(ctx context.Context, client objstore.Common, bucket string) ([]byte, error) {
	data, _, err := e.readSettings(ctx, client, bucket, nil)
	return data, err
}

// BackupSettingsForRollback retains the exact ciphertext that passed verification.
func (e *Encryption) BackupSettingsForRollback(ctx context.Context, client objstore.Common, bucket string) ([]byte, error) {
	var raw bytes.Buffer
	if _, _, err := e.readSettings(ctx, client, bucket, &raw); err != nil {
		return nil, err
	}
	return raw.Bytes(), nil
}

func (e *Encryption) readSettings(ctx context.Context, client objstore.Common, bucket string, raw io.Writer) ([]byte, string, error) {
	id := recordID{
		encryptedBucket: bucket,
		storedKey:       replication.BackupSettingsKey(e.BackupPrefix),
		settings:        true,
	}
	stat, err := client.ObjectInfo(ctx, bucket, id.storedKey)
	if errors.Is(err, dom.ErrNotFound) || errors.Is(err, objstore.ErrBucketDoesntExist) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("unable to stat saved bucket settings: %w", err)
	}

	opened, err := id.open(ctx, e.Keys, client, *stat, raw)
	if err != nil {
		return nil, "", fmt.Errorf("unable to open saved bucket settings: %w", err)
	}
	defer opened.Close()

	stream := opened.stream
	if *stream.properties.Size > maxSettingsSize {
		return nil, "", fmt.Errorf("%w: saved bucket settings too large", dom.ErrInvalidArg)
	}

	var data bytes.Buffer
	if err := stream.writeTo(&data); err != nil {
		return nil, "", recordError(err)
	}
	if err := opened.Close(); err != nil {
		return nil, "", err
	}
	if !json.Valid(data.Bytes()) {
		return nil, "", fmt.Errorf("%w: invalid saved bucket settings", dom.ErrInvalidArg)
	}

	wrapped := stream.properties.Settings.WrappedNameKey
	if (wrapped != "") != e.Options.ObfuscateNames || e.Options.WrappedNameKey != "" && wrapped != e.Options.WrappedNameKey {
		return nil, "", fmt.Errorf("%w: backup object name settings differ from the replication", dom.ErrInvalidArg)
	}
	return data.Bytes(), wrapped, nil
}

func (opts Options) WriteBackupSettings(ctx context.Context, id entity.UniversalReplicationID,
	dst objstore.Common, bucket string, data []byte, current ReplicationStatusFunc) error {
	if len(data) > maxSettingsSize {
		return fmt.Errorf("%w: bucket settings too large", dom.ErrInvalidArg)
	}

	e := opts.Encryption
	record := recordID{
		encryptedBucket: bucket,
		storedKey:       replication.BackupSettingsKey(e.BackupPrefix),
		cipher:          e.Options.Cipher,
		settings:        true,
	}
	props := objectProperties{
		Settings: &settingsProperties{WrappedNameKey: e.Options.WrappedNameKey},
		Key:      record.storedKey,
		Size:     new(int64(len(data))),
	}

	stream, err := record.encrypt(ctx, e.Options.Format, e.Keys, props, bytes.NewReader(data))
	if err != nil {
		return recordError(err)
	}

	_, err = uploadEncrypted(ctx, dst, bucket, stream, objstore.ObjectWriteOptions{}, func() error {
		return opts.CheckReplication(ctx, id, current)
	})
	if err != nil {
		return fmt.Errorf("unable to save encrypted bucket settings: %w", err)
	}
	return nil
}
