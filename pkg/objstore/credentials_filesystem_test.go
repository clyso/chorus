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
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/swift"
)

const (
	caseVariantStorage      = "Source"
	healthyAlias            = "healthy"
	filesystemRecordLimit   = 1 << 20
	existingFileMode        = 0o644
	oversizedAliasLength    = 1 << 16
	wantSharedDirectoryMode = 0o750
	wantSharedFileMode      = 0o640
	readOnlyFileMode        = 0o400
	readOnlyDirectoryMode   = 0o500
	traverseOnlyMode        = 0o100
)

const (
	directoryProvider      = "mounted"
	filesystemPeer         = "peer"
	filesystemSwift        = "archive"
	directoryMode          = 0o700
	credentialMode         = 0o600
	filesystemPollInterval = time.Hour
	filesystemMaxStale     = 2 * time.Hour

	// Specify the operator's on-disk format independently of the production encoder.
	filesystemS3Record    = `{"accessKeyID":"test-key","secretAccessKey":"test-value"}`
	filesystemPeerRecord  = `{"accessKeyID":"peer-key","secretAccessKey":"peer-value"}`
	filesystemSwiftRecord = `{"username":"swift-user","password":"swift-value","domainName":"region","tenantName":"tenant"}`
)

func filesystemTestConfig(directory string, mode CredentialProviderMode) providerTestConfig {
	storage := Config{
		Main: providerStorage,
		Storages: map[string]Storage{
			providerStorage: {
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: directoryProvider,
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			},
			filesystemPeer: {
				CommonConfig: CommonConfig{
					Type:               dom.S3,
					CredentialProvider: directoryProvider,
				},
				S3: &s3.Storage{StorageAddress: validS3.StorageAddress},
			},
			filesystemSwift: {
				CommonConfig: CommonConfig{
					Type:               dom.Swift,
					CredentialProvider: directoryProvider,
				},
				Swift: &swift.Storage{StorageAddress: validSwift.StorageAddress},
			},
		},
	}

	providers := CredentialProviders{
		directoryProvider: {
			Type: CredentialProviderFilesystem,
			Mode: mode,
			Filesystem: &FilesystemCredentialConfig{
				Directory: directory,
				CredentialCacheConfig: CredentialCacheConfig{
					PollInterval: filesystemPollInterval,
					MaxStale:     filesystemMaxStale,
				},
			},
		},
	}

	return providerTestConfig{
		Storage:             storage,
		CredentialProviders: providers,
	}
}

func filesystemService(t *testing.T, directory string, mode CredentialProviderMode) *credsSvc {
	t.Helper()
	r := require.New(t)

	config := filesystemTestConfig(directory, mode)
	r.NoError(config.Storage.ValidateWithProviders(config.CredentialProviders))
	svc, err := NewCredsSvcWithProviders(t.Context(), &config.Storage, config.CredentialProviders, nil)
	r.NoError(err)
	return svc
}

func writeCredentialFile(t *testing.T, path, document string) {
	t.Helper()
	r := require.New(t)

	r.NoError(os.MkdirAll(filepath.Dir(path), directoryMode))
	r.NoError(os.WriteFile(path, []byte(document), credentialMode))
}

func TestFilesystemCredentialDiscovery(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()

	t.Log("prefill the same alias on two S3 storages and a Swift archive")
	sourceFile := filepath.Join(directory, "S3", providerStorage, providerAlias)
	writeCredentialFile(t, sourceFile, filesystemS3Record)
	writeCredentialFile(t, filepath.Join(directory, "S3", filesystemPeer, providerAlias), filesystemPeerRecord)
	writeCredentialFile(t, filepath.Join(directory, "SWIFT", filesystemSwift, providerAlias), filesystemSwiftRecord)

	// Neither an untyped path nor a pending rename may become a credential.
	writeCredentialFile(t, filepath.Join(directory, providerStorage, "other"), filesystemPeerRecord)
	writeCredentialFile(t, filepath.Join(filepath.Dir(sourceFile), ".chorus-pending"), "partial")

	svc := filesystemService(t, directory, "")
	for _, view := range svc.views {
		r.NoError(view.source.refresh(ctx))
		r.Equal(filesystemMaxStale, view.maxStale)
	}

	t.Log("check discovery, incoming authentication and outgoing alias lookup separately")
	users, err := svc.ListUserIdentities(providerStorage)
	r.NoError(err)
	r.Equal([]UserIdentity{
		{
			Alias:     providerAlias,
			AccessKey: providerAccessKey,
		},
	}, users)

	alias, source, err := svc.FindS3Credentials(providerStorage, providerAccessKey)
	r.NoError(err)
	r.Equal(providerAlias, alias)
	r.True(source.AccessKeyID == providerAccessKey && source.SecretAccessKey == providerSecret)

	peer, err := svc.GetS3Credentials(filesystemPeer, providerAlias)
	r.NoError(err)
	r.True(peer.AccessKeyID == "peer-key" && peer.SecretAccessKey == "peer-value")

	_, _, err = svc.FindS3Credentials(filesystemPeer, source.AccessKeyID)
	r.ErrorIs(err, dom.ErrNotFound)

	archive, err := svc.GetSwiftCredentials(filesystemSwift, providerAlias)
	r.NoError(err)

	expected := swift.Credentials{
		Username:   "swift-user",
		Password:   "swift-value",
		DomainName: "region",
		TenantName: "tenant",
	}
	r.True(expected == archive, "the Swift record must retain all four fields")

	t.Log("use the public Swift username when a caller supplies only the original service interface")
	identities, err := ListUserIdentities(aliasOnlyService{CredsService: svc}, filesystemSwift)
	r.NoError(err)
	r.Len(identities, 1)
	r.Equal(providerAlias, identities[0].Alias)
	r.Equal(expected.Username, identities[0].AccessKey)

	t.Log("reject writes by default and remove only the alias deleted by the operator")
	r.ErrorIs(svc.SetS3Credentials(ctx, providerStorage, providerAlias, peer), dom.ErrCredentialsReadOnly)

	raw, err := os.ReadFile(sourceFile)
	r.NoError(err)
	r.True(string(raw) == filesystemS3Record)

	r.NoError(os.Remove(sourceFile))
	r.NoError(svc.views[providerStorage].source.refresh(ctx))
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrNotFound)

	_, _, err = svc.FindS3Credentials(providerStorage, providerAccessKey)
	r.ErrorIs(err, dom.ErrNotFound)

	r.NoError(svc.HasUser(filesystemPeer, providerAlias))
	r.NoError(svc.HasUser(filesystemSwift, providerAlias))
}

func TestFilesystemCredentialExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		directory := t.TempDir()
		file := filepath.Join(directory, "S3", providerStorage, providerAlias)
		writeCredentialFile(t, file, filesystemS3Record)

		t.Log("let the initial poll load the record and hold the next refresh")
		svc := filesystemService(t, directory, CredentialReadOnly)
		synctest.Wait()
		r.NoError(svc.HasUser(providerStorage, providerAlias))
		source := svc.views[providerStorage].source

		func() {
			r.NoError(source.lock.Acquire(t.Context(), 1))
			defer source.lock.Release(1)

			t.Log("check the age limit on the cached record with the virtual clock")
			time.Sleep(filesystemMaxStale - time.Nanosecond)
			r.NoError(svc.HasUser(providerStorage, providerAlias))
			time.Sleep(time.Nanosecond)
			r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)
		}()

		t.Log("resume polling and verify that the same file becomes usable again")
		synctest.Wait()
		r.NoError(svc.HasUser(providerStorage, providerAlias))
	})
}

func TestFilesystemDirectoryAvailability(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := filepath.Join(t.TempDir(), "credentials")
	svc := filesystemService(t, directory, CredentialReadOnly)
	source := svc.views[providerStorage].source

	t.Log("a missing configured root is unavailable and read-only startup creates nothing")
	r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)

	// Management callers must receive the failure even through an interface value.
	var credentials CredsService = svc
	_, err := ListUserIdentities(credentials, providerStorage)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.Nil(credentials.ListUsers(providerStorage))

	_, err = os.Stat(directory)
	r.ErrorIs(err, fs.ErrNotExist)

	t.Log("an existing empty root has no users and needs no storage directory")
	r.NoError(os.Mkdir(directory, directoryMode))
	r.NoError(source.refresh(ctx))
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrNotFound)
	entries, err := os.ReadDir(directory)
	r.NoError(err)
	r.Empty(entries)

	t.Log("a lost mount must not be reported as a successful empty scan")
	file := filepath.Join(directory, "S3", providerStorage, providerAlias)
	writeCredentialFile(t, file, filesystemS3Record)
	r.NoError(source.refresh(ctx))
	r.NoError(svc.HasUser(providerStorage, providerAlias))

	r.NoError(os.Rename(directory, filepath.Join(filepath.Dir(directory), "unmounted")))
	r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)
}

type filesystemSpellingCase struct {
	name      string
	existing  string
	requested string
}

func TestFilesystemCredentialSpelling(t *testing.T) {
	if !filesystemWritesSupported {
		t.Skip("atomic filesystem writes require Unix")
	}

	for _, tt := range []filesystemSpellingCase{
		{
			name:      "case",
			existing:  "backup",
			requested: "Backup",
		},
		{
			name:      "normalization",
			existing:  "Cafe\u0301",
			requested: "Café",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			directory := t.TempDir()
			storage := filepath.Join(directory, "S3", providerStorage)
			original := filepath.Join(storage, tt.existing)
			writeCredentialFile(t, original, filesystemS3Record)

			// A volume can combine spellings even on a normally case-sensitive host.
			_, lookupErr := os.Stat(filepath.Join(storage, tt.requested))
			if lookupErr != nil {
				r.ErrorIs(lookupErr, fs.ErrNotExist)
			}

			t.Log("attempt to create a different key without changing the existing alias")
			svc := filesystemService(t, directory, CredentialReadWrite)
			second := s3.CredentialsV4{
				AccessKeyID:     "different-key",
				SecretAccessKey: "different-secret",
			}
			writeErr := svc.SetS3Credentials(t.Context(), providerStorage, tt.requested, second)

			raw, err := os.ReadFile(original)
			r.NoError(err)
			r.True(string(raw) == filesystemS3Record, "creating a different spelling changed the original file")
			if lookupErr == nil {
				r.ErrorIs(writeErr, dom.ErrInvalidArg)
				r.NoError(svc.HasUser(providerStorage, tt.existing), "rejecting the request must leave the verified pair available")
				return
			}

			r.NoError(writeErr)
			r.NoError(svc.HasUser(providerStorage, tt.existing))
			r.NoError(svc.HasUser(providerStorage, tt.requested))
		})
	}
}

func TestFilesystemStorageSpelling(t *testing.T) {
	r := require.New(t)
	directory := t.TempDir()
	root := filepath.Join(directory, "S3")
	writeCredentialFile(t, filepath.Join(root, providerStorage, providerAlias), filesystemS3Record)

	t.Log("a second spelling of the storage must never expose the existing user's pair")
	provider := filesystemCredentialProvider{
		directory: directory,
		kind:      dom.S3,
		storage:   caseVariantStorage,
	}
	_, err := provider.readPair(t.Context(), caseVariantStorage, providerAlias)
	_, lookupErr := os.Stat(filepath.Join(root, caseVariantStorage))
	if lookupErr == nil {
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		return
	}

	r.ErrorIs(lookupErr, fs.ErrNotExist)
	r.ErrorIs(err, dom.ErrNotFound)
}

type invalidCredentialFile struct {
	name     string
	contents string
}

func TestFilesystemPartialScan(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	directory := t.TempDir()
	storage := filepath.Join(directory, "S3", providerStorage)
	target := filepath.Join(storage, providerAlias)
	writeCredentialFile(t, filepath.Join(storage, healthyAlias), filesystemPeerRecord)
	writeCredentialFile(t, target, filesystemS3Record)

	svc := filesystemService(t, directory, CredentialReadOnly)
	source := svc.views[providerStorage].source
	r.NoError(source.refresh(ctx))
	r.NoError(svc.HasUser(providerStorage, providerAlias))

	t.Log("replace a verified file with unreadable data while keeping its peer intact")
	for _, tt := range []invalidCredentialFile{
		{
			name:     "missingField",
			contents: `{"accessKeyID":"test-key"}`,
		},
		{
			name:     "duplicateField",
			contents: `{"accessKeyID":"test-key","accessKeyID":"other","secretAccessKey":"test-value"}`,
		},
		{
			name:     "unknownField",
			contents: `{"accessKeyID":"test-key","secretAccessKey":"test-value","extra":"unrecognized"}`,
		},
		{
			name:     "wrongStorageType",
			contents: filesystemSwiftRecord,
		},
		{
			name:     "invalidJSON",
			contents: providerSecret,
		},
		{
			name:     "oversize",
			contents: filesystemS3Record + strings.Repeat(" ", filesystemRecordLimit),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			writeCredentialFile(t, target, tt.contents)
			err := source.refresh(ctx)
			r.ErrorIs(err, errCredentialPartial)
			r.False(strings.Contains(err.Error(), providerSecret), "the file contents must stay out of errors")

			r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)
			r.NoError(svc.HasUser(providerStorage, healthyAlias))
			_, err = svc.ListUserIdentities(providerStorage)
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
			_, _, err = svc.FindS3Credentials(providerStorage, "peer-key")
			r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		})
	}

	t.Log("reject ambiguous access keys, then recover discovery after repairing the file")
	writeCredentialFile(t, target, filesystemPeerRecord)
	r.NoError(source.refresh(ctx))
	_, _, err := svc.FindS3Credentials(providerStorage, "peer-key")
	r.ErrorIs(err, dom.ErrNotFound)
	r.NoError(svc.HasUser(providerStorage, providerAlias))

	writeCredentialFile(t, target, filesystemS3Record)
	r.NoError(source.refresh(ctx))
	alias, _, err := svc.FindS3Credentials(providerStorage, providerAccessKey)
	r.NoError(err)
	r.Equal(providerAlias, alias)
}

func TestFilesystemProjectedDirectory(t *testing.T) {
	r := require.New(t)
	if runtime.GOOS == "windows" {
		t.Skip("projected volumes use Unix symlinks")
	}

	ctx := t.Context()
	directory := t.TempDir()
	revision := func(name string) string {
		return filepath.Join(directory, name, "S3", providerStorage, providerAlias)
	}

	t.Log("expose an operator-managed projection through the top-level S3 directory")
	writeCredentialFile(t, revision("first"), filesystemS3Record)
	writeCredentialFile(t, revision("second"), filesystemPeerRecord)
	current := filepath.Join(directory, "..data")
	r.NoError(os.Symlink("first", current))
	r.NoError(os.Symlink(filepath.Join("..data", "S3"), filepath.Join(directory, "S3")))

	svc := filesystemService(t, directory, CredentialReadOnly)
	source := svc.views[providerStorage].source
	r.NoError(source.refresh(ctx))
	_, _, err := svc.FindS3Credentials(providerStorage, providerAccessKey)
	r.NoError(err)

	t.Log("swap the data link and verify that the next scan opens the new directory")
	next := filepath.Join(directory, "..next")
	r.NoError(os.Symlink("second", next))
	r.NoError(os.Rename(next, current))
	r.NoError(source.refresh(ctx))

	_, _, err = svc.FindS3Credentials(providerStorage, providerAccessKey)
	r.ErrorIs(err, dom.ErrNotFound)
	_, _, err = svc.FindS3Credentials(providerStorage, "peer-key")
	r.NoError(err)

	t.Log("a link in place of a credential must not import a record from another directory")
	outside := filepath.Join(t.TempDir(), "elsewhere")
	writeCredentialFile(t, outside, filesystemS3Record)
	r.NoError(os.Remove(revision("second")))
	r.NoError(os.Symlink(outside, revision("second")))

	r.ErrorIs(source.refresh(ctx), errCredentialPartial)
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)

	t.Log("a broken projection must not report that all aliases were deleted")
	r.NoError(os.Remove(current))
	r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)
}

func TestFilesystemCredentialWrites(t *testing.T) {
	r := require.New(t)
	if !filesystemWritesSupported {
		t.Skip("atomic filesystem writes require Unix")
	}

	directory := t.TempDir()
	ctx := t.Context()
	svc := filesystemService(t, directory, CredentialReadWrite)
	storage := filepath.Join(directory, "S3", providerStorage)
	file := filepath.Join(storage, providerAlias)

	pair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}

	t.Log("create one extensionless record through the normal S3 setter")
	r.NoError(svc.SetS3Credentials(ctx, providerStorage, providerAlias, pair))
	stored, err := svc.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(stored == pair)

	info, err := os.Stat(storage)
	r.NoError(err)
	r.Equal(fs.FileMode(directoryMode), info.Mode().Perm())

	// Holding the previous file open distinguishes rename from truncation.
	r.NoError(os.Chmod(file, existingFileMode))
	previous, err := os.Open(file)
	r.NoError(err)
	t.Cleanup(func() { r.NoError(previous.Close()) })

	t.Log("rotate the secret while a reader still holds the original file")
	pair.SecretAccessKey = rotatedProviderSecret
	r.NoError(svc.SetS3Credentials(ctx, providerStorage, providerAlias, pair))
	before, err := io.ReadAll(previous)
	r.NoError(err)
	r.True(string(before) == filesystemS3Record, "an existing reader must see the complete original record")

	entries, err := os.ReadDir(storage)
	r.NoError(err)
	r.Len(entries, 1, "no temporary file may remain after replacement")
	r.Equal(providerAlias, entries[0].Name())
	info, err = entries[0].Info()
	r.NoError(err)
	r.Equal(fs.FileMode(credentialMode), info.Mode().Perm())

	t.Log("persist a Swift pair through the same provider under its own storage type")
	archive := swift.Credentials{
		Username:   "swift-user",
		Password:   "swift-value",
		DomainName: "region",
		TenantName: "tenant",
	}
	r.NoError(svc.SetSwiftCredentials(ctx, filesystemSwift, providerAlias, archive))

	raw, err := os.ReadFile(filepath.Join(directory, "SWIFT", filesystemSwift, providerAlias))
	r.NoError(err)
	r.True(string(raw) == filesystemSwiftRecord, "the Swift file must contain the documented record")

	t.Log("start a fresh reader with no Redis client and verify both persisted pairs")
	restarted := filesystemService(t, directory, CredentialReadOnly)
	r.NoError(restarted.views[providerStorage].source.refresh(ctx))
	r.NoError(restarted.views[filesystemSwift].source.refresh(ctx))

	restored, err := restarted.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(pair == restored, "the replacement must survive restart")
	restoredSwift, err := restarted.GetSwiftCredentials(filesystemSwift, providerAlias)
	r.NoError(err)
	r.True(archive == restoredSwift)
}

func TestFilesystemWriteCoordination(t *testing.T) {
	r := require.New(t)
	if !filesystemWritesSupported {
		t.Skip("atomic filesystem writes require Unix")
	}

	ctx := t.Context()
	directory := t.TempDir()
	first := filesystemService(t, directory, CredentialReadWrite)
	second := filesystemService(t, directory, CredentialReadWrite)
	pair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}

	t.Log("hold the operator lock and verify a competing writer neither waits nor creates files")
	lock := flock.New(directory, flock.SetFlag(os.O_RDONLY))
	acquired, err := lock.TryLock()
	r.NoError(err)
	r.True(acquired)
	t.Cleanup(func() { r.NoError(lock.Close()) })

	r.ErrorIs(first.SetS3Credentials(ctx, providerStorage, providerAlias, pair), dom.ErrCredentialsConflict)
	entries, err := os.ReadDir(directory)
	r.NoError(err)
	r.Empty(entries)

	t.Log("let a writer claim the key after another service cached an empty directory")
	r.NoError(second.views[providerStorage].source.refresh(ctx))
	r.NoError(lock.Unlock())
	r.NoError(first.SetS3Credentials(ctx, providerStorage, providerAlias, pair))

	pair.SecretAccessKey = rotatedProviderSecret
	err = second.SetS3Credentials(ctx, providerStorage, "other", pair)
	r.ErrorIs(err, dom.ErrInvalidArg, "the writer must refresh under the lock before checking ownership")

	captured, err := second.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(captured.SecretAccessKey == providerSecret)
	r.ErrorIs(second.HasUser(providerStorage, "other"), dom.ErrNotFound)

	t.Log("retry the rotation for the actual owner and check the first reader observes it")
	r.NoError(second.SetS3Credentials(ctx, providerStorage, providerAlias, pair))
	r.NoError(first.views[providerStorage].source.refresh(ctx))
	rotated, err := first.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(pair == rotated)
}

func TestFilesystemRejectedWrites(t *testing.T) {
	r := require.New(t)
	if !filesystemWritesSupported {
		t.Skip("atomic filesystem writes require Unix")
	}

	ctx := t.Context()
	directory := t.TempDir()
	svc := filesystemService(t, directory, CredentialReadWrite)
	pair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}

	t.Log("reject invalid aliases, reserved temporary names and canceled calls before creating a directory")
	for _, alias := range []string{
		"",
		".",
		"..",
		"../other",
		"nested/user",
		`nested\user`,
		"user:other",
		"user*",
		"user\n",
		".chorus-pending",
		".hidden",
	} {
		r.ErrorIs(svc.SetS3Credentials(ctx, providerStorage, alias, pair), dom.ErrInvalidArg)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	r.ErrorIs(svc.SetS3Credentials(canceled, providerStorage, providerAlias, pair), context.Canceled)
	entries, err := os.ReadDir(directory)
	r.NoError(err)
	r.Empty(entries)

	t.Log("reject a record that would be too large to read back")
	oversized := pair
	oversized.SecretAccessKey = strings.Repeat("x", 1<<20)
	r.ErrorIs(svc.SetS3Credentials(ctx, providerStorage, providerAlias, oversized), dom.ErrInvalidArg)

	t.Log("reject a path segment too long for the filesystem before creating a record")
	longAlias := strings.Repeat("x", oversizedAliasLength)
	r.ErrorIs(svc.SetS3Credentials(ctx, filesystemPeer, longAlias, pair), dom.ErrInvalidArg)

	t.Log("a link in place of a storage must not redirect either reads or writes")
	other := filepath.Join(directory, "S3", filesystemPeer)
	writeCredentialFile(t, filepath.Join(other, providerAlias), filesystemPeerRecord)
	r.NoError(os.Symlink(filesystemPeer, filepath.Join(directory, "S3", providerStorage)))

	r.ErrorIs(svc.SetS3Credentials(ctx, providerStorage, providerAlias, pair), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)
	raw, err := os.ReadFile(filepath.Join(other, providerAlias))
	r.NoError(err)
	r.True(string(raw) == filesystemPeerRecord)
}

func TestFilesystemGroupRead(t *testing.T) {
	r := require.New(t)
	if !filesystemWritesSupported {
		t.Skip("group access applies to files created on Unix")
	}

	t.Log("measure the permissions allowed by the process umask without changing it")
	directory := t.TempDir()
	reference := filepath.Join(directory, "reference")
	r.NoError(os.Mkdir(reference, wantSharedDirectoryMode))
	wantDir, err := os.Stat(reference)
	r.NoError(err)

	referenceFile := filepath.Join(reference, providerAlias)
	r.NoError(os.WriteFile(referenceFile, nil, wantSharedFileMode))
	wantFile, err := os.Stat(referenceFile)
	r.NoError(err)

	config := filesystemTestConfig(directory, CredentialReadWrite)
	config.CredentialProviders[directoryProvider].Filesystem.UnixGroupReadable = true
	svc, err := NewCredsSvcWithProviders(t.Context(), &config.Storage, config.CredentialProviders, nil)
	r.NoError(err)

	t.Log("check access to each new directory and the first published file")
	pair := s3.CredentialsV4{
		AccessKeyID:     providerAccessKey,
		SecretAccessKey: providerSecret,
	}
	r.NoError(svc.SetS3Credentials(t.Context(), providerStorage, providerAlias, pair))

	typeDir := filepath.Join(directory, "S3")
	storage := filepath.Join(typeDir, providerStorage)
	for _, path := range []string{
		typeDir,
		storage,
	} {
		info, err := os.Stat(path)
		r.NoError(err)
		r.Equal(wantDir.Mode().Perm(), info.Mode().Perm(), "access to %s", path)
	}

	file := filepath.Join(storage, providerAlias)
	info, err := os.Stat(file)
	r.NoError(err)
	r.Equal(wantFile.Mode().Perm(), info.Mode().Perm())

	t.Log("rotate the file without changing the operator's directory permissions")
	r.NoError(os.Chmod(storage, directoryMode))
	r.NoError(os.Chmod(file, credentialMode))
	pair.SecretAccessKey = rotatedProviderSecret
	r.NoError(svc.SetS3Credentials(t.Context(), providerStorage, providerAlias, pair))

	info, err = os.Stat(file)
	r.NoError(err)
	r.Equal(wantFile.Mode().Perm(), info.Mode().Perm())

	info, err = os.Stat(storage)
	r.NoError(err)
	r.Equal(fs.FileMode(directoryMode), info.Mode().Perm())
}

func TestFilesystemCredentialPermissions(t *testing.T) {
	r := require.New(t)
	if !filesystemWritesSupported || os.Geteuid() == 0 {
		t.Skip("Unix permission checks need an unprivileged user")
	}

	ctx := t.Context()
	directory := t.TempDir()
	storage := filepath.Join(directory, "S3", providerStorage)
	file := filepath.Join(storage, providerAlias)
	writeCredentialFile(t, file, filesystemS3Record)
	writeCredentialFile(t, filepath.Join(storage, healthyAlias), filesystemPeerRecord)
	t.Cleanup(func() { r.NoError(os.Chmod(storage, directoryMode)) })

	svc := filesystemService(t, directory, CredentialReadWrite)
	source := svc.views[providerStorage].source
	r.NoError(source.refresh(ctx))
	original, err := svc.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	replacement := original
	replacement.SecretAccessKey = rotatedProviderSecret

	t.Log("deny updates to a single file while its directory still permits renames")
	r.NoError(os.Chmod(file, readOnlyFileMode))
	err = svc.SetS3Credentials(ctx, providerStorage, providerAlias, replacement)
	r.ErrorIs(err, dom.ErrCredentialsWriteDenied)
	r.NoError(svc.HasUser(providerStorage, providerAlias))

	t.Log("deny creation and replacement at the directory level")
	r.NoError(os.Chmod(file, credentialMode))
	r.NoError(os.Chmod(storage, readOnlyDirectoryMode))
	err = svc.SetS3Credentials(ctx, providerStorage, providerAlias, replacement)
	r.ErrorIs(err, dom.ErrCredentialsWriteDenied)

	err = svc.SetS3Credentials(ctx, providerStorage, "new-user", s3.CredentialsV4{
		AccessKeyID:     "new-key",
		SecretAccessKey: providerSecret,
	})
	r.ErrorIs(err, dom.ErrCredentialsWriteDenied)

	raw, err := os.ReadFile(file)
	r.NoError(err)
	r.True(string(raw) == filesystemS3Record, "refused updates must leave the original pair intact")

	t.Log("lose read access to one file and keep its verified sibling")
	r.NoError(os.Chmod(storage, directoryMode))
	r.NoError(os.Chmod(file, 0))
	r.ErrorIs(source.refresh(ctx), errCredentialPartial)
	r.ErrorIs(svc.HasUser(providerStorage, providerAlias), dom.ErrCredentialsUnavailable)
	r.NoError(svc.HasUser(providerStorage, healthyAlias))
	err = svc.SetS3Credentials(ctx, providerStorage, providerAlias, replacement)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("lose listing permission while direct file reads are still possible")
	r.NoError(os.Chmod(file, credentialMode))
	r.NoError(os.Chmod(storage, traverseOnlyMode))
	_, err = os.ReadFile(file)
	r.NoError(err)

	r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.HasUser(providerStorage, healthyAlias), dom.ErrCredentialsUnavailable)

	t.Log("deny listing the parent where the exact storage name must be checked")
	r.NoError(os.Chmod(storage, directoryMode))
	parent := filepath.Dir(storage)
	t.Cleanup(func() { r.NoError(os.Chmod(parent, directoryMode)) })
	r.NoError(os.Chmod(parent, traverseOnlyMode))
	_, err = os.ReadFile(file)
	r.NoError(err)

	r.ErrorIs(source.refresh(ctx), dom.ErrCredentialsUnavailable)
	r.ErrorIs(svc.HasUser(providerStorage, healthyAlias), dom.ErrCredentialsUnavailable)

	t.Log("restore directory access and retry without restarting the service")
	r.NoError(os.Chmod(parent, directoryMode))
	r.NoError(svc.SetS3Credentials(ctx, providerStorage, providerAlias, replacement))
	pair, err := svc.GetS3Credentials(providerStorage, providerAlias)
	r.NoError(err)
	r.True(pair == replacement)
}
