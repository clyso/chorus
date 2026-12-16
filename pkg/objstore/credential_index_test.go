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
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/s3"
)

const (
	fixedAlias      = "fixed"
	fixedAccessID   = "known-id"
	fixedSecret     = "known-secret"
	rotatingAlias   = "rotating"
	secondAlias     = "second"
	idCacheTTL      = 3 * time.Second
	rotatedContents = `{"id":"rotated-id","keys":{"secret":"rotated-secret"}}`
)

func TestAccessIndexLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		directory := t.TempDir()
		profile := localProviders(directory)
		mounted := profile[mountedSecrets]
		mounted.CacheTTL = new(idCacheTTL)
		profile[mountedSecrets] = mounted

		config := referenceStorageConfig()
		svc, err := NewCredsSvcWithProviders(ctx, config, nil, profile)
		r.NoError(err)
		file := filepath.Join(directory, referenceDocument)
		r.NoError(os.WriteFile(file, []byte(referenceContents), credentialsMode))

		t.Log("A Worker-style lookup warms the ID document before the Proxy builds its reverse index")
		previous, err := svc.GetS3Credentials(ctx, referenceS3, referenceAlias)
		r.NoError(err)
		time.Sleep(idCacheTTL - time.Nanosecond)
		user, got, err := svc.FindS3Credentials(ctx, referenceS3, previous.AccessKeyID)
		r.NoError(err)
		r.Equal(referenceAlias, user)
		r.Equal(previous, got)

		t.Log("The index must expire with the older document, even though it was just built")
		r.NoError(os.WriteFile(file, []byte(rotatedContents), credentialsMode))
		time.Sleep(time.Nanosecond)
		_, _, err = svc.FindS3Credentials(ctx, referenceS3, previous.AccessKeyID)
		r.ErrorIs(err, dom.ErrNotFound)
		user, got, err = svc.FindS3Credentials(ctx, referenceS3, "rotated-id")
		r.NoError(err)
		r.Equal(referenceAlias, user)
		r.Equal("rotated-secret", got.SecretAccessKey)

		t.Log("An expired index must not hide a provider outage")
		r.NoError(os.Remove(file))
		time.Sleep(idCacheTTL)
		_, _, err = svc.FindS3Credentials(ctx, referenceS3, "rotated-id")
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
		r.NotContains(err.Error(), "rotated-id")
	})
}

func TestAccessIndexScope(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()

	config := referenceStorageConfig()
	pairs := config.Storages[referenceS3].S3.Credentials
	pairs[fixedAlias] = s3.CredentialsV4{
		AccessKeyID:     fixedAccessID,
		SecretAccessKey: fixedSecret,
	}
	pairs[secondAlias] = s3.CredentialsV4{
		AccessKeyID:     "${mounted:another}",
		SecretAccessKey: "${mounted:unavailable}",
	}

	svc, err := NewCredsSvcWithProviders(ctx, config, nil, localProviders(directory))
	r.NoError(err)

	t.Log("Literal IDs keep working while unrelated provider keys are absent")
	alias, pair, err := svc.FindS3Credentials(ctx, referenceS3, fixedAccessID)
	r.NoError(err)
	r.Equal(fixedAlias, alias)
	r.Equal(fixedSecret, pair.SecretAccessKey)

	t.Log("A failed candidate must not hide another valid alias or let an unknown ID fall through")
	r.NoError(os.WriteFile(filepath.Join(directory, referenceDocument), []byte(referenceContents), credentialsMode))
	alias, _, err = svc.FindS3Credentials(ctx, referenceS3, "id-from-file")
	r.NoError(err)
	r.Equal(referenceAlias, alias)
	_, _, err = svc.FindS3Credentials(ctx, referenceS3, "arbitrary")
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("Only the selected alias needs a readable secret, and literal IDs take precedence")
	another := filepath.Join(directory, "another")
	r.NoError(os.WriteFile(another, []byte(fixedAccessID), credentialsMode))
	alias, pair, err = svc.FindS3Credentials(ctx, referenceS3, fixedAccessID)
	r.NoError(err)
	r.Equal(fixedAlias, alias)
	r.Equal(fixedSecret, pair.SecretAccessKey)
	_, _, err = svc.FindS3Credentials(ctx, referenceS3, "unknown")
	r.ErrorIs(err, dom.ErrNotFound)

	t.Log("Two matching provider IDs are ambiguous and cannot authenticate")
	r.NoError(os.WriteFile(another, []byte("id-from-file"), credentialsMode))
	_, _, err = svc.FindS3Credentials(ctx, referenceS3, "id-from-file")
	r.ErrorIs(err, dom.ErrAuth)
	r.NotContains(err.Error(), "id-from-file")

	t.Log("With reuse disabled the next successful read observes the rotation immediately")
	r.NoError(os.WriteFile(another, []byte("different-id"), credentialsMode))
	alias, _, err = svc.FindS3Credentials(ctx, referenceS3, "id-from-file")
	r.NoError(err)
	r.Equal(referenceAlias, alias)
	_, _, err = svc.FindS3Credentials(ctx, referenceS3, "different-id")
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
}

func TestDuplicateLiteralIDs(t *testing.T) {
	r := require.New(t)
	config := redisTestConfig(false)
	config.DynamicCredentials.Enabled = false
	config.Storages[referenceS3].S3.Credentials = map[string]s3.CredentialsV4{
		fixedAlias:  redisTestPair(),
		secondAlias: redisTestPair(),
	}

	svc, err := NewCredsSvc(t.Context(), config, nil)
	r.NoError(err)
	_, _, err = svc.FindS3Credentials(t.Context(), referenceS3, redisTestID)
	r.ErrorIs(err, dom.ErrAuth)
}

func TestAccessIndexLateWaiter(t *testing.T) {
	for _, ttl := range []time.Duration{
		idCacheTTL,
		0,
	} {
		t.Run(ttl.String(), func(t *testing.T) {
			checkLateIDLookup(t, ttl)
		})
	}
}

func checkLateIDLookup(t *testing.T, ttl time.Duration) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		directory := t.TempDir()
		index := rotationIndex(t, directory, ttl, 0)

		document := filepath.Join(directory, referenceDocument)
		r.NoError(os.WriteFile(document, []byte(referenceContents), credentialsMode))
		other := filepath.Join(directory, "other")
		r.NoError(os.WriteFile(other, []byte(fixedAccessID), credentialsMode))

		readDocuments, releaseCallers := holdIDScan(t, index)

		t.Log("A request for the second alias joins before the uncached document is read")
		var earlyAlias string
		var earlyErr error
		go func() {
			earlyAlias, _, earlyErr = index.Find(ctx, fixedAccessID)
		}()
		synctest.Wait()
		time.Sleep(time.Nanosecond)
		readDocuments()

		t.Log("Rotating both files while the original scan remains open")
		time.Sleep(idCacheTTL)
		r.NoError(os.WriteFile(document, []byte(rotatedContents), credentialsMode))
		r.NoError(os.WriteFile(other, []byte("second-replacement"), credentialsMode))

		t.Log("Requests for the old and new IDs join after rotation, before the scan returns")
		var oldErr error
		go func() {
			_, _, oldErr = index.Find(ctx, "id-from-file")
		}()

		var alias string
		var pair s3.CredentialsV4
		var lookupErr error
		go func() {
			alias, pair, lookupErr = index.Find(ctx, "rotated-id")
		}()
		releaseCallers()

		r.NoError(earlyErr, "the request already in progress should share the uncached read")
		r.Equal(secondAlias, earlyAlias)
		r.ErrorIs(oldErr, dom.ErrNotFound, "a new caller must not receive the old signing key")
		r.NoError(lookupErr, "a stale miss must not allow Proxy to try a custom key")
		r.Equal(referenceAlias, alias)
		r.Equal("rotated-secret", pair.SecretAccessKey)

		t.Log("The uncached document still participates in duplicate checks on every new request")
		r.NoError(os.WriteFile(other, []byte("rotated-id"), credentialsMode))
		_, _, err := index.Find(ctx, "rotated-id")
		r.ErrorIs(err, dom.ErrAuth)
	})
}

type recoveredIDCase struct {
	name      string
	secondID  string
	ambiguous bool
}

func TestAccessIndexRestoredDocument(t *testing.T) {
	cases := []recoveredIDCase{
		{
			name:     "unique ID restored",
			secondID: fixedAccessID,
		},
		{
			name:      "restored ID duplicates an existing account",
			secondID:  "rotated-id",
			ambiguous: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := require.New(t)
				ctx := t.Context()
				directory := t.TempDir()
				index := rotationIndex(t, directory, 0, time.Hour)

				t.Log("Only the second account is readable during the first scan")
				other := filepath.Join(directory, "other")
				r.NoError(os.WriteFile(other, []byte(tc.secondID), credentialsMode))
				readDocuments, releaseCallers := holdIDScan(t, index)
				readDocuments()

				// The successful document is still fresh. Only the failed read
				// can force a new check when the next request arrives.
				t.Log("Restoring the first account while the original scan remains open")
				time.Sleep(time.Nanosecond)
				document := filepath.Join(directory, referenceDocument)
				r.NoError(os.WriteFile(document, []byte(rotatedContents), credentialsMode))

				var alias string
				var lookupErr error
				go func() {
					alias, _, lookupErr = index.Find(ctx, "rotated-id")
				}()
				releaseCallers()

				if tc.ambiguous {
					r.ErrorIs(lookupErr, dom.ErrAuth)
					r.Empty(alias)
					return
				}
				r.NoError(lookupErr)
				r.Equal(referenceAlias, alias)
			})
		})
	}
}

func rotationIndex(t *testing.T, directory string, identityTTL, otherTTL time.Duration) *S3CredentialIndex {
	t.Helper()
	r := require.New(t)
	profiles := localProviders(directory)

	identity := profiles[mountedSecrets]
	identity.CacheTTL = &identityTTL
	profiles["identity"] = identity

	other := profiles[mountedSecrets]
	other.CacheTTL = &otherTTL
	profiles[mountedSecrets] = other

	config := referenceStorageConfig()
	pairs := config.Storages[referenceS3].S3.Credentials
	pairs[referenceAlias] = s3.CredentialsV4{
		AccessKeyID:     "${identity:operator:id}",
		SecretAccessKey: "${identity:operator:keys.secret}",
	}
	pairs[secondAlias] = s3.CredentialsV4{
		AccessKeyID:     "${mounted:other}",
		SecretAccessKey: fixedSecret,
	}

	svc, err := NewCredsSvcWithProviders(t.Context(), config, nil, profiles)
	r.NoError(err)
	return svc.current.Load().indexes[referenceS3]
}

// holdIDScan controls when one shared scan reads its documents and when
// the result reaches its callers. Each step waits for the blocked goroutines.
func holdIDScan(t *testing.T, index *S3CredentialIndex) (readDocuments, releaseCallers func()) {
	t.Helper()
	r := require.New(t)
	begin := make(chan struct{})
	release := make(chan struct{})
	pending := index.refresh.DoChan("ids", func() (any, error) {
		<-begin
		result, err := index.loadIDs()
		<-release
		return result, err
	})

	readDocuments = func() {
		close(begin)
		synctest.Wait()
	}
	releaseCallers = func() {
		synctest.Wait()
		close(release)
		r.NoError((<-pending).Err)
		synctest.Wait()
	}
	return readDocuments, releaseCallers
}
