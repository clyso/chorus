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

package credentials

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	mountedUser     = "${mounted:/pair:user}"
	mountedPassword = "${mounted:pair:password}"
	companyUser     = "${company:pair:login.user}"
	companyPassword = "${company:/pair:login.password}"
)

const distinctKeyNames = `{
	"tls": {"key": "nested"},
	"tls.key": "dotted",
	"tls%2Ekey": "percent"
}`

func TestOneCredentialUsesOneDocumentVersion(t *testing.T) {
	r := require.New(t)
	directory := t.TempDir()
	file := filepath.Join(directory, "pair")
	r.NoError(os.WriteFile(file, []byte(`{"user":"first","password":"old"}`), credentialFileMode))

	settings := Providers{
		mountedProvider: {
			Type:      Filesystem,
			Directory: directory,
			CacheTTL:  new(time.Duration),
		},
	}
	resolver, err := NewResolver(t.Context(), settings)
	r.NoError(err)

	t.Log("Changing the document between fields while the shared cache is disabled")
	lookup := resolver.Lookup()
	user, err := lookup.Resolve(t.Context(), mountedUser)
	r.NoError(err)
	r.Equal("first", user)
	r.NoError(os.WriteFile(file, []byte(`{"user":"second","password":"${missing:literal}"}`), credentialFileMode))
	password, err := lookup.Resolve(t.Context(), mountedPassword)
	r.NoError(err)
	r.Equal("old", password)

	t.Log("A later lookup sees the new document without evaluating its content again")
	password, err = resolver.Lookup().Resolve(t.Context(), mountedPassword)
	r.NoError(err)
	r.Equal("${missing:literal}", password)
	literal, err := resolver.Lookup().Resolve(t.Context(), `\${missing:literal}`)
	r.NoError(err)
	r.Equal(password, literal)

	r.NoError(os.Remove(file))
	_, err = resolver.Lookup().Resolve(t.Context(), mountedUser)
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	r.NotContains(err.Error(), file)
}

func TestEscapedFieldNames(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	directory := t.TempDir()
	settings := Providers{
		mountedProvider: {
			Type:      Filesystem,
			Directory: directory,
		},
	}
	resolver, err := NewResolver(ctx, settings)
	r.NoError(err)

	t.Log("Reading three distinct fields from the same file without treating percent signs as an encoding")
	path := filepath.Join(directory, "keys%2Ejson")
	r.NoError(os.WriteFile(path, []byte(distinctKeyNames), credentialFileMode))
	lookup := resolver.Lookup()

	nested, err := lookup.Resolve(ctx, "${mounted:keys%2Ejson:tls.key}")
	r.NoError(err)
	r.Equal("nested", nested)

	dotted, err := lookup.Resolve(ctx, `${mounted:keys%2Ejson:tls\.key}`)
	r.NoError(err)
	r.Equal("dotted", dotted)

	percent, err := lookup.Resolve(ctx, "${mounted:keys%2Ejson:tls%2Ekey}")
	r.NoError(err)
	r.Equal("percent", percent)
}

func TestResolverBackendReadCounts(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()

	var calls atomic.Int32
	config := localVaultConfig(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if _, err := io.WriteString(w, kvDocument); err != nil {
			t.Errorf("unable to return a document: %v", err)
		}
	})
	config.CacheTTL = new(time.Minute)

	profiles := Providers{
		companyProvider: config,
		"separate":      config,
	}

	resolver, err := NewResolver(ctx, profiles)
	r.NoError(err)
	r.Zero(calls.Load(), "configuration must not contact a provider")

	t.Log("Counting actual SDK calls for two fields in fifty overlapping acquisitions")
	var group errgroup.Group
	for range concurrentJobs {
		group.Go(func() error {
			lookup := resolver.Lookup()
			user, err := lookup.Resolve(ctx, companyUser)
			if err != nil {
				return err
			}

			password, err := lookup.Resolve(ctx, companyPassword)
			if err != nil {
				return err
			}

			if user != "user" || password != "opaque-value" {
				return fmt.Errorf("unexpected provider value")
			}
			return nil
		})
	}

	r.NoError(group.Wait())
	r.EqualValues(1, calls.Load())

	t.Log("Reading the same document repeatedly must keep the original deadline")
	lookup := resolver.Lookup()
	_, err = lookup.Resolve(ctx, companyUser)
	r.NoError(err)

	deadline, reusable := lookup.CacheDeadline()
	r.True(reusable)
	r.True(deadline.After(time.Now()))

	for range concurrentJobs {
		current := resolver.Lookup()
		_, err = current.Resolve(ctx, companyPassword)
		r.NoError(err)
		currentDeadline, reusable := current.CacheDeadline()
		r.True(reusable)
		r.Equal(deadline, currentDeadline)
	}
	r.EqualValues(1, calls.Load())

	t.Log("Isolating different keys, profiles and services even at the same endpoint")
	_, err = lookup.Resolve(ctx, "${company:other:login.user}")
	r.NoError(err)
	firstExpiry, reusable := lookup.CacheDeadline()
	r.True(reusable)
	r.Equal(deadline, firstExpiry)
	r.EqualValues(2, calls.Load())
	_, err = lookup.Resolve(ctx, "${separate:pair:login.user}")
	r.NoError(err)
	r.EqualValues(3, calls.Load())

	another, err := NewResolver(ctx, profiles)
	r.NoError(err)
	_, err = another.Lookup().Resolve(ctx, companyUser)
	r.NoError(err)
	r.EqualValues(4, calls.Load())
}

func TestUnavailableDocumentPerLookup(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	var requests atomic.Int32
	var restored atomic.Bool

	config := localVaultConfig(t, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		if !restored.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if _, err := io.WriteString(w, kvDocument); err != nil {
			t.Errorf("unable to return the restored account: %v", err)
		}
	})
	config.CacheTTL = new(time.Duration)
	resolver, err := NewResolver(ctx, Providers{companyProvider: config})
	r.NoError(err)

	t.Log("One denied document shared by many candidate IDs must produce only one SDK request")
	lookup := resolver.Lookup()
	for range concurrentJobs {
		_, err = lookup.Resolve(ctx, companyUser)
		r.ErrorIs(err, dom.ErrCredentialsUnavailable)
	}
	r.EqualValues(1, requests.Load())

	t.Log("The next lookup can immediately retry the failed read")
	restored.Store(true)
	value, err := resolver.Lookup().Resolve(ctx, companyUser)
	r.NoError(err)
	r.Equal("user", value)
	r.EqualValues(2, requests.Load())
}

func TestBoundedDocumentScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		reader := &countedReader{
			release: make(chan struct{}),
			holdAll: true,
		}

		profiles := Providers{
			mountedProvider: {
				Type:      Filesystem,
				Directory: t.TempDir(),
				CacheTTL:  new(time.Duration),
			},
		}
		resolver, err := NewResolver(ctx, profiles)
		r.NoError(err)
		resolver.caches[mountedProvider].reader = reader

		t.Log("Scanning fifty distinct IDs with repeated selectors, blocking every read")
		references := make([]string, 0, 2*concurrentJobs)
		for i := range concurrentJobs {
			id := fmt.Sprintf("${mounted:account%d}", i)
			references = append(references, id, id)
		}

		var lookup *Lookup
		var scan errgroup.Group
		scan.Go(func() error {
			var err error
			lookup, err = resolver.LookupMany(ctx, slices.Values(references))
			return err
		})
		synctest.Wait()
		r.EqualValues(parallelDocumentReads, reader.calls.Load())

		t.Log("Completing the scan lets each waiter resolve fields without extra reads")
		close(reader.release)
		r.NoError(scan.Wait())
		for _, reference := range references {
			value, err := lookup.Fork().Resolve(ctx, reference)
			r.NoError(err)
			r.NotEmpty(value)
		}
		r.EqualValues(concurrentJobs, reader.calls.Load())
	})
}

func TestIdentityExpiresDuringScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := require.New(t)
		ctx := t.Context()
		directory := t.TempDir()
		path := filepath.Join(directory, "pair")
		r.NoError(os.WriteFile(path, []byte(`{"user":"first","password":"old"}`), credentialFileMode))

		profiles := Providers{
			mountedProvider: {
				Type:      Filesystem,
				Directory: directory,
			},
		}
		resolver, err := NewResolver(ctx, profiles)
		r.NoError(err)

		t.Log("One waiter uses the document that established the original ID")
		fields := []string{mountedUser}
		scan, err := resolver.LookupMany(ctx, slices.Values(fields))
		r.NoError(err)
		early := scan.Fork()
		id, err := early.Resolve(ctx, mountedUser)
		r.NoError(err)
		r.Equal("first", id)

		t.Log("The file rotates before another request joins the same scan")
		r.NoError(os.WriteFile(path, []byte(`{"user":"second","password":"new"}`), credentialFileMode))
		time.Sleep(defaultCacheTTL)
		next, err := scan.Fork().Resolve(ctx, mountedUser)
		r.NoError(err)
		r.Equal("second", next)

		signingKey, err := early.Resolve(ctx, mountedPassword)
		r.NoError(err)
		r.Equal("old", signingKey, "an in-progress lookup needs a consistent pair")
	})
}
