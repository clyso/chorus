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
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/dom"
)

const (
	mountedProvider = "mounted"
	companyProvider = "company"
	transitResource = "${company:/keys/private.v1}"
	transitSelector = `${company:keys/private\.v1:name}`
	kvKeyDocument   = `{"data":{"data":{"name":"ordinary-value","key.name":"escaped-value"},"metadata":{"version":1}}}`
)

type literalCase struct {
	input    string
	expected string
}

func TestLiteralCredentials(t *testing.T) {
	cases := []literalCase{
		{
			input:    "ordinary $20",
			expected: "ordinary $20",
		},
		{
			input:    "${HOME}",
			expected: "${HOME}",
		},
		{
			input:    "prefix ${mounted:/file} end",
			expected: "prefix ${mounted:/file} end",
		},
		{
			input:    "${mounted:a}${mounted:b}",
			expected: "${mounted:a}${mounted:b}",
		},
		{
			input:    `\${unconfigured:path:field}`,
			expected: "${unconfigured:path:field}",
		},
		{
			input:    `\${mounted:/secret}`,
			expected: "${mounted:/secret}",
		},
		{
			input:    `\\${mounted:/secret}`,
			expected: `\${mounted:/secret}`,
		},
		{
			input:    `\\\${missing:team:field}`,
			expected: `\\${missing:team:field}`,
		},
		{
			input:    `\${mounted:/a\:b:tls\.key}`,
			expected: `${mounted:/a\:b:tls\.key}`,
		},
		{
			input:    "$${mounted:/secret}",
			expected: "$${mounted:/secret}",
		},
		{
			input:    `\${HOME}`,
			expected: `\${HOME}`,
		},
		{
			input:    `C:\keys\name%2Ekey`,
			expected: `C:\keys\name%2Ekey`,
		},
		{
			input:    `prefix\${mounted:a}`,
			expected: `prefix\${mounted:a}`,
		},
		{
			input:    `${mounted:a\\}${mounted:b}`,
			expected: `${mounted:a\\}${mounted:b}`,
		},
		{
			input:    "$$${HOME}",
			expected: "$$${HOME}",
		},
		{
			input:    "$$unrelated",
			expected: "$$unrelated",
		},
	}
	for _, tc := range cases {
		t.Run(tc.input, func(t *testing.T) {
			r := require.New(t)
			literal, ok := Literal(tc.input)
			r.True(ok)
			r.Equal(tc.expected, literal)
			r.NoError(Providers(nil).ValidateFields(tc.input))
		})
	}
}

func TestReferenceSegments(t *testing.T) {
	r := require.New(t)
	providers := Providers{
		mountedProvider: {Type: Filesystem},
		companyProvider: {Type: Vault},
	}

	t.Log("Unifying one optional leading slash while preserving the operator's key names")
	plain, err := providers.parse("${mounted:/a/b/key.pem}")
	r.NoError(err)
	r.Equal(mountedProvider, plain.provider)
	r.Equal("a/b/key.pem", plain.key)
	r.Empty(plain.fields)

	relative, err := providers.parse("${mounted:a/b/key.pem}")
	r.NoError(err)
	r.Equal(plain, relative)

	t.Log("Escaping a colon in a key and a dot in one nested field")
	field, err := providers.parse(`${company:personal/my\:key:login.key\.name}`)
	r.NoError(err)
	r.Equal(companyProvider, field.provider)
	r.Equal("personal/my:key", field.key)
	r.Equal([]string{
		"login",
		"key.name",
	}, field.fields)

	t.Log("A raw file name may include a colon without selecting a field")
	file, err := providers.parse(`${mounted:/a/b/creds\:pw}`)
	r.NoError(err)
	r.Equal("a/b/creds:pw", file.key)
	r.Empty(file.fields)

	t.Log("A backslash quotes one character, including another backslash")
	quoted, err := providers.parse(`${mounted:a\\:tls\.key\.pem.pw\:1.\\}`)
	r.NoError(err)
	r.Equal(`a\`, quoted.key)
	r.Equal([]string{
		"tls.key.pem",
		"pw:1",
		`\`,
	}, quoted.fields)

	t.Log("Escaped braces are part of the name even at the edge of a reference")
	braces := `${company:/team/\{east\}:login.\{id\}}`
	_, literal := Literal(braces)
	r.False(literal)
	named, err := providers.parse(braces)
	r.NoError(err)
	r.Equal("team/{east}", named.key)
	r.Equal([]string{
		"login",
		"{id}",
	}, named.fields)

	t.Log("Percent signs and Unicode are ordinary characters in keys and fields")
	percent, err := providers.parse("${mounted:/私用/%00/%2e%2e:tls%2Ekey.%zz}")
	r.NoError(err)
	r.Equal("私用/%00/%2e%2e", percent.key)
	r.Equal([]string{
		"tls%2Ekey",
		"%zz",
	}, percent.fields)
}

func TestTransitKeyReference(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	cfg := localVaultConfig(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.RequestURI != "/v1/shared/teams/data/keys/private.v1" {
			t.Error("expected a KV v2 read at the same relative path as the Transit key")
		}
		_, _ = io.WriteString(w, kvKeyDocument)
	})

	providers := Providers{companyProvider: cfg}
	resolver, err := NewResolver(ctx, providers)
	r.NoError(err)

	t.Log("Ordinary Vault credentials require a field and resolve its actual KV value")
	r.ErrorIs(providers.ValidateFields(transitResource), dom.ErrInvalidArg)
	lookup := resolver.Lookup()
	_, err = lookup.Resolve(ctx, transitResource)
	r.ErrorIs(err, dom.ErrInvalidArg)

	value, err := lookup.Resolve(ctx, transitSelector)
	r.NoError(err)
	r.Equal("ordinary-value", value)
	value, err = lookup.Resolve(ctx, `${company:keys/private.v1:key\.name}`)
	r.NoError(err)
	r.Equal("escaped-value", value)

	_, err = lookup.Resolve(ctx, "${company:keys/private.v1:missing}")
	r.ErrorIs(err, dom.ErrCredentialsUnavailable)

	t.Log("Either form of the Transit reference identifies the same provider and key")
	for _, input := range []string{
		transitResource,
		transitSelector,
	} {
		key, err := lookup.TransitKey(ctx, input)
		r.NoError(err)
		r.Equal(cfg.Address+"/shared/teams", key.Mount())
		r.Equal("private.v1", key.name)
	}

	key, err := lookup.TransitKey(ctx, "${company:/keys/_private.v1}")
	r.NoError(err)
	r.Equal("_private.v1", key.name)
}

func TestInvalidTransitKeyReferences(t *testing.T) {
	r := require.New(t)
	providers := Providers{
		mountedProvider: {
			Type:      Filesystem,
			Directory: t.TempDir(),
		},
		companyProvider: {
			Type:      Vault,
			Address:   "https://vault.example.org",
			Mount:     testMount,
			TokenFile: "token",
		},
	}
	resolver, err := NewResolver(t.Context(), providers)
	r.NoError(err)
	for _, input := range []string{
		"private",
		`\${company:keys/private:name}`,
		"${company:keys/private}${company:keys/other}",
		"${missing:keys/private:name}",
		"${mounted:keys/private:name}",
		"${company:private:name}",
		"${company:data/keys/private:name}",
		"${company:keys/}",
		"${company:keys/..}",
		"${company:keys/private.}",
		"${company:keys/private-}",
		"${company:keys/private/other}",
		"${company:keys/private%2Fother}",
		"${company:keys/private?version=1}",
		"${company:keys/private#other}",
		`${company:keys/private\:other}`,
		"${company:keys/private:}",
		"${company:keys/private:type}",
		"${company:keys/private:name.other}",
		`${company:keys/private:key\.name}`,
	} {
		t.Run(input, func(t *testing.T) {
			r := require.New(t)
			key, err := resolver.Lookup().TransitKey(t.Context(), input)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.Nil(key)
			r.NotContains(err.Error(), "private")
		})
	}
}

func TestInvalidReferences(t *testing.T) {
	providers := Providers{
		mountedProvider: {Type: Filesystem},
		companyProvider: {Type: Vault},
	}
	cases := []string{
		"${missing:private}",
		"${Mounted:private}",
		"${:private}",
		"${mounted:}",
		"${company:private}",
		"${mounted:private:}",
		"${mounted:private:key..name}",
		"${company:private:field:extra}",
		"${mounted:private\x00}",
		`${mounted:private/\.\./key}`,
		`${mounted:private\q}`,
		`${mounted:private:field\q}`,
		`${mounted:private\}`,
		`${mounted:private:field\}`,
		`${mounted:private:field.}`,
		`${mounted:private:.field}`,
		`${company:private\:only-a-key}`,
		"${mounted:private/../key}",
		"${mounted://private}",
		"${mounted:private/}",
		"${mounted:private//key}",
		"${mounted:.}",
	}
	for _, input := range cases {
		t.Run(input, func(t *testing.T) {
			r := require.New(t)
			_, ok := Literal(input)
			r.False(ok)
			err := providers.ValidateFields(input)
			r.ErrorIs(err, dom.ErrInvalidArg)
			r.NotContains(err.Error(), "private")
		})
	}
}
