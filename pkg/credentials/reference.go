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
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/clyso/chorus/pkg/dom"
)

var (
	transitKeyName   = regexp.MustCompile(`^\w([\w.-]*\w)?$`)
	transitMountPart = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)
)

type reference struct {
	provider string
	key      string
	fields   []string
}

func (ref reference) document() documentKey {
	return documentKey{
		provider: ref.provider,
		key:      ref.key,
	}
}

// Literal removes one leading backslash only when it quotes a whole reference.
// All other credentials, including backslashes in ordinary text, pass through.
func Literal(value string) (string, bool) {
	unquoted := strings.TrimLeft(value, `\`)
	if !isReference(unquoted) {
		return value, true
	}
	if len(unquoted) == len(value) {
		return "", false
	}
	return value[1:], true
}

func isReference(value string) bool {
	body, ok := strings.CutPrefix(value, "${")
	if !ok {
		return false
	}
	body, ok = strings.CutSuffix(body, "}")
	if !ok || !strings.Contains(body, ":") {
		return false
	}

	// Adjacent placeholders and embedded expressions remain literal.
	// Quoted braces belong to a key or field name.
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '\\':
			i++
		case '{', '}':
			return false
		}
	}
	return true
}

// ValidateFields checks syntax and provider names without fetching any secrets.
func (p Providers) ValidateFields(values ...string) error {
	for _, value := range values {
		if _, ok := Literal(value); ok {
			continue
		}
		if _, err := p.parse(value); err != nil {
			return err
		}
	}
	return nil
}

// TransitKey uses the selected provider without reading or caching a KV
// document. Both a key resource and its name field select that same key.
func (l *Lookup) TransitKey(ctx context.Context, value string) (*TransitKey, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := l.resolver.lifetime.Err(); err != nil {
		return nil, err
	}
	if !isReference(value) {
		return nil, fmt.Errorf("%w: expected a Vault key reference for Transit", dom.ErrInvalidArg)
	}

	ref, err := l.resolver.profiles.parseReference(value)
	if err != nil {
		return nil, err
	}
	reader, vault := l.resolver.caches[ref.provider].reader.(*vaultReader)
	resource, name, ok := strings.Cut(ref.key, "/")
	if !vault || !ok || resource != transitMetadata || !transitKeyName.MatchString(name) {
		return nil, fmt.Errorf("%w: expected a Vault Transit key at keys/<name>", dom.ErrInvalidArg)
	}
	if len(ref.fields) > 1 || len(ref.fields) == 1 && ref.fields[0] != "name" {
		return nil, fmt.Errorf("%w: expected the name field or no selector for a Transit key", dom.ErrInvalidArg)
	}
	for part := range strings.SplitSeq(reader.mount, "/") {
		if !transitMountPart.MatchString(part) {
			return nil, fmt.Errorf("%w: invalid Transit mount", dom.ErrInvalidStorageConfig)
		}
	}

	mountURL, err := url.JoinPath(reader.client.Address(), reader.mount)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid Transit mount URL", dom.ErrInvalidStorageConfig)
	}
	return &TransitKey{
		reader:   reader,
		mountURL: mountURL,
		name:     name,
	}, nil
}

func (p Providers) parse(value string) (reference, error) {
	ref, err := p.parseReference(value)
	if err != nil {
		return reference{}, err
	}

	if len(ref.fields) == 0 && p[ref.provider].Type == Vault {
		return reference{}, fmt.Errorf("%w: a Vault reference requires a field", dom.ErrInvalidArg)
	}
	return ref, nil
}

// parseReference is called only for whole references. A colon starts the selector.
// Dots separate fields only in the selector, so a file name can include dots.
func (p Providers) parseReference(value string) (reference, error) {
	body := strings.TrimSuffix(strings.TrimPrefix(value, "${"), "}")
	name, location, _ := strings.Cut(body, ":")
	if _, ok := p[name]; !ok {
		return reference{}, fmt.Errorf("%w: unknown credential provider", dom.ErrInvalidArg)
	}

	key, selector, err := cutName(strings.TrimPrefix(location, "/"), ':')
	if err != nil {
		return reference{}, err
	}
	if !validKey(key) {
		return reference{}, fmt.Errorf("%w: invalid credential key", dom.ErrInvalidArg)
	}

	ref := reference{
		provider: name,
		key:      key,
	}

	for selector != "" {
		field, rest, err := cutName(selector, '.')
		if err != nil {
			return reference{}, err
		}
		ref.fields = append(ref.fields, field)
		selector = rest
	}
	return ref, nil
}

// cutName reads the key or one field up to its first unescaped separator.
// An empty remainder means the name was the last one in the reference.
func cutName(input string, separator byte) (string, string, error) {
	var name strings.Builder
	start := 0
	end := 0
	for end < len(input) && input[end] != separator {
		switch input[end] {
		case ':':
			return "", "", fmt.Errorf("%w: unexpected colon in credential field selector", dom.ErrInvalidArg)
		case '\\':
			name.WriteString(input[start:end])
			end++
			if end == len(input) || !strings.ContainsRune(`\:.{}`, rune(input[end])) {
				return "", "", fmt.Errorf("%w: invalid escape in credential reference", dom.ErrInvalidArg)
			}
			start = end
		}
		end++
	}

	var rest string
	if end < len(input) {
		if end == 0 || end == len(input)-1 {
			return "", "", fmt.Errorf("%w: empty credential key or field name", dom.ErrInvalidArg)
		}
		rest = input[end+1:]
	}

	// Most credentials contain no escapes. Reuse those names as they are.
	if start == 0 {
		return input[:end], rest, nil
	}
	name.WriteString(input[start:end])
	return name.String(), rest, nil
}
