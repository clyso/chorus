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
package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	accessKeyField = "accessKeyID"
	secretKeyField = "secretAccessKey"

	sideFrom = "from"
	sideTo   = "to"

	fieldOwner = client.FieldOwner("chorus-operator")

	maxCredentialsName = 63
)

var invalidNameChars = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// storageCredentials is a key pair of one storage as Chorus gets it: only references.
type storageCredentials struct {
	storage   string
	accessKey string
	secretKey string
}

type credentials struct {
	from, to storageCredentials
	// documents are the entries of the operator-owned Secret.
	documents map[string][]byte
	// values must not appear in messages.
	values []string
}

// document has both keys of a pair, so that they are rotated together.
type document map[string]string

// chorusUser is the same for all resources of a namespace with the same storages and credential references: Chorus has one
// key pair for each storage and user. A namespace cannot contain a dot, so namespaces never share a user.
func chorusUser(repl *v1alpha1.Replication) string {
	var parts []string
	for _, access := range []v1alpha1.StorageAccess{repl.Spec.From.StorageAccess, repl.Spec.To.StorageAccess} {
		parts = append(parts, access.Storage)
		for _, source := range []v1alpha1.CredentialSource{access.Credentials.AccessKeyID, access.Credentials.SecretAccessKey} {
			if vault := source.FromVault; vault != nil {
				parts = append(parts, "vault", vault.Provider, vault.Key, vault.Selector)
			} else {
				parts = append(parts, "secret", source.FromSecret.Name, source.FromSecret.Key)
			}
		}
	}
	hash := sha256.New()
	for _, part := range parts {
		// the length makes the encoding unambiguous. A change of it would create all replications again under new users.
		_, _ = fmt.Fprintf(hash, "%d:%s", len(part), part)
	}
	// 128 bits, so that nobody can construct two specs with the same hash
	return fmt.Sprintf("%s.%s-%x", repl.Namespace, credentialsName(repl.Spec.From.Credentials.AccessKeyID), hash.Sum(nil)[:16])
}

// credentialsName is the readable part of the user, limited to the characters and the length of a Secret key.
func credentialsName(source v1alpha1.CredentialSource) string {
	var name string
	if source.FromVault != nil {
		name = invalidNameChars.ReplaceAllString(source.FromVault.Key, "-")
	} else {
		name = source.FromSecret.Name
	}
	return name[:min(len(name), maxCredentialsName)]
}

func documentName(repl *v1alpha1.Replication, side string) string {
	return chorusUser(repl) + "." + side
}

func reference(provider, key, selector string) string {
	return fmt.Sprintf("${%s:%s:%s}", provider, key, selector)
}

func (r *ReplicationReconciler) readCredentials(ctx context.Context, repl *v1alpha1.Replication) (credentials, error) {
	creds := credentials{documents: map[string][]byte{}}
	var fromErr, toErr error
	creds.from, fromErr = r.readStorageCredentials(ctx, repl, sideFrom, repl.Spec.From.StorageAccess, &creds)
	creds.to, toErr = r.readStorageCredentials(ctx, repl, sideTo, repl.Spec.To.StorageAccess, &creds)
	return creds, cmp.Or(fromErr, toErr)
}

func (r *ReplicationReconciler) readStorageCredentials(ctx context.Context, repl *v1alpha1.Replication, side string,
	access v1alpha1.StorageAccess, creds *credentials) (storageCredentials, error) {
	result := storageCredentials{storage: access.Storage}
	name := documentName(repl, side)
	doc := document{}
	for _, key := range []struct {
		target *string
		name   string
		source v1alpha1.CredentialSource
	}{
		{target: &result.accessKey, name: accessKeyField, source: access.Credentials.AccessKeyID},
		{target: &result.secretKey, name: secretKeyField, source: access.Credentials.SecretAccessKey},
	} {
		if vault := key.source.FromVault; vault != nil {
			if vault.Provider == r.CredentialsProvider {
				return result, &conditionError{reason: reasonInvalidCredentials, message: fmt.Sprintf(
					"spec.%s.credentials.%s: provider %q is reserved for the operator", side, key.name, vault.Provider)}
			}
			*key.target = reference(vault.Provider, vault.Key, vault.Selector)
			continue
		}
		value, err := r.readSecretValue(ctx, repl.Namespace, key.source.FromSecret)
		if err != nil {
			return result, err
		}
		creds.values = append(creds.values, value)
		doc[key.name] = value
		*key.target = reference(r.CredentialsProvider, name, key.name)
	}
	if len(doc) == 0 {
		return result, nil
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return result, errors.New("unable to encode the credentials")
	}
	creds.documents[name] = raw
	return result, nil
}

func (r *ReplicationReconciler) readSecretValue(ctx context.Context, namespace string, ref *v1alpha1.SecretKeyReference) (string, error) {
	if namespace == r.Namespace && ref.Name == r.CredentialsSecret {
		return "", &conditionError{reason: reasonInvalidCredentials, message: fmt.Sprintf("Secret %q is reserved for the operator", ref.Name)}
	}
	var secret corev1.Secret
	err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, &secret)
	if apierrors.IsNotFound(err) {
		return "", &conditionError{reason: reasonSecretNotReady, message: fmt.Sprintf("Secret %q not found", ref.Name)}
	}
	if err != nil {
		return "", fmt.Errorf("unable to read Secret %q: %w", ref.Name, err)
	}
	value := secret.Data[ref.Key]
	if len(value) == 0 {
		return "", &conditionError{reason: reasonSecretNotReady, message: fmt.Sprintf("Secret %q has no value for key %q", ref.Name, ref.Key)}
	}
	if !utf8.Valid(value) {
		return "", &conditionError{reason: reasonSecretNotReady, message: fmt.Sprintf("key %q of Secret %q is not valid UTF-8", ref.Key, ref.Name)}
	}
	return string(value), nil
}

func (r *ReplicationReconciler) storeCredentials(ctx context.Context, creds credentials) error {
	if len(creds.documents) == 0 {
		return nil
	}
	var current corev1.Secret
	err := r.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: r.CredentialsSecret}, &current)
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("unable to read Secret %q: %w", r.CredentialsSecret, err)
	}
	changes := map[string][]byte{}
	for name, doc := range creds.documents {
		if string(current.Data[name]) != string(doc) {
			changes[name] = doc
		}
	}
	if len(changes) == 0 {
		return nil
	}
	return r.patchCredentialsSecret(ctx, changes)
}

func (r *ReplicationReconciler) removeCredentials(ctx context.Context, repl *v1alpha1.Replication) error {
	changes := map[string][]byte{}
	for side, access := range map[string]v1alpha1.StorageAccess{sideFrom: repl.Spec.From.StorageAccess, sideTo: repl.Spec.To.StorageAccess} {
		if access.Credentials.AccessKeyID.FromSecret != nil || access.Credentials.SecretAccessKey.FromSecret != nil {
			changes[documentName(repl, side)] = nil
		}
	}
	if len(changes) == 0 {
		return nil
	}
	return r.patchCredentialsSecret(ctx, changes)
}

// patchCredentialsSecret sets the given entries and removes those that are nil. A merge patch
// does not touch other entries, so concurrent calls for different resources need no lock.
func (r *ReplicationReconciler) patchCredentialsSecret(ctx context.Context, changes map[string][]byte) error {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: r.Namespace, Name: r.CredentialsSecret}}
	patch, err := json.Marshal(map[string]any{"data": changes})
	if err != nil {
		return errors.New("unable to encode the credentials")
	}
	err = r.Patch(ctx, secret, client.RawPatch(types.MergePatchType, patch), fieldOwner)
	if apierrors.IsNotFound(err) {
		secret.Data = map[string][]byte{}
		for name, doc := range changes {
			if doc != nil {
				secret.Data[name] = doc
			}
		}
		if len(secret.Data) == 0 {
			return nil
		}
		secret.Labels = map[string]string{"app.kubernetes.io/managed-by": string(fieldOwner)}
		err = r.Create(ctx, secret, fieldOwner)
		if apierrors.IsAlreadyExists(err) {
			err = r.Patch(ctx, secret, client.RawPatch(types.MergePatchType, patch), fieldOwner)
		}
	}
	switch {
	case err == nil:
		return nil
	case isTooLarge(err):
		return &conditionError{reason: reasonCredentialsSecretFull, message: fmt.Sprintf(
			"Secret %q of the operator is full: Kubernetes limits it to 1 MiB for the credentials of all replications. "+
				"Delete unused replications or use fromVault", r.CredentialsSecret)}
	default:
		return fmt.Errorf("unable to write Secret %q: %w", r.CredentialsSecret, err)
	}
}

func isTooLarge(err error) bool {
	return apierrors.HasStatusCause(err, metav1.CauseType(field.ErrorTypeTooLong)) ||
		apierrors.IsRequestEntityTooLargeError(err) ||
		// the limits of etcd include the names of the entries, the API server returns them as internal errors
		strings.Contains(err.Error(), "etcdserver: request is too large") ||
		strings.Contains(err.Error(), "trying to send message larger than max")
}

func (c storageCredentials) request(user string) *pb.SetUserCredentialsRequest {
	return &pb.SetUserCredentialsRequest{
		Storage: c.storage,
		User:    user,
		S3Cred:  &pb.S3Credential{AccessKey: c.accessKey, SecretKey: c.secretKey},
	}
}

func (c credentials) redact(message string) string {
	for _, value := range c.values {
		message = strings.ReplaceAll(message, value, "***")
	}
	return message
}
