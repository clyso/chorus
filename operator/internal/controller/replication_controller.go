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
// Package controller maps Replication resources to the Chorus API.
package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	finalizer         = "chorus.clyso.com/replication"
	restartAnnotation = "chorus.clyso.com/restart"

	conditionReady = "Ready"

	reasonSynced                = "Synced"
	reasonPaused                = "Paused"
	reasonDuplicate             = "Duplicate"
	reasonInvalidCredentials    = "InvalidCredentials"
	reasonSecretNotReady        = "SecretNotReady"
	reasonCredentialsSecretFull = "CredentialsSecretFull"
	reasonCredentialsNotUsable  = "CredentialsNotUsable"
	reasonChorusUnavailable     = "ChorusUnavailable"
	reasonChorusRejected        = "ChorusRejected"
	reasonRestoreNeedsForce     = "RestoreNeedsForce"
	reasonChorusError           = "ChorusError"
	reasonKubernetesError       = "KubernetesError"

	maxConcurrentReconciles = 8
	maxMessageLength        = 1024

	secretNameIndex = "spec.secretNames"
	userIndex       = "status.user"
)

type Config struct {
	// Namespace of the operator and of the Secret with the credentials for Chorus.
	Namespace         string
	CredentialsSecret string
	// CredentialsProvider is the credential provider in the Chorus config that reads CredentialsSecret.
	CredentialsProvider string
	// PollInterval is how often a resource without errors is compared with Chorus.
	PollInterval time.Duration
	// RunPollInterval is used instead of PollInterval during a run.
	RunPollInterval time.Duration
	// A resource with errors is retried after RetryMin, then with doubled delays up to RetryMax.
	RetryMin time.Duration
	RetryMax time.Duration
}

type ReplicationReconciler struct {
	client.Client
	Chorus pb.ChorusClient
	Policy pb.PolicyClient
	Config

	// registered has the users whose credential references Chorus got from this process.
	// The Chorus API does not return them, and each write makes all workers load all credentials again.
	registered sync.Map
}

type conditionError struct {
	reason  string
	message string
}

func (e *conditionError) Error() string {
	return e.message
}

func (r *ReplicationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	for index, values := range map[string]func(*v1alpha1.Replication) []string{
		secretNameIndex: secretNames,
		userIndex:       func(repl *v1alpha1.Replication) []string { return []string{chorusUser(repl)} },
	} {
		err := mgr.GetFieldIndexer().IndexField(context.Background(), &v1alpha1.Replication{}, index, func(obj client.Object) []string {
			return values(obj.(*v1alpha1.Replication))
		})
		if err != nil {
			return err
		}
	}
	return ctrl.NewControllerManagedBy(mgr).
		// the status is not part of the generation, so status updates do not trigger a reconcile
		For(&v1alpha1.Replication{}, builder.WithPredicates(
			predicate.Or(predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.replicationsOfSecret)).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConcurrentReconciles,
			RateLimiter:             workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](r.RetryMin, r.RetryMax),
		}).
		Complete(r)
}

func secretNames(repl *v1alpha1.Replication) []string {
	var names []string
	for _, creds := range []v1alpha1.Credentials{repl.Spec.From.Credentials, repl.Spec.To.Credentials} {
		for _, source := range []v1alpha1.CredentialSource{creds.AccessKeyID, creds.SecretAccessKey} {
			if source.FromSecret != nil {
				names = append(names, source.FromSecret.Name)
			}
		}
	}
	return names
}

func (r *ReplicationReconciler) replicationsOfSecret(ctx context.Context, secret client.Object) []reconcile.Request {
	var list v1alpha1.ReplicationList
	err := r.List(ctx, &list, client.InNamespace(secret.GetNamespace()), client.MatchingFields{secretNameIndex: secret.GetName()})
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "unable to list replications of a Secret", "secret", client.ObjectKeyFromObject(secret))
		return nil
	}
	requests := make([]reconcile.Request, len(list.Items))
	for i := range list.Items {
		requests[i].NamespacedName = client.ObjectKeyFromObject(&list.Items[i])
	}
	return requests
}

func (r *ReplicationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var repl v1alpha1.Replication
	if err := r.Get(ctx, req.NamespacedName, &repl); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	interval, err := r.reconcile(ctx, &repl)
	return ctrl.Result{RequeueAfter: interval}, err
}

func (r *ReplicationReconciler) reconcile(ctx context.Context, repl *v1alpha1.Replication) (time.Duration, error) {
	if !repl.DeletionTimestamp.IsZero() {
		return 0, r.reconcileDelete(ctx, repl)
	}
	original := repl.DeepCopy()
	if controllerutil.AddFinalizer(repl, finalizer) {
		patch := client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})
		if err := r.Patch(ctx, repl, patch, fieldOwner); err != nil {
			return 0, fmt.Errorf("unable to add the finalizer: %w", err)
		}
	}
	original = repl.DeepCopy()
	if err := r.finish(ctx, original, repl, r.sync(ctx, repl)); err != nil {
		return 0, err
	}
	if run := repl.Status.CurrentRun; run != nil && run.DoneAt == nil && !repl.Spec.Paused {
		return r.RunPollInterval, nil
	}
	return r.PollInterval, nil
}

// The errors of sync have no credential values.
func (r *ReplicationReconciler) sync(ctx context.Context, repl *v1alpha1.Replication) error {
	repl.Status.User = chorusUser(repl)
	others, err := r.listSameUser(ctx, repl)
	if err != nil {
		return err
	}
	if owner := ownerOf(repl, others); owner != repl {
		return &conditionError{reason: reasonDuplicate, message: fmt.Sprintf(
			"Replication %q already copies the same bucket with the same credentials. This resource has no effect as long as %q exists",
			owner.Name, owner.Name)}
	}
	creds, credsErr := r.readCredentials(ctx, repl)
	if credsErr == nil {
		credsErr = r.storeCredentials(ctx, creds)
	}
	if condErr, ok := errors.AsType[*conditionError](credsErr); ok && condErr.reason == reasonInvalidCredentials {
		return credsErr
	}
	// an existing replication can still be paused or changed without the Secrets.
	// Chorus cannot create a paused replication: it would start to copy at once.
	canCreate := credsErr == nil && !repl.Spec.Paused
	err = cmp.Or(credsErr, chorusError(r.syncReplication(ctx, repl, creds, canCreate)))
	if err == nil {
		return nil
	}
	condErr := toConditionError(err)
	return &conditionError{reason: condErr.reason, message: creds.redact(condErr.message)}
}

func (r *ReplicationReconciler) reconcileDelete(ctx context.Context, repl *v1alpha1.Replication) error {
	if !controllerutil.ContainsFinalizer(repl, finalizer) {
		return nil
	}
	if err := r.cleanUp(ctx, repl); err != nil {
		return r.finish(ctx, repl.DeepCopy(), repl, err)
	}
	patch := client.MergeFromWithOptions(repl.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(repl, finalizer)
	return client.IgnoreNotFound(r.Patch(ctx, repl, patch, fieldOwner))
}

func (r *ReplicationReconciler) cleanUp(ctx context.Context, repl *v1alpha1.Replication) error {
	others, err := r.listSameUser(ctx, repl)
	if err != nil {
		return err
	}
	if ownerOf(repl, others) == repl {
		// also if the replication was never seen: a canceled AddReplication call can still be running
		if _, err := r.Policy.DeleteReplication(ctx, replicationID(repl)); err != nil {
			return chorusError(err)
		}
	}
	// again, because the call can take long and a new resource can need the credentials
	if others, err = r.listSameUser(ctx, repl); err != nil {
		return err
	}
	// Others that are being deleted do not count: otherwise the entries would stay if all are deleted at the same time.
	if slices.ContainsFunc(others, func(other v1alpha1.Replication) bool { return other.DeletionTimestamp.IsZero() }) {
		return nil
	}
	// after the replication: Chorus needs the credentials to abort unfinished uploads
	return r.removeCredentials(ctx, repl)
}

// listSameUser returns the other resources with the same Chorus user.
func (r *ReplicationReconciler) listSameUser(ctx context.Context, repl *v1alpha1.Replication) ([]v1alpha1.Replication, error) {
	var list v1alpha1.ReplicationList
	err := r.List(ctx, &list, client.InNamespace(repl.Namespace), client.MatchingFields{userIndex: chorusUser(repl)})
	if err != nil {
		return nil, fmt.Errorf("unable to list replications: %w", err)
	}
	return slices.DeleteFunc(list.Items, func(other v1alpha1.Replication) bool { return other.Name == repl.Name }), nil
}

// ownerOf returns the oldest of the resources that describe the same Chorus replication as repl.
func ownerOf(repl *v1alpha1.Replication, others []v1alpha1.Replication) *v1alpha1.Replication {
	owner := repl
	for i := range others {
		other := &others[i]
		if proto.Equal(replicationID(other), replicationID(repl)) &&
			cmp.Or(other.CreationTimestamp.Compare(owner.CreationTimestamp.Time), strings.Compare(other.Name, owner.Name)) < 0 {
			owner = other
		}
	}
	return owner
}

func (r *ReplicationReconciler) finish(ctx context.Context, original, repl *v1alpha1.Replication, result error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	condition := metav1.Condition{
		Type:               conditionReady,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: repl.Generation,
		Reason:             reasonSynced,
		Message:            "Chorus has the replication as specified",
	}
	if repl.Spec.Paused {
		condition.Reason = reasonPaused
		condition.Message = "The replication is paused"
	}
	if result != nil {
		condErr := toConditionError(result)
		condition.Status = metav1.ConditionFalse
		condition.Reason = condErr.reason
		condition.Message = condErr.message
		if len(condition.Message) > maxMessageLength {
			condition.Message = condition.Message[:maxMessageLength] + "..."
		}
	}
	meta.SetStatusCondition(&repl.Status.Conditions, condition)
	repl.Status.ObservedGeneration = repl.Generation
	if !equality.Semantic.DeepEqual(original.Status, repl.Status) {
		err := r.Status().Patch(ctx, repl, client.MergeFrom(original), fieldOwner)
		if client.IgnoreNotFound(err) != nil {
			return errors.Join(result, fmt.Errorf("unable to update the status: %w", err))
		}
	}
	return result
}

func toConditionError(err error) *conditionError {
	condErr, ok := errors.AsType[*conditionError](err)
	if !ok {
		condErr = &conditionError{reason: reasonKubernetesError, message: err.Error()}
	}
	return condErr
}
