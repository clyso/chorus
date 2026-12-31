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
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/clyso/chorus/operator/api/v1alpha1"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

const (
	callTimeout = time.Minute
	// the Chorus server closes connections with a shorter interval than 30s
	keepaliveInterval = time.Minute
	keepaliveTimeout  = 10 * time.Second
	connectTimeout    = 20 * time.Second
	// the default of 2 minutes would delay the retries of the reconciler after an outage
	maxReconnectDelay = 5 * time.Second

	// status messages of the Chorus API
	credentialsUnavailable = "CredentialsUnavailable"
	storageUnavailable     = "StorageUnavailable"
)

// ConnectChorus does not wait until the connection is established.
func ConnectChorus(address string) (*grpc.ClientConn, error) {
	reconnect := backoff.DefaultConfig
	reconnect.MaxDelay = maxReconnectDelay
	return grpc.NewClient(address,
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: reconnect, MinConnectTimeout: connectTimeout}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: keepaliveInterval, Timeout: keepaliveTimeout}),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			ctx, cancel := context.WithTimeout(ctx, callTimeout)
			defer cancel()
			return invoker(ctx, method, req, reply, cc, opts...)
		}),
	)
}

func replicationID(repl *v1alpha1.Replication) *pb.ReplicationID {
	id := &pb.ReplicationID{
		User:        chorusUser(repl),
		FromStorage: repl.Spec.From.Storage,
		ToStorage:   repl.Spec.To.Storage,
	}
	if bucket := repl.Spec.From.Bucket; bucket != "" {
		id.FromBucket = new(string(bucket))
		id.ToBucket = new(string(cmp.Or(repl.Spec.To.Bucket, bucket)))
	}
	return id
}

func replicationMode(repl *v1alpha1.Replication) pb.ReplicationMode {
	if repl.Spec.Mode == v1alpha1.ModeBackup {
		return pb.ReplicationMode_MODE_BACKUP
	}
	return pb.ReplicationMode_MODE_MIGRATION
}

func replicationOptions(repl *v1alpha1.Replication) *pb.ReplicationOpts {
	opts := &pb.ReplicationOpts{Schedule: (*string)(repl.Spec.Schedule)}
	if options := repl.Spec.Options; options != nil {
		opts.Versioning = options.Versioning
		opts.Tagging = options.Tagging
		opts.Acl = options.ACL
		opts.Lifecycle = options.Lifecycle
		opts.Policy = options.Policy
		opts.PreserveAclGrants = options.PreserveACLGrants
		opts.Sse = sseMode(options.SSE)
	}
	return opts
}

func sseMode(mode v1alpha1.SSEMode) *pb.SSEMode {
	switch mode {
	case v1alpha1.SSENone:
		return pb.SSEMode_SSE_MODE_NONE.Enum()
	case v1alpha1.SSECopy:
		return pb.SSEMode_SSE_MODE_COPY.Enum()
	case v1alpha1.SSEAlways:
		return pb.SSEMode_SSE_MODE_ALWAYS.Enum()
	default:
		return nil
	}
}

func isRestoreActive(repl *v1alpha1.Replication) bool {
	return repl.Spec.Restore != nil && repl.Spec.Restore.Active
}

// getReplication returns nil if Chorus does not have the replication.
func (r *ReplicationReconciler) getReplication(ctx context.Context, repl *v1alpha1.Replication) (*pb.Replication, error) {
	info, err := r.Policy.GetReplication(ctx, replicationID(repl))
	if status.Code(err) == codes.NotFound {
		return nil, nil
	}
	return info, err
}

// syncReplication makes Chorus match the spec and writes the runs into the status, if Chorus can be read.
func (r *ReplicationReconciler) syncReplication(ctx context.Context, repl *v1alpha1.Replication, creds credentials, canCreate bool) error {
	info, err := r.getReplication(ctx, repl)
	if err != nil {
		return err
	}
	isStarted, syncErr := r.applySpec(ctx, repl, info, creds, canCreate)
	if isStarted {
		repl.Status.LastHandledRestart = repl.Annotations[restartAnnotation]
		// whoever waits for the restart must not find the previous run in the status, also if the new one cannot be read
		repl.Status.CurrentRun = nil
		if info, err = r.getReplication(ctx, repl); err != nil {
			return cmp.Or(syncErr, err)
		}
	}
	return cmp.Or(syncErr, updateRuns(repl, info))
}

// info is nil if the replication is missing.
func (r *ReplicationReconciler) applySpec(ctx context.Context, repl *v1alpha1.Replication, info *pb.Replication,
	creds credentials, canCreate bool) (isStarted bool, err error) {
	if canCreate {
		if err := r.registerCredentials(ctx, repl, creds, info == nil); err != nil {
			return false, err
		}
	}
	if info == nil {
		if !canCreate {
			return false, nil
		}
		if info, err = r.createReplication(ctx, repl); err != nil {
			return false, err
		}
		isStarted = true
	}
	if info.Mode != replicationMode(repl) && info.Mode != pb.ReplicationMode_MODE_RESTORE {
		// The finalizer of a deleted resource was removed by hand, or two resources with different modes
		// were created at the same time.
		return isStarted, &conditionError{reason: reasonChorusRejected, message: fmt.Sprintf(
			"Chorus already has this replication with %s. Delete this resource and create it again", info.Mode)}
	}
	if err := r.syncSettings(ctx, repl, info); err != nil || repl.Spec.Paused {
		return isStarted, err
	}
	restart := repl.Annotations[restartAnnotation]
	isRestartNeeded := !isStarted && restart != "" && restart != repl.Status.LastHandledRestart
	isRestoring := info.Mode == pb.ReplicationMode_MODE_RESTORE
	switch {
	case isRestoreActive(repl) && !isRestoring:
		err = r.startRestore(ctx, info.Id, repl.Spec.Restore.Force)
	case !isRestoreActive(repl) && isRestoring:
		return r.endRestore(ctx, info.Id, isRestartNeeded)
	case isRestartNeeded:
		_, err = r.Policy.RestartReplication(ctx, info.Id)
	default:
		return isStarted, nil
	}
	return isStarted || err == nil, err
}

// The references never change for a user. force is for a replication that Chorus does not have: it loses both together
// with its Redis data.
func (r *ReplicationReconciler) registerCredentials(ctx context.Context, repl *v1alpha1.Replication, creds credentials, force bool) error {
	user := chorusUser(repl)
	if _, ok := r.registered.Load(user); ok && !force {
		return nil
	}
	for _, pair := range []storageCredentials{creds.from, creds.to} {
		if _, err := r.Chorus.SetUserCredentials(ctx, pair.request(user)); err != nil {
			return err
		}
	}
	r.registered.Store(user, true)
	return nil
}

func (r *ReplicationReconciler) createReplication(ctx context.Context, repl *v1alpha1.Replication) (*pb.Replication, error) {
	if isRestoreActive(repl) && !repl.Spec.Restore.Force {
		return nil, &conditionError{reason: reasonRestoreNeedsForce, message: "Chorus does not have this replication. To create it, " +
			"Chorus first starts a backup, which can overwrite the existing one. If the source has the good data, set restore.active to false. " +
			"Otherwise delete or empty the source buckets, then set restore.force to true"}
	}
	info := &pb.Replication{Id: replicationID(repl), Mode: replicationMode(repl), Opts: replicationOptions(repl)}
	_, err := r.Policy.AddReplication(ctx, &pb.AddReplicationRequest{Id: info.Id, Mode: info.Mode, Opts: info.Opts})
	return info, err
}

func (r *ReplicationReconciler) syncSettings(ctx context.Context, repl *v1alpha1.Replication, info *pb.Replication) error {
	// Before the options: a rejected schedule must not prevent a pause.
	// Also if IsPaused is set: it does not tell whether all queues of the replication are paused.
	if repl.Spec.Paused {
		if _, err := r.Policy.PauseReplication(ctx, info.Id); err != nil {
			return err
		}
	}
	if opts := replicationOptions(repl); !proto.Equal(opts, info.Opts) {
		_, err := r.Policy.UpdateReplicationOptions(ctx, &pb.UpdateReplicationOptionsRequest{Id: info.Id, Opts: opts})
		if err != nil {
			return err
		}
	}
	if !repl.Spec.Paused && info.IsPaused {
		if _, err := r.Policy.ResumeReplication(ctx, info.Id); err != nil {
			return err
		}
	}
	return nil
}

func (r *ReplicationReconciler) startRestore(ctx context.Context, id *pb.ReplicationID, force bool) error {
	_, err := r.Policy.RestoreReplication(ctx, &pb.RestoreReplicationRequest{Id: id, Force: force})
	if err == nil || !force {
		// without force, the restore waits for unfinished tasks, which a pause would stop
		return err
	}
	// A scheduled backup of a damaged source must not run before the next try, which resumes the replication.
	if _, pauseErr := r.Policy.PauseReplication(context.WithoutCancel(ctx), id); pauseErr != nil {
		ctrl.LoggerFrom(ctx).Info("the backup is not paused until the restore starts",
			"code", status.Code(pauseErr).String())
	}
	return err
}

// endRestore returns true if it started a run.
func (r *ReplicationReconciler) endRestore(ctx context.Context, id *pb.ReplicationID, restart bool) (bool, error) {
	_, err := r.Policy.EndRestore(ctx, &pb.EndRestoreRequest{Id: id})
	if !restart || status.Code(err) != codes.InvalidArgument {
		return err == nil, err
	}
	// A restore with failures can be ended only after a restart. It overwrites the source, so only the user can decide it.
	_, restartErr := r.Policy.RestartReplication(ctx, id)
	return restartErr == nil, cmp.Or(restartErr, err)
}

func chorusError(err error) error {
	if err == nil {
		return nil
	}
	if condErr, ok := errors.AsType[*conditionError](err); ok {
		return condErr
	}
	st := status.Convert(err)
	switch {
	case st.Code() == codes.Unavailable && st.Message() == credentialsUnavailable:
		return &conditionError{reason: reasonCredentialsNotUsable, message: "Chorus cannot read the credentials, or a storage rejects them. " +
			"A new or changed Secret takes up to about 2 minutes to reach Chorus. If the error stays, see the log of the Chorus worker"}
	case st.Code() == codes.Unavailable && st.Message() == storageUnavailable:
		return &conditionError{reason: reasonChorusError, message: "Chorus cannot access a storage, see the log of the Chorus worker"}
	case st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded:
		return &conditionError{reason: reasonChorusUnavailable, message: "no answer from the Chorus API: " + st.Message()}
	case st.Code() == codes.ResourceExhausted:
		return &conditionError{reason: reasonChorusUnavailable, message: "Chorus is busy with another operation or limits requests, the call will be repeated"}
	case st.Code() == codes.Internal || st.Code() == codes.Unknown:
		return &conditionError{reason: reasonChorusError, message: fmt.Sprintf(
			"Chorus failed, see the log of the Chorus worker: %s", st.Message())}
	default:
		message := st.Message()
		for _, code := range []string{"InvalidArg: ", "NotFound: "} {
			message = strings.TrimPrefix(message, code)
		}
		return &conditionError{reason: reasonChorusRejected, message: "Chorus rejected the request: " + message}
	}
}
