/*
 * Copyright © 2024 Clyso GmbH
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

package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"google.golang.org/grpc"

	"github.com/clyso/chorus/pkg/api"
	"github.com/clyso/chorus/pkg/dom"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/metrics"
	"github.com/clyso/chorus/pkg/notifications"
	"github.com/clyso/chorus/pkg/objstore"
	"github.com/clyso/chorus/pkg/policy"
	"github.com/clyso/chorus/pkg/ratelimit"
	"github.com/clyso/chorus/pkg/replication"
	"github.com/clyso/chorus/pkg/rpc"
	"github.com/clyso/chorus/pkg/store"
	"github.com/clyso/chorus/pkg/tasks"
	"github.com/clyso/chorus/pkg/trace"
	"github.com/clyso/chorus/pkg/util"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker/copy"
	"github.com/clyso/chorus/service/worker/handler"
	swift_worker "github.com/clyso/chorus/service/worker/handler/swift"
)

func Start(ctx context.Context, app dom.AppInfo, conf *Config) error {
	if err := conf.Validate(); err != nil {
		return err
	}

	features.Set(conf.Features)
	logger := log.GetLogger(conf.Log, app.App, app.AppID)
	return Serve(ctx, app, conf, logger)
}

// Serve runs the worker with validated settings in a process that already
// initialized its logger and feature flags. Use Start for a standalone service.
func Serve(ctx context.Context, app dom.AppInfo, conf *Config, logger zerolog.Logger) error {
	logger.Info().
		Str("version", app.Version).
		Str("commit", app.Commit).
		Msg("app starting...")

	shutdown, tp, err := trace.NewTracerProvider(conf.Trace, app)
	if err != nil {
		return err
	}
	defer func() {
		_ = shutdown(context.Background())
	}()

	appRedis := util.NewRedis(conf.Redis, conf.Redis.MetaDB)
	defer appRedis.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	err = appRedis.Ping(ctx).Err()
	if err != nil {
		return fmt.Errorf("%w: unable to reach app redis", err)
	}
	err = redisotel.InstrumentTracing(appRedis, redisotel.WithTracerProvider(tp))
	if err != nil {
		return fmt.Errorf("%w: unable to instrument tracing app redis", err)
	}
	logger.Info().Msg("app redis connected")

	versionSvc := meta.NewVersionService(appRedis)
	objectListStateStore := store.NewMigrationObjectListStateStore(appRedis)
	bucketListStateStore := store.NewMigrationBucketListStateStore(appRedis)

	confRedis := util.NewRedis(conf.Redis, conf.Redis.ConfigDB)
	defer confRedis.Close()
	err = redisotel.InstrumentTracing(confRedis, redisotel.WithTracerProvider(tp))
	if err != nil {
		return fmt.Errorf("%w: unable to instrument tracing app redis", err)
	}

	credsConf := conf.Storage
	if conf.Redis.Sentinel.MasterName != "" {
		credsConf.DynamicCredentials.Notifications = false
	}
	credsSvc, err := objstore.NewCredsSvcWithProviders(ctx, &credsConf, appRedis, conf.CredentialProviders)
	if err != nil {
		return err
	}
	// only Worker writes credentials: the Credentials API is served here
	if credsConf.DynamicCredentials.Enabled && credsConf.DynamicCredentials.DisableEncryption {
		logger.Warn().Msg("dynamic credentials encryption is disabled, credentials will be stored in Redis in plaintext")
	}
	metricsSvc := metrics.NewS3Service(conf.Metrics.Enabled)
	clientRegistry, err := objstore.NewRegistry(ctx, credsSvc, metricsSvc)
	if err != nil {
		return err
	}

	queueRedis := util.NewRedisAsynq(conf.Redis, conf.Redis.QueueDB)
	taskClient := asynq.NewClient(queueRedis)
	defer taskClient.Close()
	inspector := asynq.NewInspector(queueRedis)
	defer inspector.Close()
	queueSvc := tasks.NewQueueService(taskClient, inspector)
	err = policy.CheckSchemaCompatibility(ctx, app.Version, confRedis)
	if err != nil {
		return err
	}
	policySvc, err := policy.NewService(ctx, confRedis, queueSvc, conf.Storage.Main, conf.Storage.DisableProxy, credsSvc.ListAllUsers())
	if err != nil {
		return err
	}

	limiter := ratelimit.New(appRedis, conf.Storage.RateLimitConf())
	lockRedis := util.NewRedis(conf.Redis, conf.Redis.LockDB)
	defer lockRedis.Close()
	replicationStatusLocker := store.NewReplicationStatusLocker(lockRedis, conf.Lock.Overlap)
	diffLocker := store.NewDiffLocker(lockRedis, conf.Lock.Overlap)
	userLocker := store.NewUserLocker(lockRedis, conf.Lock.Overlap)
	objectLocker := store.NewObjectLocker(lockRedis, conf.Lock.Overlap)
	bucketLocker := store.NewBucketLocker(lockRedis, conf.Lock.Overlap)

	objectVersionInfoStore := store.NewObjectVersionInfoStore(confRedis)
	copySvc := copy.NewS3CopySvc(conf.Worker.CopyPartConcurrency, credsSvc, clientRegistry, metricsSvc, policySvc.GetReplicationGenerationAndStatus, conf.Worker.BackupPrefix)
	keys, err := newReplicationKeys(conf, credsSvc.CredentialLookup, copySvc.InspectDestination)
	if err != nil {
		return err
	}
	versionedMigrationSvc := handler.NewVersionedMigrationSvc(copySvc, objectVersionInfoStore, objectLocker)

	checkSvc := handler.NewDiffSvc(confRedis, clientRegistry, queueSvc, copySvc, objectLocker, diffLocker, limiter)

	notificationSvc := notifications.NewService(clientRegistry)
	workerSvc := handler.New(conf.Worker, credsSvc, clientRegistry, versionSvc, copySvc, queueSvc, limiter, objectListStateStore, objectLocker, bucketLocker, replicationStatusLocker, versionedMigrationSvc,
		notificationSvc, policySvc)

	stdLogger := log.NewStdLogger()
	redis.SetLogger(stdLogger)

	defaultRetry := fallbackRetryDelay(conf.Worker.CustomErrRetryInterval)
	srv := asynq.NewServer(
		queueRedis,
		asynq.Config{
			ShutdownTimeout: conf.ShutdownTimeout,
			Concurrency:     conf.Concurrency,
			IsFailure: func(err error) bool {
				var rlErr *dom.ErrRateLimitExceeded
				return !errors.As(err, &rlErr)
			},
			RetryDelayFunc: retryDelayFunc(defaultRetry, conf.Worker.SchedulePollInterval),
			ErrorHandler: asynq.ErrorHandlerFunc(func(ctx context.Context, task *asynq.Task, err error) {
				retried, _ := asynq.GetRetryCount(ctx)
				maxRetry, _ := asynq.GetMaxRetry(ctx)
				taskID, _ := asynq.GetTaskID(ctx)
				queue, _ := asynq.GetQueueName(ctx)
				taskLogger := zerolog.Ctx(ctx).With().Str("task_type", task.Type()).Str("task_id", taskID).Str("task_queue", queue).Int("task_max_retry", maxRetry).Int("task_retried", retried).Logger()
				// payload as a string: a task is also dropped or archived for a payload that is not valid JSON
				if errors.Is(err, asynq.RevokeTask) {
					taskLogger.Error().Str("task_payload", string(task.Payload())).Err(err).Msg("process task failed. task dropped")
					return
				}
				if errors.Is(err, asynq.SkipRetry) {
					taskLogger.Error().Str("task_payload", string(task.Payload())).Err(err).Msg("process task failed with a non-retryable error. task archived")
					return
				}
				if isTaskCanceled(ctx, err) {
					taskLogger.Info().Msg("task canceled")
					return
				}
				if retried >= maxRetry {
					taskLogger.Error().Str("task_payload", string(task.Payload())).Err(err).Msg("process task failed. task archived")
					return
				}
				var rlErr *dom.ErrRateLimitExceeded
				if errors.As(err, &rlErr) {
					taskLogger.Debug().Err(err).Msg("process task failed due to the rate limit")
					return
				}
				taskLogger.Warn().Str("task_payload", string(task.Payload())).Err(err).Msg("process task failed. task will be retried")
			}),
			Logger:                     stdLogger,
			LogLevel:                   asynq.LogLevel(zerolog.GlobalLevel() + 1),
			Queues:                     tasks.Priority,
			StrictPriority:             true,
			DynamicQueues:              true,
			DynamicQueueUpdateInterval: conf.Worker.QueueUpdateInterval,
			TaskCheckInterval:          conf.Worker.TaskCheckInterval,
			DelayedTaskCheckInterval:   conf.Worker.DelayedTaskCheckInterval,
		},
	)

	// mux maps a type to a handler
	mux := asynq.NewServeMux()
	mux.Use(log.WorkerMiddleware(conf.Log, app.App, app.AppID))
	mux.Use(trace.WorkerMiddleware(tp))
	if conf.Metrics.Enabled {
		mux.Use(metrics.WorkerMiddleware())
	}

	replicationTask := tasks.ReplicationMiddleware(
		policySvc.GetReplicationGenerationAndStatus,
		policySvc.IncrementReplicationFailed,
		conf.Worker.CustomMaxRetry,
	)
	registerCopy := func(kind string, handle func(context.Context, *asynq.Task, copy.Options) error) {
		mux.HandleFunc(kind, replicationTask(func(ctx context.Context, t *asynq.Task, repl tasks.Replication) error {
			opts := copy.Options{Generation: repl.Generation}
			if repl.Encryption != nil {
				enc, err := keys.resolve(ctx, repl.ID, repl.Generation, repl.Mode, repl.Encryption)
				if err != nil {
					return err
				}
				opts.Encryption = enc
			}
			return handle(ctx, t, opts)
		}))
	}
	registerReplication := func(kind string, handle asynq.HandlerFunc) {
		registerCopy(kind, func(ctx context.Context, t *asynq.Task, _ copy.Options) error {
			return handle(ctx, t)
		})
	}

	// common workers
	switchWorker := handler.NewSwitchSvc(conf.Worker, policySvc, clientRegistry, replicationStatusLocker)
	mux.HandleFunc(tasks.TypeApiZeroDowntimeSwitch, switchWorker.HandleZeroDowntimeReplicationSwitch)
	mux.HandleFunc(tasks.TypeApiSwitchWithDowntime, switchWorker.HandleSwitchWithDowntime)
	replicationManager := replication.NewManager(
		credsSvc, clientRegistry, queueSvc, policySvc,
		objectListStateStore, bucketListStateStore,
		replicationStatusLocker, userLocker,
		conf.Worker.InitHistorySize, conf.Worker.BackupPrefix,
		keys.checkRestore,
	)
	scheduleCtrl := handler.NewScheduleCtrl(conf.Worker, replicationManager)
	mux.HandleFunc(tasks.TypeApiReplicationSchedule, scheduleCtrl.HandleReplicationSchedule)
	mux.HandleFunc(tasks.TypeApiReplicationRestart, scheduleCtrl.HandleReplicationRestart)
	logger.Info().Msg("registered common workers")

	// S3 workers
	var copyS3 handler.ObjectCopyFunc
	if len(conf.Storage.S3Storages()) != 0 {
		registerCopy(tasks.TypeBucketCreate, workerSvc.HandleBucketCreate)
		registerCopy(tasks.TypeBucketDelete, workerSvc.HandleBucketDelete)
		registerCopy(tasks.TypeBucketSyncTags, workerSvc.HandleBucketTags)
		registerCopy(tasks.TypeBucketSyncACL, workerSvc.HandleBucketACL)
		registerCopy(tasks.TypeObjectSync, workerSvc.HandleObjectSync)
		registerCopy(tasks.TypeObjectSyncTags, workerSvc.HandleObjectTags)
		registerCopy(tasks.TypeObjectSyncACL, workerSvc.HandleObjectACL)
		registerReplication(tasks.TypeMigrateS3User, workerSvc.HandleMigrationS3User)
		registerCopy(tasks.TypeMigrateBucketListObjects, workerSvc.HandleMigrationBucketListObj)
		registerCopy(tasks.TypeMigrateObjCopy, workerSvc.HandleMigrationObjCopy)
		registerCopy(tasks.TypeRestoreBucket, workerSvc.HandleRestoreBucket)
		registerCopy(tasks.TypeRestoreBucketSettings, workerSvc.HandleRestoreBucketSettings)
		logger.Info().Msg("registered S3 workers")

		// versioned object migration workers
		registerReplication(tasks.TypeMigrateObjectListVersions, workerSvc.HandleObjectVersionList)
		registerReplication(tasks.TypeMigrateVersionedObject, workerSvc.HandleVersionedObjectMigration)
		logger.Info().Msg("registered S3 versioned workers")

		copyS3 = workerSvc.CopyObject
	} else {
		logger.Info().Msg("s3 workers not registered: no s3 storage configured")
	}

	// swift workers
	var copySwift handler.ObjectCopyFunc
	if len(conf.Storage.SwiftStorages()) != 0 {
		swiftMetaLocker := store.NewSwiftMetaLocker(lockRedis, conf.Lock.Overlap)
		swiftWorkerSvc := swift_worker.New(conf.Worker, clientRegistry, bucketListStateStore, objectListStateStore, queueSvc, limiter, objectLocker, swiftMetaLocker, bucketLocker)
		// swift tasks:
		registerReplication(tasks.TypeSwiftAccountUpdate, swiftWorkerSvc.HandleAccountUpdate)
		registerReplication(tasks.TypeSwiftContainerUpdate, swiftWorkerSvc.HandleContainerUpdate)
		registerReplication(tasks.TypeSwiftObjUpdate, swiftWorkerSvc.HandleObjectUpdate)
		registerReplication(tasks.TypeSwiftObjMetaUpdate, swiftWorkerSvc.HandleObjectMetaUpdate)
		registerReplication(tasks.TypeSwiftObjDelete, swiftWorkerSvc.HandleObjectDelete)
		registerReplication(tasks.TypeSwiftAccountMigration, swiftWorkerSvc.HandleSwiftAccountMigration)
		registerReplication(tasks.TypeSwiftContainerMigration, swiftWorkerSvc.HandleSwiftContainerMigration)
		registerReplication(tasks.TypeSwiftObjectMigration, swiftWorkerSvc.HandleSwiftObjectMigration)
		logger.Info().Msg("registered swift workers")

		copySwift = swiftWorkerSvc.CopyObject
	} else {
		logger.Info().Msg("swift workers not registered: no swift storage configured")
	}

	// diff check
	checkCtrl := handler.NewDiffCtrl(checkSvc, copyS3, copySwift)
	mux.HandleFunc(tasks.TypeDiff, checkCtrl.HandleDiff)
	mux.HandleFunc(tasks.TypeDiffListObjects, checkCtrl.HandleDiffList)
	mux.HandleFunc(tasks.TypeDiffListVersions, checkCtrl.HandleDiffListVersions)
	logger.Info().Msg("registered diff workers")

	// diff fix
	mux.HandleFunc(tasks.TypeDiffFixCollectObjects, checkCtrl.HandleDiffCollectObjects)
	mux.HandleFunc(tasks.TypeDiffFixRemoveObjects, checkCtrl.HandleDiffRemoveObjects)
	mux.HandleFunc(tasks.TypeDiffFixEnsureRemove, checkCtrl.HandleDiffEnsureObjectsRemoved)
	if copyS3 != nil {
		mux.HandleFunc(tasks.TypeDiffFixCopyS3, checkCtrl.HandleDiffFixS3Copy)
		mux.HandleFunc(tasks.TypeDiffFixS3ListVersions, checkCtrl.HandleDiffFixS3ListVersions)
		mux.HandleFunc(tasks.TypeDiffFixS3CopyVersions, checkCtrl.HandleDiffFixS3CopyVersions)
	}
	if copySwift != nil {
		mux.HandleFunc(tasks.TypeDiffFixCopySwift, checkCtrl.HandleDiffFixSwiftCopy)
	}
	logger.Info().Msg("registered diff fix workers")

	if err := queueSvc.EnqueueTask(ctx, tasks.ReplicationSchedulePayload{}); err != nil {
		return fmt.Errorf("unable to enqueue replication schedule task: %w", err)
	}

	server := util.NewServer()
	err = server.Add("queue_workers", func(ctx context.Context) error {
		err := srv.Start(mux)
		if err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}, func(_ context.Context) error {
		srv.Stop()
		srv.Shutdown()
		return nil
	})
	if err != nil {
		return err
	}

	if conf.Api.Enabled {
		chorusHandler := api.ChorusHandlers(credsSvc, rpc.NewProxyClient(appRedis), &app)
		diffHandler := api.DiffHandlers(credsSvc, checkSvc)
		var webhookConf *api.WebhookConfig
		if conf.Api.Webhook.Enabled {
			webhookConf = &conf.Api.Webhook
		}
		policyHandler := api.PolicyHandlers(
			credsSvc, clientRegistry, queueSvc, policySvc, versionSvc,
			objectListStateStore, bucketListStateStore, notificationSvc,
			replicationStatusLocker, userLocker,
			replicationManager, webhookConf, keys.prepare,
		)

		webhookEnabled := conf.Api.Webhook.Enabled
		webhookOnSeparatePorts := webhookEnabled && conf.Api.Webhook.GrpcPort > 0

		var webhookHandler pb.WebhookServer
		if webhookEnabled {
			swiftReplSvc := replication.NewSwift(queueSvc, policySvc)
			s3ReplSvc := replication.NewS3(queueSvc, versionSvc, policySvc)
			webhookHandler = api.WebhookHandlers(credsSvc, policySvc, swiftReplSvc, s3ReplSvc)
		}

		registerServices := func(srv *grpc.Server) {
			pb.RegisterChorusServer(srv, chorusHandler)
			pb.RegisterDiffServer(srv, diffHandler)
			pb.RegisterPolicyServer(srv, policyHandler)
			if webhookEnabled && !webhookOnSeparatePorts {
				pb.RegisterWebhookServer(srv, webhookHandler)
			}
		}
		start, stop, err := api.NewGrpcServer(conf.Api.GrpcPort, registerServices, tp, conf.Log, app)
		if err != nil {
			return err
		}
		err = server.Add("grpc_api", start, stop)
		if err != nil {
			return err
		}
		start, stop, err = api.GRPCGateway(ctx, conf.Api, func(ctx context.Context, mux *runtime.ServeMux, endpoint string, opts []grpc.DialOption) error {
			if err := pb.RegisterChorusHandlerFromEndpoint(ctx, mux, endpoint, opts); err != nil {
				return err
			}
			if err := pb.RegisterDiffHandlerFromEndpoint(ctx, mux, endpoint, opts); err != nil {
				return err
			}
			if err := pb.RegisterPolicyHandlerFromEndpoint(ctx, mux, endpoint, opts); err != nil {
				return err
			}
			if webhookEnabled && !webhookOnSeparatePorts {
				if err := pb.RegisterWebhookHandlerFromEndpoint(ctx, mux, endpoint, opts); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		err = server.Add("http_api", start, stop)
		if err != nil {
			return err
		}
		logger.Info().Msg("management api created")

		if webhookOnSeparatePorts {
			start, stop, err = api.NewGrpcServer(conf.Api.Webhook.GrpcPort, func(srv *grpc.Server) {
				pb.RegisterWebhookServer(srv, webhookHandler)
			}, tp, conf.Log, app)
			if err != nil {
				return err
			}
			err = server.Add("webhook_grpc", start, stop)
			if err != nil {
				return err
			}

			webhookApiConf := &api.Config{
				GrpcPort: conf.Api.Webhook.GrpcPort,
				HttpPort: conf.Api.Webhook.HttpPort,
				Secure:   conf.Api.Secure,
			}
			start, stop, err = api.GRPCGateway(ctx, webhookApiConf, pb.RegisterWebhookHandlerFromEndpoint)
			if err != nil {
				return err
			}
			err = server.Add("webhook_http", start, stop)
			if err != nil {
				return err
			}
			logger.Info().Int("grpc_port", conf.Api.Webhook.GrpcPort).Int("http_port", conf.Api.Webhook.HttpPort).Msg("webhook api created on separate ports")
		}
	}

	if conf.Metrics.Enabled {
		start, stop := metrics.Server(ctx, conf.Metrics.Port, app)
		err = server.Add("worker_metrics", start, stop)
		if err != nil {
			return err
		}
		zerolog.Ctx(ctx).Info().Msg("metrics enabled")
	}

	zerolog.Ctx(ctx).Info().Msg("starting workers...")
	return server.Start(ctx)
}

func retryDelayFunc(fallback asynq.RetryDelayFunc, schedulePollInterval time.Duration) asynq.RetryDelayFunc {
	return func(n int, err error, task *asynq.Task) time.Duration {
		var rlErr *dom.ErrRateLimitExceeded
		if errors.As(err, &rlErr) {
			return rlErr.RetryIn
		}
		if task.Type() == tasks.TypeApiReplicationSchedule {
			// the retry count of this task only grows, and so does the default delay
			return schedulePollInterval
		}
		return fallback(n, err, task)
	}
}

func fallbackRetryDelay(customInterval *time.Duration) asynq.RetryDelayFunc {
	if customInterval == nil || *customInterval <= 0 {
		return asynq.DefaultRetryDelayFunc
	}
	return func(_ int, _ error, _ *asynq.Task) time.Duration {
		return *customInterval
	}
}

// isTaskCanceled: the asynq Inspector cancels a running task by canceling its context.
func isTaskCanceled(taskCtx context.Context, err error) bool {
	return errors.Is(err, context.Canceled) && errors.Is(taskCtx.Err(), context.Canceled)
}
