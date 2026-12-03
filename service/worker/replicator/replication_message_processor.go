package replicator

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	otellog "go.opentelemetry.io/otel/log"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/rpc"
	"go.temporal.io/server/common/wideevents"
)

const (
	fetchTaskRequestTimeout                   = 10 * time.Second
	pollTimerJitterCoefficient                = 0.2
	pollIntervalSecs                          = 1
	taskProcessorErrorRetryWait               = time.Second
	taskProcessorErrorRetryBackoffCoefficient = 1
	taskProcessorErrorRetryMaxAttampts        = 5

	taskQueueUserDataSkipLocalNamespace    = "local_namespace"
	taskQueueUserDataSkipNamespaceNotFound = "namespace_not_found"

	// Namespace replication tasks (failover, register, update) are gated on the
	// cluster-global namespace metadata CAS, which can churn under contention.
	// Allow more attempts than other task types so a brief CAS burst or storage
	// wobble doesn't drop them into the DLQ.
	namespaceTaskRetryMaxAttempts = 30
)

func newReplicationMessageProcessor(
	currentCluster string,
	sourceCluster string,
	logger log.Logger,
	eventLogger otellog.Logger,
	emitNamespaceLifecycleEvents dynamicconfig.BoolPropertyFn,
	userDataReplicationEvents dynamicconfig.BoolPropertyFn,
	eventDataProvider wideevents.NamespaceReplicationTaskEventDataProvider,
	remotePeer adminservice.AdminServiceClient,
	metricsHandler metrics.Handler,
	namespaceTaskExecutor nsreplication.TaskExecutor,
	customTaskHandler func(ctx context.Context, task *replicationspb.ReplicationTask) error,
	hostInfo membership.HostInfo,
	serviceResolver membership.ServiceResolver,
	namespaceReplicationQueue persistence.NamespaceReplicationQueue,
	matchingClient matchingservice.MatchingServiceClient,
	namespaceRegistry namespace.Registry,
) *replicationMessageProcessor {
	defaultRetryPolicy := backoff.NewExponentialRetryPolicy(taskProcessorErrorRetryWait).
		WithBackoffCoefficient(taskProcessorErrorRetryBackoffCoefficient).
		WithMaximumAttempts(taskProcessorErrorRetryMaxAttampts)

	namespaceTaskRetryPolicy := backoff.NewExponentialRetryPolicy(taskProcessorErrorRetryWait).
		WithBackoffCoefficient(taskProcessorErrorRetryBackoffCoefficient).
		WithMaximumAttempts(namespaceTaskRetryMaxAttempts)

	// Namespace tasks get more retry attempts because they're gated on the
	// cluster-global namespace metadata CAS; other task types stay on the
	// shorter default to keep the single-threaded loop responsive.
	retryPolicyForTask := func(task *replicationspb.ReplicationTask) backoff.RetryPolicy {
		switch task.TaskType {
		case enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK:
			return namespaceTaskRetryPolicy
		default:
			return defaultRetryPolicy
		}
	}

	return &replicationMessageProcessor{
		hostInfo:                     hostInfo,
		serviceResolver:              serviceResolver,
		status:                       common.DaemonStatusInitialized,
		currentCluster:               currentCluster,
		sourceCluster:                sourceCluster,
		logger:                       logger,
		eventLogger:                  eventLogger,
		emitNamespaceLifecycleEvents: emitNamespaceLifecycleEvents,
		userDataReplicationEvents:    userDataReplicationEvents,
		eventDataProvider:            eventDataProvider,
		remotePeer:                   remotePeer,
		namespaceTaskExecutor:        namespaceTaskExecutor,
		customTaskHandler:            customTaskHandler,
		metricsHandler:               metricsHandler.WithTags(metrics.OperationTag(metrics.NamespaceReplicationTaskScope)),
		applyOutcomeMetricsHandler:   metricsHandler,
		retryPolicyForTask:           retryPolicyForTask,
		lastProcessedMessageID:       -1,
		lastRetrievedMessageID:       -1,
		done:                         make(chan struct{}),
		namespaceReplicationQueue:    namespaceReplicationQueue,
		matchingClient:               matchingClient,
		namespaceRegistry:            namespaceRegistry,
	}
}

type (
	replicationMessageProcessor struct {
		hostInfo                     membership.HostInfo
		serviceResolver              membership.ServiceResolver
		status                       int32
		currentCluster               string
		sourceCluster                string
		logger                       log.Logger
		eventLogger                  otellog.Logger
		emitNamespaceLifecycleEvents dynamicconfig.BoolPropertyFn
		userDataReplicationEvents    dynamicconfig.BoolPropertyFn
		eventDataProvider            wideevents.NamespaceReplicationTaskEventDataProvider
		remotePeer                   adminservice.AdminServiceClient
		namespaceTaskExecutor        nsreplication.TaskExecutor
		customTaskHandler            func(ctx context.Context, task *replicationspb.ReplicationTask) error
		metricsHandler               metrics.Handler
		applyOutcomeMetricsHandler   metrics.Handler
		retryPolicyForTask           func(*replicationspb.ReplicationTask) backoff.RetryPolicy
		lastProcessedMessageID       int64
		lastRetrievedMessageID       int64
		done                         chan struct{}
		namespaceReplicationQueue    persistence.NamespaceReplicationQueue
		matchingClient               matchingservice.MatchingServiceClient
		namespaceRegistry            namespace.Registry
	}

	taskQueueUserDataDeliveryKey struct{}

	taskQueueUserDataDelivery struct {
		info           *matchingservice.TaskQueueUserDataReplicationInfo
		attrs          *replicationspb.TaskQueueUserDataAttributes
		fetchedAt      time.Time
		startedAt      time.Time
		visibilityTime time.Time
		stage          string
		skipReason     string
		firstError     error
	}
)

func (p *replicationMessageProcessor) Start() {
	if !atomic.CompareAndSwapInt32(&p.status, common.DaemonStatusInitialized, common.DaemonStatusStarted) {
		return
	}

	go p.processorLoop()
}

func (p *replicationMessageProcessor) processorLoop() {
	timer := time.NewTimer(getWaitDuration())

	for {
		select {
		case <-timer.C:
			p.handleReplicationTasks()
			timer.Reset(getWaitDuration())
		case <-p.done:
			timer.Stop()
			return
		}
	}
}

func (p *replicationMessageProcessor) handleReplicationTasks() {
	// The following is a best effort to make sure only one worker is processing tasks for a
	// particular source cluster. When the ring is under reconfiguration, it is possible that
	// for a small period of time two or more workers think they are the owner and try to execute
	// the processing logic. This will not result in correctness issue as namespace replication task
	// processing will be protected by version check.
	info, err := p.serviceResolver.Lookup(p.sourceCluster)
	if err != nil {
		p.logger.Info("Failed to lookup host info. Skip current run")
		return
	}

	if info.Identity() != p.hostInfo.Identity() {
		p.logger.Debug("Worker not responsible for source cluster", tag.ClusterName(p.sourceCluster))
		return
	}

	ctx, cancel := rpc.NewContextWithTimeoutAndVersionHeaders(fetchTaskRequestTimeout)
	ctx = headers.SetCallerInfo(ctx, headers.SystemPreemptableCallerInfo)
	request := &adminservice.GetNamespaceReplicationMessagesRequest{
		ClusterName:            p.currentCluster,
		LastRetrievedMessageId: p.lastRetrievedMessageID,
		LastProcessedMessageId: p.lastProcessedMessageID,
	}
	response, err := p.remotePeer.GetNamespaceReplicationMessages(ctx, request)
	defer cancel()

	if err != nil {
		p.logger.Error("Failed to get replication tasks", tag.Error(err))
		return
	}

	fetchedAt := time.Now().UTC()
	p.logger.Debug("Successfully fetched namespace replication tasks", tag.Counter(len(response.Messages.ReplicationTasks)))

	// TODO: specify a timeout for processing namespace replication tasks
	taskCtx := headers.SetCallerInfo(context.TODO(), headers.SystemPreemptableCallerInfo)
	for taskIndex := range response.Messages.ReplicationTasks {
		if p.isStopped() {
			// Don't ack; the next owner reprocesses from the last acked message.
			return
		}
		task := response.Messages.ReplicationTasks[taskIndex]
		taskMetricsCtx := nsreplication.WithTaskMetricsContext(taskCtx, nsreplication.TaskMetricsContext{
			SourceCluster:  p.sourceCluster,
			TargetCluster:  p.currentCluster,
			Transport:      nsreplication.LegacyMetricsTransport,
			VisibilityTime: task.GetVisibilityTime(),
		})
		eventData, emitEvents := p.namespaceReplicationEventData(task)
		userDataDelivery := p.newTaskQueueUserDataDelivery(task, fetchedAt)
		if userDataDelivery != nil {
			taskMetricsCtx = context.WithValue(taskMetricsCtx, taskQueueUserDataDeliveryKey{}, userDataDelivery)
		}
		if emitEvents {
			p.emitNamespaceReplicationEvent(
				eventData,
				task.GetSourceTaskId(),
				wideevents.NamespaceReplicationReceived,
				0,
				nil,
			)
		}

		attemptCount := 0
		sourceTaskID := task.GetSourceTaskId()
		policy := p.retryPolicyForTask(task)
		err := backoff.ThrottleRetry(func() error {
			attemptCount++
			attemptCtx := taskMetricsCtx
			if userDataDelivery != nil {
				userDataDelivery.info.WorkerAttempt = int32(attemptCount)
			}
			if emitEvents {
				attemptCtx = wideevents.SetNamespaceReplicationTaskContext(attemptCtx, wideevents.NamespaceReplicationTaskContext{
					SourceCluster: p.sourceCluster,
					TargetCluster: p.currentCluster,
					SourceTaskID:  &sourceTaskID,
					AttemptCount:  attemptCount,
					EventData:     eventData,
				})
			}
			attemptErr := p.handleReplicationTask(attemptCtx, task)
			if userDataDelivery != nil && userDataDelivery.firstError == nil {
				userDataDelivery.firstError = attemptErr
			}
			return attemptErr
		}, policy, p.isRetryable)

		if userDataDelivery != nil {
			p.emitTaskQueueUserDataApplyResult(userDataDelivery, err)
		}
		if err != nil {
			metrics.ReplicatorFailures.With(p.metricsHandler).Record(1, metrics.ReplicationTaskTypeTag(task.TaskType))
			p.logger.Error("Failed to apply replication tasks", tag.Error(err))

			if p.shouldAbandon() {
				// Failures here are often caused by the handoff itself (e.g. our clients shutting down), and
				// the new owner reprocesses the task, so neither DLQ it nor ack it.
				p.logger.Info("Abandoning namespace replication task: processor stopping or no longer owns source cluster",
					tag.SourceCluster(p.sourceCluster), tag.TaskID(sourceTaskID))
				return
			}

			dlqErr := p.writeNamespaceReplicationDLQ(
				taskCtx, task, policy, userDataDelivery, len(response.Messages.ReplicationTasks)-taskIndex-1,
			)
			if dlqErr != nil {
				p.logger.Error("Failed to put replication tasks to DLQ", tag.Error(dlqErr))
				metrics.ReplicatorDLQFailures.With(p.metricsHandler).Record(1)
				return
			}
			if task.GetTaskType() == enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK {
				nsreplication.RecordLegacyTerminalFailure(
					taskMetricsCtx,
					p.applyOutcomeMetricsHandler,
					task.GetNamespaceTaskAttributes(),
				)
			} else if task.GetTaskType() == enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA {
				recordTaskQueueUserDataOutcome(
					taskMetricsCtx,
					p.applyOutcomeMetricsHandler,
					task.GetTaskQueueUserDataAttributes(),
					taskQueueUserDataMetricsOutcomeTerminalFailure,
				)
			}

			if emitEvents {
				p.emitNamespaceReplicationEvent(
					eventData,
					task.GetSourceTaskId(),
					wideevents.NamespaceReplicationDLQed,
					attemptCount,
					err,
				)
			}
		}
	}

	p.lastProcessedMessageID = response.Messages.GetLastRetrievedMessageId()
	p.lastRetrievedMessageID = response.Messages.GetLastRetrievedMessageId()
}

func (p *replicationMessageProcessor) newTaskQueueUserDataDelivery(
	task *replicationspb.ReplicationTask,
	fetchedAt time.Time,
) *taskQueueUserDataDelivery {
	if task.GetTaskType() != enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA ||
		p.eventLogger == nil || p.userDataReplicationEvents == nil || !p.userDataReplicationEvents() {
		return nil
	}
	delivery := &taskQueueUserDataDelivery{
		info: &matchingservice.TaskQueueUserDataReplicationInfo{
			SourceCluster: p.sourceCluster,
			TargetCluster: p.currentCluster,
			SourceTaskId:  task.GetSourceTaskId(),
			DeliveryId:    uuid.NewString(),
		},
		attrs:     task.GetTaskQueueUserDataAttributes(),
		fetchedAt: fetchedAt,
		startedAt: time.Now().UTC(),
	}
	if visibilityTime := task.GetVisibilityTime(); visibilityTime != nil && visibilityTime.IsValid() {
		delivery.visibilityTime = visibilityTime.AsTime()
	}
	return delivery
}

func (p *replicationMessageProcessor) emitTaskQueueUserDataApplyResult(
	delivery *taskQueueUserDataDelivery,
	err error,
) {
	var outcome string
	switch {
	case err != nil:
		outcome = "failed"
	case delivery.skipReason == taskQueueUserDataSkipNamespaceNotFound:
		// Every cluster connected to the source receives the task, and clusters without the namespace drop it.
		// The not_admitted outcome metric counts these.
		return
	case delivery.skipReason != "":
		outcome = "skipped"
	default:
		outcome = "acknowledged"
	}

	details := map[string]any{
		"outcome":          outcome,
		"attempt_count":    delivery.info.GetWorkerAttempt(),
		"batch_fetched_at": delivery.fetchedAt,
		"processing_start": delivery.startedAt,
	}
	if !delivery.visibilityTime.IsZero() {
		details["visibility_time"] = delivery.visibilityTime
	}
	if delivery.skipReason != "" {
		details["skip_reason"] = delivery.skipReason
	}
	if delivery.firstError != nil {
		details["first_error_code"] = wideevents.TaskQueueUserDataReplicationErrorCode(delivery.firstError).String()
	}
	if err != nil {
		details["failure_stage"] = delivery.stage
		if isTransientRetryableError(err) {
			details["retry_stop_reason"] = "retry_policy_exhausted"
		} else {
			details["retry_stop_reason"] = "non_retryable_error"
		}
	}
	wideevents.Emit(p.eventLogger, wideevents.TaskQueueUserDataReplicationEvent{
		Phase:       wideevents.TaskQueueUserDataApplyResult,
		NamespaceID: delivery.attrs.GetNamespaceId(),
		TaskQueue:   delivery.attrs.GetTaskQueueName(),
		Info:        delivery.info,
		Details:     details,
		Error:       err,
	})
}

func (p *replicationMessageProcessor) writeNamespaceReplicationDLQ(
	ctx context.Context,
	task *replicationspb.ReplicationTask,
	policy backoff.RetryPolicy,
	delivery *taskQueueUserDataDelivery,
	remainingTasks int,
) error {
	var observation *persistence.NamespaceReplicationDLQWriteObservation
	var attemptCount int
	var earlierUnknown bool
	var unknown bool
	err := backoff.ThrottleRetry(func() error {
		attemptCtx := ctx
		if delivery != nil {
			attemptCount++
			earlierUnknown = earlierUnknown || unknown
			observation = &persistence.NamespaceReplicationDLQWriteObservation{Stage: "namespace_lookup"}
			attemptCtx = persistence.WithNamespaceReplicationDLQWriteObservation(ctx, observation)
		}
		err := p.putNamespaceReplicationTaskToDLQ(attemptCtx, task, observation)
		unknown = observation != nil && observation.Stage == persistence.NamespaceReplicationDLQStageEnqueue &&
			wideevents.TaskQueueUserDataReplicationOutcomeUnknown(err)
		return err
	}, policy, p.isRetryable)
	if delivery == nil {
		return err
	}
	details := map[string]any{
		"attempt_count":                      attemptCount,
		"earlier_worker_dlq_attempt_unknown": earlierUnknown,
	}
	switch {
	case err == nil:
		details["outcome"] = "acknowledged"
	case unknown:
		details["outcome"] = "unknown"
	default:
		details["outcome"] = "failed"
	}
	if err != nil {
		details["failure_stage"] = observation.Stage
		details["remaining_tasks_in_batch"] = remainingTasks
	} else if observation.MessageID != nil {
		details["dlq_message_id"] = *observation.MessageID
		ackCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		ackLevel, ackErr := p.namespaceReplicationQueue.GetDLQAckLevel(ackCtx)
		cancel()
		if ackErr == nil {
			details["observed_dlq_ack_level"] = ackLevel
			details["above_observed_dlq_ack_level"] = *observation.MessageID > ackLevel
		} else {
			details["dlq_ack_lookup_error_code"] = wideevents.TaskQueueUserDataReplicationErrorCode(ackErr).String()
		}
	}
	wideevents.Emit(p.eventLogger, wideevents.TaskQueueUserDataReplicationEvent{
		Phase:       wideevents.TaskQueueUserDataDLQWrite,
		NamespaceID: delivery.attrs.GetNamespaceId(),
		TaskQueue:   delivery.attrs.GetTaskQueueName(),
		Info:        delivery.info,
		Details:     details,
		Error:       err,
	})
	return err
}

func (p *replicationMessageProcessor) emitNamespaceReplicationEvent(
	eventData wideevents.NamespaceReplicationTaskEventData,
	sourceTaskID int64,
	phase wideevents.NamespaceReplicationPhase,
	attemptCount int,
	err error,
) {
	wideevents.EmitNamespaceReplicationLifecycle(p.eventLogger, wideevents.NamespaceReplicationLifecycleInput{
		Phase:         phase,
		EventData:     eventData,
		SourceCluster: p.sourceCluster,
		TargetCluster: p.currentCluster,
		SourceTaskID:  &sourceTaskID,
		AttemptCount:  attemptCount,
		Error:         err,
	})
}

func (p *replicationMessageProcessor) namespaceReplicationEventData(
	task *replicationspb.ReplicationTask,
) (wideevents.NamespaceReplicationTaskEventData, bool) {
	if !p.emitNamespaceLifecycleEvents() {
		return wideevents.NamespaceReplicationTaskEventData{}, false
	}
	return p.eventDataProvider.Extract(task)
}

func (p *replicationMessageProcessor) putNamespaceReplicationTaskToDLQ(
	ctx context.Context,
	task *replicationspb.ReplicationTask,
	observation *persistence.NamespaceReplicationDLQWriteObservation,
) error {
	switch task.TaskType {
	case enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK:
		metrics.NamespaceReplicationEnqueueDLQCount.With(p.metricsHandler).
			Record(1,
				metrics.ReplicationTaskTypeTag(task.TaskType),
				metrics.NamespaceTag(task.GetNamespaceTaskAttributes().GetInfo().GetName()),
			)
	case enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA:
		ns, err := p.namespaceRegistry.GetNamespaceByID(namespace.ID(task.GetTaskQueueUserDataAttributes().GetNamespaceId()))
		if err != nil {
			return err
		}
		if observation != nil {
			observation.Stage = persistence.NamespaceReplicationDLQStageEnqueue
		}
		metrics.NamespaceReplicationEnqueueDLQCount.With(p.metricsHandler).
			Record(1,
				metrics.ReplicationTaskTypeTag(task.TaskType),
				metrics.NamespaceTag(ns.Name().String()),
			)
	default:
		if p.customTaskHandler != nil {
			return p.namespaceReplicationQueue.PublishToDLQ(ctx, task)
		}
		return serviceerror.NewUnavailable(
			fmt.Sprintf("Namespace replication task type not supported: %v", task.TaskType),
		)
	}
	return p.namespaceReplicationQueue.PublishToDLQ(ctx, task)
}

func (p *replicationMessageProcessor) handleReplicationTask(
	ctx context.Context,
	task *replicationspb.ReplicationTask,
) error {
	metricsTag := metrics.ReplicationTaskTypeTag(task.TaskType)
	metrics.ReplicatorMessages.With(p.metricsHandler).Record(1, metricsTag)
	startTime := time.Now().UTC()
	defer func() {
		metrics.ReplicatorLatency.With(p.metricsHandler).Record(time.Since(startTime), metricsTag)
	}()

	switch task.TaskType {
	case enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK:
		attr := task.GetNamespaceTaskAttributes()
		err := p.namespaceTaskExecutor.Execute(ctx, attr)
		if err != nil {
			p.logger.Error("unable to process namespace replication task",
				tag.WorkflowNamespaceID(attr.Id),
				tag.Error(err))
		}
		return err
	case enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA:
		attr := task.GetTaskQueueUserDataAttributes()
		err := p.handleTaskQueueUserDataReplicationTask(ctx, attr)
		if err != nil {
			p.logger.Error(fmt.Sprintf("unable to process task queue metadata replication task, %v", attr.TaskQueueName),
				tag.WorkflowNamespaceID(attr.NamespaceId),
				tag.Error(err))
		}
		return err
	default:
		if p.customTaskHandler != nil {
			return p.customTaskHandler(ctx, task)
		}
		return fmt.Errorf("cannot handle replication task of type %v", task.TaskType)
	}
}

func (p *replicationMessageProcessor) handleTaskQueueUserDataReplicationTask(
	ctx context.Context,
	attrs *replicationspb.TaskQueueUserDataAttributes,
) error {
	delivery, observed := ctx.Value(taskQueueUserDataDeliveryKey{}).(*taskQueueUserDataDelivery)
	if observed {
		delivery.stage = "namespace_lookup"
	}
	namespaceEntry, err := p.namespaceRegistry.GetNamespaceByID(namespace.ID(attrs.GetNamespaceId()))
	switch err.(type) {
	case nil:
		if observed {
			delivery.info.Namespace = namespaceEntry.Name().String()
		}
		if !namespaceEntry.IsGlobalNamespace() {
			if observed {
				delivery.skipReason = taskQueueUserDataSkipLocalNamespace
			}
			p.logger.Warn(
				"Task queue user data replication task skipped because namespace is local",
				tag.WorkflowNamespaceID(attrs.GetNamespaceId()),
				tag.TaskQueueName(attrs.GetTaskQueueName()),
				tag.SourceCluster(p.sourceCluster),
			)
			recordTaskQueueUserDataOutcome(
				ctx,
				p.applyOutcomeMetricsHandler,
				attrs,
				taskQueueUserDataMetricsOutcomeNotAdmitted,
			)
			return nil
		}
	case *serviceerror.NamespaceNotFound:
		if observed {
			delivery.skipReason = taskQueueUserDataSkipNamespaceNotFound
		}
		// The namespace in the request isn't registered on this cluster, drop the replication task.
		// This is okay and enables using the cluster-global replication queue to replicate different namespaces to
		// different sets of clusters.
		// When this cluster is added to the list of replicated clusters for this namespace on the origin cluster, the
		// force replication workflow should be triggered to seed the namespace replication queue with all task queue
		// user data entries for the namespace.
		recordTaskQueueUserDataOutcome(
			ctx,
			p.applyOutcomeMetricsHandler,
			attrs,
			taskQueueUserDataMetricsOutcomeNotAdmitted,
		)
		return nil
	default:
		// return the original err
		return err
	}

	request := &matchingservice.ApplyTaskQueueUserDataReplicationEventRequest{
		NamespaceId: attrs.GetNamespaceId(),
		TaskQueue:   attrs.GetTaskQueueName(),
		UserData:    attrs.GetUserData(),
	}
	if observed {
		delivery.stage = "matching_apply_rpc"
		request.ReplicationInfo = common.CloneProto(delivery.info)
	}
	_, err = p.matchingClient.ApplyTaskQueueUserDataReplicationEvent(ctx, request)
	if err == nil {
		recordTaskQueueUserDataOutcome(
			ctx,
			p.applyOutcomeMetricsHandler,
			attrs,
			taskQueueUserDataMetricsOutcomeApplied,
		)
	}
	return err
}

func (p *replicationMessageProcessor) Stop() {
	close(p.done)
}

func (p *replicationMessageProcessor) isStopped() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// isRetryable stops retries once the processor is stopping, so a handoff doesn't wait out the retry policy.
func (p *replicationMessageProcessor) isRetryable(err error) bool {
	return !p.isStopped() && isTransientRetryableError(err)
}

// shouldAbandon reports whether this processor is stopping or another worker now owns the source cluster.
func (p *replicationMessageProcessor) shouldAbandon() bool {
	if p.isStopped() {
		return true
	}
	info, err := p.serviceResolver.Lookup(p.sourceCluster)
	return err != nil || info.Identity() != p.hostInfo.Identity()
}

func getWaitDuration() time.Duration {
	return backoff.Jitter(time.Duration(pollIntervalSecs)*time.Second, pollTimerJitterCoefficient)
}

func isTransientRetryableError(err error) bool {
	var invalidArgument *serviceerror.InvalidArgument
	return !errors.As(err, &invalidArgument)
}
