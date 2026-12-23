package dynamicconfig

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/primitives"
)

const GlobalDefaultNumTaskQueuePartitions = 4

var defaultNumTaskQueuePartitions = []TypedConstrainedValue[int]{
	// The per-ns worker task queue in all namespaces should only have one partition, since
	// we'll only run one worker per task queue.
	{
		Constraints: Constraints{
			TaskQueueName: primitives.PerNSWorkerTaskQueue,
		},
		Value: 1,
	},

	// The system activity worker task queues in the system local namespace should only have
	// one partition, since we'll only run one worker per task queue.
	{
		Constraints: Constraints{
			TaskQueueName: primitives.AddSearchAttributesActivityTQ,
			Namespace:     primitives.SystemLocalNamespace,
		},
		Value: 1,
	},
	{
		Constraints: Constraints{
			TaskQueueName: primitives.DeleteNamespaceActivityTQ,
			Namespace:     primitives.SystemLocalNamespace,
		},
		Value: 1,
	},
	{
		Constraints: Constraints{
			TaskQueueName: primitives.MigrationActivityTQ,
			Namespace:     primitives.SystemLocalNamespace,
		},
		Value: 1,
	},

	// TODO: After we have a solution for ensuring no tasks are lost, add a constraint here for
	// all task queues in SystemLocalNamespace to have one partition.

	// Default for everything else:
	{
		Value: GlobalDefaultNumTaskQueuePartitions,
	},
}

var DefaultPerShardNamespaceRPSMax = GetIntPropertyFnFilteredByNamespace(0)

// params for controlling dynamic rate limiting options
type DynamicRateLimitingParams struct {
	// Enabled toggles whether dynamic rate limiting is enabled.
	Enabled bool
	// RefreshInterval is how often the rate limit and dynamic properties are refreshed. Should
	// be a string duratoin e.g. 10s even if the rate limiter is disabled, this property will
	// still determine how often the dynamic config is reevaluated.
	RefreshInterval time.Duration
	// LatencyThreshold is the maximum average latency in ms before the rate limiter should
	// backoff.
	LatencyThreshold float64
	// ErrorThreshold is the maximum ratio of errors:total_requests before the rate limiter
	// Should backoff. Should be between 0 and 1.
	ErrorThreshold float64
	// RateBackoffStepSize is the amount the rate limit multiplier is reduced when backing off.
	// Should be between 0 and 1
	RateBackoffStepSize float64
	// RateIncreaseStepSize is the amount the rate limit multiplier is increased when the
	// system is healthy and current rate < max rate. Should be between 0 and 1.
	RateIncreaseStepSize float64
	// RateMultiMin is the minimum the rate limit multiplier can be reduced to.
	RateMultiMin float64
	// RateMultiMax is the maximum the rate limit multiplier can be increased to.
	RateMultiMax float64
}

var DefaultDynamicRateLimitingParams = DynamicRateLimitingParams{
	Enabled:              false,
	RefreshInterval:      10 * time.Second,
	LatencyThreshold:     0.0, // will not do backoff based on latency
	ErrorThreshold:       0.0, // will not do backoff based on errors
	RateBackoffStepSize:  0.3,
	RateIncreaseStepSize: 0.1,
	RateMultiMin:         0.8,
	RateMultiMax:         1.0,
}

// TaskThrottleControllerSettings tunes host level pacing for history task retries
// refused by namespace APS, persistence, or remote Nexus caller limits.
// One budget is kept per (cause, namespace), with the destination added for remote
// Nexus caller limits. Its admitted rate moves multiplicatively, down by Beta when
// a control window loses more than LossThreshold and up by IncreaseRatio otherwise.
type TaskThrottleControllerSettings struct {
	// Enabled toggles the controller.
	Enabled bool
	// MinRate is the floor on a budget's admitted rate, in releases per second. Raising it
	// is the lever for shortening recovery after a long incident. Values below one release
	// per second are not honoured, because a budget that low can never earn the releases a
	// decision needs.
	MinRate float64
	// MaxRate is the ceiling on a budget's admitted rate, in releases per second. It also
	// bounds the burst, which is one window's worth of credit.
	MaxRate float64
	// InitialRate is the rate a budget starts at, and returns to when it is reset after
	// going idle.
	InitialRate float64
	// KeyTTL is how long a budget survives untouched before it is evicted, or reset to
	// InitialRate if it is touched again first, so a rate learned during an incident does
	// not outlive it.
	KeyTTL time.Duration
	// Beta is the multiplicative decrease applied after a lossy window. Should be in (0, 1).
	Beta float64
	// IncreaseRatio is the fraction by which the rate grows after a clean window.
	IncreaseRatio float64
	// LossThreshold is the fraction of admitted releases that may be throttled before the
	// rate decreases. It also sizes the evidence gate: a window decides nothing until it has
	// seen 1/LossThreshold releases.
	LossThreshold float64
	// Window is the control window over which loss is evaluated. Keep it at a second or more:
	// a blocked budget looks again every tenth of a window, so a shorter one polls harder, and
	// at zero it polls without pausing at all.
	Window time.Duration
	// MaxKeys caps the budgets tracked by a host. Past the cap the controller fails open.
	MaxKeys int
}

var DefaultTaskThrottleControllerSettings = TaskThrottleControllerSettings{
	Enabled:       false,
	MinRate:       1.0,
	MaxRate:       10000.0,
	InitialRate:   1000.0,
	KeyTTL:        5 * time.Minute,
	Beta:          0.85,
	IncreaseRatio: 0.10,
	LossThreshold: 0.05,
	Window:        time.Second,
	MaxKeys:       1024,
}

// ScheduleInvariantsScannerParams configures the schedule-invariants scanners. The three
// invariant checks are independently toggleable but otherwise share their timing and
// rate-limiting knobs, so they're grouped into a single struct-valued dynamic config.
type ScheduleInvariantsScannerParams struct {
	// OverdueNextActionTimeEnabled enables flagging schedules whose TemporalScheduleNextActionTime
	// lies further in the past than OverdueNextActionTimeTolerance.
	OverdueNextActionTimeEnabled bool
	// StuckOpenEnabled enables flagging schedules that appear stuck open long after their CloseTime.
	StuckOpenEnabled bool
	// UnknownStateEnabled enables flagging running, unpaused schedules with no
	// TemporalScheduleNextActionTime. Ship disabled until TemporalScheduleNextActionTime is known
	// to be backfilled on legacy schedules.
	UnknownStateEnabled bool
	// OverdueNextActionTimeTolerance is how far in the past TemporalScheduleNextActionTime must be
	// before the schedule is flagged.
	OverdueNextActionTimeTolerance time.Duration
	// OverdueNextActionTimeMaxChecksPerNamespace bounds how many overdue schedules the
	// overdue scanner will DescribeSchedule per namespace per scan pass. Schedules beyond
	// the cap are left unchecked for that pass, so a large backlog can't hammer the frontend.
	OverdueNextActionTimeMaxChecksPerNamespace int
	// VisibilityRPS rate-limits visibility calls from the schedule-invariants scanner.
	VisibilityRPS float64
	// ScanInterval is how often each schedule-invariants scanner activity kicks off a fresh scan pass.
	ScanInterval time.Duration
	// StuckOpenIdleTimeBufferMultiplier multiplies the configured schedule IdleTime to set how far
	// past a schedule's idle-close deadline it must be before the stuck-open scanner flags it.
	StuckOpenIdleTimeBufferMultiplier int
}

var DefaultScheduleInvariantsScannerParams = ScheduleInvariantsScannerParams{
	OverdueNextActionTimeEnabled:               false,
	StuckOpenEnabled:                           false,
	UnknownStateEnabled:                        false,
	OverdueNextActionTimeTolerance:             10 * time.Minute,
	OverdueNextActionTimeMaxChecksPerNamespace: 100,
	VisibilityRPS:                              1.0,
	ScanInterval:                               15 * time.Minute,
	StuckOpenIdleTimeBufferMultiplier:          2,
}

type CircuitBreakerSettings struct {
	// MaxRequests: Maximum number of requests allowed to pass through when
	// it is in half-open state (default 1).
	MaxRequests int
	// Interval: Cyclic period in closed state to clear the internal counts;
	// if interval is 0, then it never clears the internal counts (default 0).
	Interval time.Duration
	// Timeout: Period of open state before changing to half-open state (default 60s).`
	Timeout time.Duration
}

type CacheBackgroundEvictSettings struct {
	// Enabled controls whether background purging of expired entries is active. To enable,
	// this must be set to true at process start, but can be dynamically set to false to
	// stop scanning entries.
	Enabled bool
	// LoopInterval is the frequency that a background goroutine scans for expired entries.
	LoopInterval time.Duration
	// MaxEntryPerCall is the max number of entries that are scanned while the cache is locked.
	MaxEntryPerCall int
}

var DefaultHistoryCacheBackgroundEvictSettings = CacheBackgroundEvictSettings{
	Enabled:         false,
	LoopInterval:    1 * time.Minute,
	MaxEntryPerCall: 1024,
}

type PartitionScaleAllowedDrift struct {
	// Delta and Ratio controls how far off client counts can be before we reject an RPC.
	// If the client count is within the delta, it's allowed. Also, if the ratio of
	// client's count / current count is within [1/ratio, ratio], then it's allowed.
	// To always allow: set Delta to a very high number and Ratio to 1.0.
	// To never allow except on exact match: set Delta to 0 and Ratio to 1.0.
	// Allowing more means fewer retries, allowing less means more accurate load balancing.
	Delta int32
	Ratio float32
}

type PartitionScaleManagerSettings struct {
	// Enabled controls whether partition scaler decisions are put into effect. If Enabled is
	// false (default), then the scaler acts in "shadow mode", where the scaler is consulted
	// but the result is only logged and emitted as metrics.
	Enabled bool
	// MaxRate limits target change frequency.
	MaxRate float32
	// ShrinkRatio is how much smaller write partitions is allowed to be than read partitions
	// at any time. E.g. if ShrinkRatio is 0.1 and read partitions is 40, then write partitions
	// may not be lower than 36, until read partitions falls lower.
	ShrinkRatio float32
	// ShrinkDelta is how much smaller write partitions is allowed to be than read partitions,
	// by absolute count. E.g. if ShrinkDelta is 2 and read partitions is 24, then write
	// partitions may not be lower than 22.
	ShrinkDelta int32
	// BatchSize is the size of a batch to send to the partition scaler. (Needs task queue
	// reload.)
	BatchSize int32
	// BackgroundInterval is the interval for background work:
	// - send signals to the scaler even if not a full batch of tasks has been received yet
	// - check drained partition state
	BackgroundInterval time.Duration
	// DrainBufferTime is how long to wait until after scaling down before we can consider
	// draining queues. It's needed because there's a tiny window where tasks may be written
	// after a scale down, since draining state is only checked at the start of an RPC. This
	// should be set to the maximum time of an AddTask call that may write to a backlog. Note
	// that query/nexus tasks will be processed without interruption even after scale down.
	DrainBufferTime time.Duration
	// ShadowModeLogInterval controls how often shadow decisions are logged (in shadow mode
	// only). If this is <= 0, or if the partition scaler returns 0 (disabled), shadow mode
	// doesn't log anything or emit gauge metrics.
	ShadowModeLogInterval time.Duration
}

type SimplePartitionScalerSettings struct {
	// If Enabled is false, scaler will remove dynamic scale state and fall back to dynamic
	// config. If Enabled is true but Ups and Downs are empty, dynamic scale state will be
	// preserved and used as-is without changes.
	Enabled bool

	// If non-zero, Fixed will be used as the scaling decision (overrides everything else).
	Fixed int32

	// Ups and Downs control scaling based on add rate: The TargetRate measured over the
	// Interval is used to calculate a target number of partitions. Ups may move the actual
	// partition target higher, Downs may move it lower. Ups take priority.
	//
	// Note the TargetRate for Downs should be lower than for Ups to leave a deadband in the
	// middle for hysteresis (avoid changing when the rate fluctuates above and below a
	// threshold).
	Downs []SimplePartitionScalerThreshold
	Ups   []SimplePartitionScalerThreshold

	// Backlog-based scaling: If these are > 0, then we'll a new partition for each partition
	// whose backlog count grows above BacklogBase and has not shrunk below BacklogReset (for
	// hysteresis).
	BacklogReset int32
	BacklogBase  int32

	// BacklogCap adjusts task distribution with the above two settings: If > 0, then tasks
	// are distributed based on the gap between the current backlog and BacklogCap,
	// effectively making it a soft cap on backlog count. If 0, uniform distribution is used.
	// When in use, they should be set so that Reset < Base < Cap.
	BacklogCap int32

	// Overall bounds (0 means don't enforce).
	Min int32
	Max int32

	// These settings derive Fixed/Min/Max from the MatchingNumTaskqueueWritePartitions config
	// (unmanaged scaling), to aid in the transition to managed scaling. If non-zero, the
	// bound is set to the corresponding multiple (rounded to the nearest integer, but at least
	// one) of the legacy write partition count.
	//
	// FixedAsMultipleOfLegacy is only used if Fixed is zero (an explicit Fixed wins).
	//
	// {Min,Max}AsMultipleOfLegacy apply _in addition_ to a non-zero Min/Max, i.e. the more
	// restrictive of the two is used. E.g. setting MaxAsMultipleOfLegacy to 1.0 ensures the
	// scaler never exceeds the current static partition count, which makes disabling/rollback
	// safe.
	FixedAsMultipleOfLegacy float32
	MinAsMultipleOfLegacy   float32
	MaxAsMultipleOfLegacy   float32
}

type SimplePartitionScalerThreshold struct {
	Window     time.Duration // window to measure add rate over
	TargetRate int           // target tasks/second per partition
}

type LatencyHealthCheckSettings struct {
	// Percentile is a number from 0.00 to 1.00 which represents how far into the distribution we should look, eg 0.99 is p99.
	Percentile float64

	// Threshold is the amount of time this percentiles reading must exceed to trigger an unhealthy response (if enforced).
	Threshold time.Duration

	// Enforced allows this health check to return unhealthy responses, when false this health check will always report healthy.
	Enforced bool
}

type LatencyHealthChecksPerPercentile struct {
	// PercentileSettings stores settings for the health check of each percentile.
	PercentileSettings []LatencyHealthCheckSettings
}

// ReplicationLaneStreamSelectionSettings selects the replication streams that run the lane stream
// implementation. Streams that match no rule use the legacy implementation.
type ReplicationLaneStreamSelectionSettings struct {
	// Sender rules apply to streams this cluster sends to remote clusters.
	Sender []ReplicationLaneStreamSelectionRule
	// Receiver rules apply to streams this cluster receives from remote clusters.
	Receiver []ReplicationLaneStreamSelectionRule
}

// ReplicationLaneStreamSelectionRule selects the implementation for streams with one remote
// cluster on a subset of local shards.
type ReplicationLaneStreamSelectionRule struct {
	// RemoteCluster is the name of the remote cluster.
	RemoteCluster string
	// Implementation is "legacy" or "lane".
	Implementation string
	// ShardIDs lists the local shards the rule applies to. Set either ShardIDs or ShardPercent.
	ShardIDs []int32
	// ShardPercent applies the rule to this percentage of local shards, from 1 to 100,
	// rounded up to a whole shard. It selects the lowest shard IDs; increasing it only adds shards.
	ShardPercent int
	// DecodeError is set by the setting's converter when the rule cannot be decoded, for example
	// when ShardPercent is quoted. The converter then keeps only RemoteCluster, so the rule is
	// invalid for that remote cluster alone. It is not meant to be set in dynamic config.
	DecodeError error `mapstructure:"-"`
}

// convertReplicationLaneStreamSelectionSettings decodes each rule on its own. With
// ConvertStructure, one rule that fails to decode would make the whole value fall back to the
// default and select legacy for every remote cluster. Here the rule keeps its RemoteCluster and
// gets a DecodeError instead.
func convertReplicationLaneStreamSelectionSettings(v any) (ReplicationLaneStreamSelectionSettings, error) {
	if settings, ok := v.(ReplicationLaneStreamSelectionSettings); ok {
		return settings, nil
	}
	raw, err := ConvertStructure(struct{ Sender, Receiver any }{})(v)
	if err != nil {
		return ReplicationLaneStreamSelectionSettings{}, err
	}
	return ReplicationLaneStreamSelectionSettings{
		Sender:   convertEachElement(raw.Sender, invalidLaneStreamSelectionRule),
		Receiver: convertEachElement(raw.Receiver, invalidLaneStreamSelectionRule),
	}, nil
}

func invalidLaneStreamSelectionRule(raw any, err error) ReplicationLaneStreamSelectionRule {
	return ReplicationLaneStreamSelectionRule{RemoteCluster: decodedRemoteCluster(raw), DecodeError: err}
}

// convertEachElement decodes a list one element at a time. An element that fails to decode is
// replaced by invalid(raw, err). A value that is not a list becomes a single invalid element.
func convertEachElement[T any](v any, invalid func(raw any, err error) T) []T {
	if typed, ok := v.([]T); ok {
		return typed
	}
	list, err := ConvertStructure[[]any](nil)(v)
	if err != nil {
		return []T{invalid(v, fmt.Errorf("not a list: %w", err))}
	}
	var zero T
	var elements []T
	for _, raw := range list {
		element, err := ConvertStructure(zero)(raw)
		if err != nil {
			element = invalid(raw, err)
		}
		elements = append(elements, element)
	}
	return elements
}

// decodedRemoteCluster returns the RemoteCluster of a value that failed to decode, or "" if its
// RemoteCluster is missing or does not decode either.
func decodedRemoteCluster(raw any) string {
	named, err := ConvertStructure(struct{ RemoteCluster string }{})(raw)
	if err != nil {
		return ""
	}
	return named.RemoteCluster
}

// ReplicationLaneIsolationEntry moves one namespace's HIGH priority replication traffic to one
// remote cluster onto its own lane.
type ReplicationLaneIsolationEntry struct {
	// RemoteCluster is the name of the remote cluster.
	RemoteCluster string
	// NamespaceID is the ID of the namespace to isolate.
	NamespaceID string
	// TasksPerSecond limits the lane's send rate on each source shard. It must be positive.
	TasksPerSecond float64
	// DecodeError is set by the setting's converter when the entry cannot be decoded, for example
	// when TasksPerSecond is quoted. The converter then keeps only RemoteCluster, so the entry is
	// invalid for that remote cluster alone. It is not meant to be set in dynamic config.
	DecodeError error `mapstructure:"-"`
}

// convertReplicationLaneIsolationEntries decodes each entry on its own, so an entry that fails to
// decode is invalid only for its RemoteCluster, as in convertReplicationLaneStreamSelectionSettings.
func convertReplicationLaneIsolationEntries(v any) ([]ReplicationLaneIsolationEntry, error) {
	return convertEachElement(v, func(raw any, err error) ReplicationLaneIsolationEntry {
		return ReplicationLaneIsolationEntry{RemoteCluster: decodedRemoteCluster(raw), DecodeError: err}
	}), nil
}

const (
	HistoryReplicationRateLimiterScopeAll                  = "all"
	HistoryReplicationRateLimiterScopeOpenForceReplication = "openForceReplication"
)

type HistoryReplicationRateLimiterSettings struct {
	Enabled bool
	Scope   string
}

func convertHistoryReplicationRateLimiterSettings(v any) (HistoryReplicationRateLimiterSettings, error) {
	if enabled, err := convertBool(v); err == nil {
		return HistoryReplicationRateLimiterSettings{Enabled: enabled, Scope: HistoryReplicationRateLimiterScopeAll}, nil
	}
	settings, err := ConvertStructure(HistoryReplicationRateLimiterSettings{})(v)
	if err != nil {
		return HistoryReplicationRateLimiterSettings{}, err
	}
	switch settings.Scope {
	case HistoryReplicationRateLimiterScopeAll, HistoryReplicationRateLimiterScopeOpenForceReplication:
		return settings, nil
	default:
		return HistoryReplicationRateLimiterSettings{}, fmt.Errorf("unknown history replication rate limiter scope: %q", settings.Scope)
	}
}

// PeerHealthCheckSettings configures the frontend peer health checker.
// Probe timeouts and routing errors count as failures. Any reply means the host is reachable.
type PeerHealthCheckSettings struct {
	Interval         time.Duration // time between rounds
	ProbeTimeout     time.Duration // timeout for an individual probe after it acquires a slot
	SamplePercentage float64       // fraction of each role's hosts probed per round, in (0, 1]
	FailureThreshold float64       // share of a role's probes that must time out or encounter routing errors for the role to fail, in (0, 1]
	MinFailedHosts   int           // minimum failed probes for a role to fail. Sample at least one more host when available
}

// DefaultPeerHealthCheckSettings is the default for frontend.peerHealthCheckSettings. The checker also falls back to it for out-of-range values.
var DefaultPeerHealthCheckSettings = PeerHealthCheckSettings{
	Interval:         30 * time.Second,
	ProbeTimeout:     5 * time.Second,
	SamplePercentage: 0.5,
	FailureThreshold: 0.5,
	MinFailedHosts:   2,
}

// TaskDLQErrorRule matches a history task processing error when its required ErrorPattern and all configured filters
// match. Namespaces, TaskTypes, MinAttempts, and MinDelay are optional filters. ExpiryTime sets an optional cutoff.
type TaskDLQErrorRule struct {
	ErrorPattern string              // Required nonblank, valid Go regexp, e.g. `.*` or `^(Workflow is busy\.|element iolock timeout)$`.
	Namespaces   []string            // Namespace names to match, e.g. "payments-prod". Empty matches any namespace.
	TaskTypes    []enumsspb.TaskType // Configure protobuf enum names, e.g. ["TASK_TYPE_TRANSFER_WORKFLOW_TASK"]. Empty matches any task type.

	MinAttempts int           // Minimum failed attempt number, e.g. 100. Zero means no minimum. The in-memory count resets on restart, task reload, or namespace failover.
	MinDelay    time.Duration // Minimum time since the task became eligible to run, e.g. 2h. Zero means no minimum.

	ExpiryTime time.Time // Exclusive cutoff, e.g. "2027-01-15T20:00:00Z". Omit it or set it to numeric 0 for no expiry.

	errorPatternRegexp *regexp.Regexp
	compileErr         error
}

// Validate checks the required error pattern and the optional matching filters.
func (r TaskDLQErrorRule) Validate() error {
	if r.compileErr != nil {
		return r.compileErr
	}
	if r.errorPatternRegexp == nil {
		if _, err := compileDLQErrorPattern(r.ErrorPattern); err != nil {
			return err
		}
	}
	if r.MinAttempts < 0 {
		return errors.New("MinAttempts must not be negative")
	}
	if r.MinDelay < 0 {
		return errors.New("MinDelay must not be negative")
	}
	for _, taskType := range r.TaskTypes {
		if _, ok := enumsspb.TaskType_name[int32(taskType)]; !ok {
			return fmt.Errorf("unknown TaskTypes value %d", taskType)
		}
	}
	return nil
}

func compileDLQErrorPattern(pattern string) (*regexp.Regexp, error) {
	if strings.TrimSpace(pattern) == "" {
		return nil, errors.New("ErrorPattern is required")
	}
	compiled, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid ErrorPattern: %w", err)
	}
	return compiled, nil
}

// ValidateTaskDLQErrorRules reports the first corrupt rule. History ignores all rules when any is corrupt.
// DLQErrorRuleMatcher calls it only when the rules change, not when handling a task error.
func ValidateTaskDLQErrorRules(rules []TaskDLQErrorRule) error {
	for i, rule := range rules {
		if err := rule.Validate(); err != nil {
			return fmt.Errorf("rule %d: %w", i, err)
		}
	}
	return nil
}

// ErrorPatternRegexp returns the compiled ErrorPattern, or nil if ErrorPattern is invalid.
// DLQErrorRuleMatcher calls it only when the rules change, not when handling a task error.
func (r TaskDLQErrorRule) ErrorPatternRegexp() *regexp.Regexp {
	if r.errorPatternRegexp != nil {
		return r.errorPatternRegexp
	}
	// A rule not decoded by ConvertTaskDLQErrorRules can pass Validate without a compiled pattern.
	compiled, _ := compileDLQErrorPattern(r.ErrorPattern)
	return compiled
}
