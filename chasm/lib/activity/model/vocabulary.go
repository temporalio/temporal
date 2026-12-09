// Package model is an implementation-independent vocabulary for specifying a sequence of events (a
// 'trace') in the lifetime of an activity. Drivers exist that can realize these events for both
// Standalone Activity and Workflow Activity.
package model

import "fmt"

type Status int

const (
	Unspecified Status = iota
	Scheduled
	Started
	Completed
	Failed
	CancelRequested
	Canceled
	Terminated
	TimedOut
	PauseRequested
	Paused
	ResetRequested
)

// Dispatchability says whether a SCHEDULED attempt's next dispatch is available now, or still delayed
// by a start_delay or retry backoff.
type Dispatchability int

const (
	Dispatchable Dispatchability = iota // pollable now
	StartDelayPending
	BackoffPending
)

// AbstractState is the projection of observable internal state that the model predicts.
type AbstractState struct {
	Status             Status
	AttemptCount       int32
	HandoffAttempt     int32 // Starts at one when handoff options are present.
	AwaitingCompletion bool  // Handoff was recorded and the activity awaits completion.
	// Tracks whether the carried start-to-close clock has started when handoff options are present.
	HandoffStartToCloseStarted bool
	Dispatchability            Dispatchability
	ResetKeepPaused            bool // a deferred reset carries the pause through to the attempt it starts
}

// Config is what the model needs to know about an activity's configuration: which options are set,
// and what their durations imply regarding retries.
type Config struct {
	// InitialAttemptStarted means the first attempt was delivered eagerly and is already running.
	InitialAttemptStarted       bool
	HasScheduleToClose          bool
	HasScheduleToStart          bool
	HasHeartbeat                bool
	HasStartDelay               bool
	HandoffOptions              bool // Fixed for a trace; option updates are not modeled.
	HasStartToClose             bool // Used by opted-in activities; legacy traces always configure start-to-close.
	HasStartToHandoff           bool
	HasHandoffToClose           bool
	HasHandoffHeartbeat         bool
	HandoffMaxAttempts          int32 // 0 = unlimited
	HandoffNonRetryableTimeouts []EventType
	MaxAttempts                 int32 // 0 = unlimited

	// NonRetryableTimeouts are the timeout elapses whose failure the retry policy refuses to retry,
	// so that the timeout closes the activity instead of scheduling another attempt.
	NonRetryableTimeouts []EventType

	// RetryOutlivesScheduleToClose says an activity-policy retry backoff would reach or exceed
	// the schedule-to-close deadline, closing the activity rather than retrying.
	//
	// We model this as a fixed value throughout the whole activity. This means that the model
	// predictions may be incorrect because in reality, the server decides per retry, based on the
	// actual attempt duration, together with the current values of any NextRetryDelay sent by the
	// worker, and the backoff interval computed from the retry policy (BackoffCoefficient and
	// MaxRetryInterval).
	RetryOutlivesScheduleToClose bool

	// HandoffRetryOutlivesScheduleToClose says a handoff retry's backoff would reach or exceed
	// the schedule-to-close deadline, closing the activity rather than retrying.
	HandoffRetryOutlivesScheduleToClose bool
}

// EventType enumerates the events a driver can realize.
type EventType int

const (
	// RPC events
	PollType EventType = iota
	HeartbeatType
	HandoffType
	RespondCompletedType
	RespondCompletedByIDType
	RespondFailedType
	RespondFailedByIDType
	RespondCanceledType
	RequestCancelType
	TerminateType
	PauseType
	UnpauseType
	ResetType
	UpdateOptionsType

	// Timer events

	// Timeout task timers elapsing (a timer may or may not have actually fired)
	ScheduleToStartElapsesType
	ScheduleToCloseElapsesType
	StartToCloseElapsesType
	HeartbeatElapsesType
	StartToHandoffElapsesType
	HandoffToCloseElapsesType

	// Dispatch-delay timers elapsing. On elapse the delayed dispatch becomes available.
	StartDelayElapsesType
	BackoffElapsesType
)

// Event carries the variant flags that affect the outcome.
type Event struct {
	Type EventType

	KeepPaused          bool     // Reset: a paused activity stays paused across the reset.
	ResetHeartbeat      bool     // Reset: discard the persisted heartbeat checkpoint instead of carrying it into the new attempt.
	HasHeartbeatDetails bool     // Failure response: attach last_heartbeat_details, to be stored as the activity's heartbeat progress.
	Failure             *Failure // RespondFailed: the failure to send, or nil to respond with no failure at all (as a worker may). A nil failure is retryable.
}

// Failure specifies the failure a RespondFailed event sends.
type Failure struct {
	Type         FailureType
	NonRetryable bool // sets the non-retryable flag that only application and server failures carry.
	LargeMessage bool // sends a failure message exceeding activityFailureSizeLimit
}

// FailureType is the type of failure reported by a RespondFailed RPC. (For
// RespondActivityTaskFailed this can only be ApplicationFailureType; the others can be sent by
// RespondActivityTaskFailedById only).
type FailureType int

const (
	ApplicationFailureType FailureType = iota
	ServerFailureType
	StartToCloseTimeoutFailureType
	HeartbeatTimeoutFailureType
	ScheduleToStartTimeoutFailureType
	ScheduleToCloseTimeoutFailureType
	UnknownFailureType
	StartToHandoffTimeoutFailureType
	HandoffToCloseTimeoutFailureType
)

// Canonical Event values for the variants frequently used in traces
var (
	Poll                   = Event{Type: PollType}
	Heartbeat              = Event{Type: HeartbeatType}
	Handoff                = Event{Type: HandoffType}
	Complete               = Event{Type: RespondCompletedType}
	CompleteByID           = Event{Type: RespondCompletedByIDType}
	FailRetryably          = Event{Type: RespondFailedType, Failure: &Failure{}}
	FailNonRetryably       = Event{Type: RespondFailedType, Failure: &Failure{NonRetryable: true}}
	RespondCanceled        = Event{Type: RespondCanceledType}
	RequestCancel          = Event{Type: RequestCancelType}
	Terminate              = Event{Type: TerminateType}
	Pause                  = Event{Type: PauseType}
	ResetKeepPaused        = Event{Type: ResetType, KeepPaused: true}
	Unpause                = Event{Type: UnpauseType}
	Reset                  = Event{Type: ResetType}
	ResetClearingHeartbeat = Event{Type: ResetType, ResetHeartbeat: true}
	UpdateOptions          = Event{Type: UpdateOptionsType}
	StartToCloseElapses    = Event{Type: StartToCloseElapsesType}
	ScheduleToCloseElapses = Event{Type: ScheduleToCloseElapsesType}
	ScheduleToStartElapses = Event{Type: ScheduleToStartElapsesType}
	StartToHandoffElapses  = Event{Type: StartToHandoffElapsesType}
	HandoffToCloseElapses  = Event{Type: HandoffToCloseElapsesType}
	HeartbeatElapses       = Event{Type: HeartbeatElapsesType}
	StartDelayElapses      = Event{Type: StartDelayElapsesType}
	BackoffElapses         = Event{Type: BackoffElapsesType}
)

// ErrorKind is the user facing error the model expects for a call.
type ErrorKind int

const (
	NoError ErrorKind = iota
	FailedPrecondition
	NotFound
	InvalidArgument
)

func (k ErrorKind) String() string {
	switch k {
	case NoError:
		return "NoError"
	case FailedPrecondition:
		return "FailedPrecondition"
	case NotFound:
		return "NotFound"
	case InvalidArgument:
		return "InvalidArgument"
	default:
		return fmt.Sprintf("ErrorKind(%d)", int(k))
	}
}

// Terminal reports whether the activity has reached a terminal state.
func (s Status) Terminal() bool {
	switch s {
	case Completed, Failed, Canceled, Terminated, TimedOut:
		return true
	default:
		return false
	}
}

func (d Dispatchability) String() string {
	switch d {
	case Dispatchable:
		return "Dispatchable"
	case StartDelayPending:
		return "StartDelayPending"
	case BackoffPending:
		return "BackoffPending"
	default:
		return "Dispatchability(?)"
	}
}

func (s Status) String() string {
	switch s {
	case Unspecified:
		return "Unspecified"
	case Scheduled:
		return "Scheduled"
	case Started:
		return "Started"
	case CancelRequested:
		return "CancelRequested"
	case Completed:
		return "Completed"
	case Failed:
		return "Failed"
	case Canceled:
		return "Canceled"
	case Terminated:
		return "Terminated"
	case TimedOut:
		return "TimedOut"
	case Paused:
		return "Paused"
	case PauseRequested:
		return "PauseRequested"
	case ResetRequested:
		return "ResetRequested"
	default:
		return "Status(?)"
	}
}

// String is a label for an event type.
func (t EventType) String() string {
	switch t {
	case PollType:
		return "Poll"
	case HeartbeatType:
		return "Heartbeat"
	case RespondCompletedType:
		return "RespondCompleted"
	case RespondCompletedByIDType:
		return "RespondCompletedByID"
	case RespondFailedType:
		return "RespondFailed"
	case RespondFailedByIDType:
		return "RespondFailedByID"
	case RespondCanceledType:
		return "RespondCanceled"
	case RequestCancelType:
		return "RequestCancel"
	case TerminateType:
		return "Terminate"
	case PauseType:
		return "Pause"
	case UnpauseType:
		return "Unpause"
	case ResetType:
		return "Reset"
	case UpdateOptionsType:
		return "UpdateOptions"
	case ScheduleToStartElapsesType:
		return "ScheduleToStartElapses"
	case ScheduleToCloseElapsesType:
		return "ScheduleToCloseElapses"
	case StartToCloseElapsesType:
		return "StartToCloseElapses"
	case HeartbeatElapsesType:
		return "HeartbeatElapses"
	case StartDelayElapsesType:
		return "StartDelayElapses"
	case BackoffElapsesType:
		return "BackoffElapses"
	case HandoffType:
		return "Handoff"
	case StartToHandoffElapsesType:
		return "StartToHandoffElapses"
	case HandoffToCloseElapsesType:
		return "HandoffToCloseElapses"
	default:
		return fmt.Sprintf("EventType(%d)", int(t))
	}
}

// String is a label for an event; it includes flags that affect its outcome.
func (e Event) String() string {
	switch e.Type {
	case RespondFailedType, RespondFailedByIDType:
		if e.Failure == nil {
			return fmt.Sprintf("%s[failureOmitted,heartbeatDetails=%v]", e.Type.String(), e.HasHeartbeatDetails)
		}
		if e.Failure.Type == ApplicationFailureType || e.Failure.Type == ServerFailureType {
			return fmt.Sprintf("%s[nonRetryable=%v,heartbeatDetails=%v,failureType=%d]", e.Type.String(), e.Failure.NonRetryable, e.HasHeartbeatDetails, e.Failure.Type)
		}
		return fmt.Sprintf("%s[heartbeatDetails=%v,failureType=%d]", e.Type.String(), e.HasHeartbeatDetails, e.Failure.Type)
	case ResetType:
		return fmt.Sprintf("%s[keepPaused=%v,resetHeartbeat=%v]", e.Type.String(), e.KeepPaused, e.ResetHeartbeat)
	default:
		return e.Type.String()
	}
}
