# Testing

This document describes the project's testing setup, utilities and best practices.

## Setup

### Build tags
- `test_dep`: This Go build tag enables the test hooks implementation. Only very few tests require it; they will fail if not enabled.
- `TEMPORAL_DEBUG`: Extends functional test timeouts to allow sufficient time for debugging sessions.

### Environment variables
- `CGO_ENABLED`: Set to `0` to disable CGO, which can significantly speed up compilation time.
- `TEMPORAL_TEST_LOG_FORMAT`: Controls the console output format for test logs. Available options: `json` or `console` (default)
- `TEMPORAL_TEST_LOG_LEVEL`: Sets the minimum verbosity level written to console output. Available levels: `debug` (default), `info`, `warn`, `error`, `fatal`
- `TEMPORAL_TEST_LOG_FILE`: Path to a file that receives a separate copy of test logs. When unset (default), file logging is disabled. Useful in CI to route debug-level logs to a downloadable artifact without flooding the job log.
- `TEMPORAL_TEST_LOG_FILE_FORMAT`: Output format for the log file. Available options: `json` (default) or `console`
- `TEMPORAL_TEST_LOG_FILE_LEVEL`: Minimum verbosity level written to the log file. Available levels: `debug` (default), `info`, `warn`, `error`, `fatal`
- `TEMPORAL_TEST_OTEL_OUTPUT`: Enables OpenTelemetry (OTEL) trace output for failed tests to the provided file path.
- `TEMPORAL_TEST_SHARED_CLUSTERS`: Number of shared clusters in the pool. Each can be used by multiple tests simultaneously.
- `TEMPORAL_TEST_DEDICATED_CLUSTERS`: Number of dedicated clusters in the pool. Each can be used by one test only at a time.
- `TEMPORAL_TEST_TIMEOUT`: Sets the duration timeout per test (e.g., `90s` for 90 seconds). This can be overridden per-test using `testcore.WithTimeout()`.
- `TEMPORAL_TEST_DATA_ENCODING`: Controls the encoding used for persistence DataBlobs. Available options: `proto3` (default) or `json`.

### Debugging via IDE

#### GoLand

For general instructions, see [GoLand Debugging](https://www.jetbrains.com/help/go/debugging-code.html).
To pass in the required build tags, add them to the "Go tool arguments" field in the Run/Debug configuration:

```
-tags disable_grpc_modules,test_dep
```

## Best Practices

### Use `require` instead of `assert`

Always use `require.X` (and `protorequire.X`) instead of `assert.X` (and `protoassert.X`).
`assert` records a failure but lets the test continue, which often leads to confusing
cascading errors.

### Polling with await.Require

For polling/retry loops in tests, use `await.Require`
from `common/testing/await` instead of testify's `EventuallyWithT`.
Use `await.Messagef` to include a formatted message on timeout.

Use `t.Context()` inside the callback for a context derived from the parent
context and canceled when the parent context is canceled or the await timeout
expires.

```go
await.Require(ctx, t, func(t *await.T) {
    resp, err := client.GetStatus(t.Context())
    require.NoError(t, err)
    require.Equal(t, "ready", resp.Status)
}, await.Timeout(5*time.Second), await.PollFixed(200*time.Millisecond), await.Messagef("waiting for client %s", clientID))
```

Use `RequireTrue` instead of testify's `Eventually` for simple local bool-returning predicates.

```go
await.RequireTrue(t, func() bool {
    return cache.Ready()
}, await.Timeout(5*time.Second))
```

`RequireTrue` is the wrong tool when dealing with errors or assertions; use `Require` instead.

### Blocking on channels

Use `await.Rcv` and `await.Snd` for blocking channel operations.
They fail the test if its context ends or the channel closes.

```go
headers := await.Rcv(t, requestHeaders)
await.Snd(t, responses, response)
```

Keep an explicit `select` when testing non-blocking behavior or waiting on multiple channels.

### Parallelization

All tests (and subtests!) should use `t.Parallel()` to be run concurrently;
unless there is a reason not to.

`make parallelize-tests` can be used to automatically add `t.Parallel()`.
Use `//parallelize:ignore` to opt your test out of it.

## Test helpers

Test helpers can be found in the [common/testing](../../common/testing) package.

### parallelsuite package

Use `parallelsuite.Suite` to ensure your test suite is fast and safe: it runs all test methods and sub-tests in parallel by default;
and provides assertion helpers and safety mechanisms.

It replaces all use of `testify`'s `Suite`.

#### Context shorthand

```go
ctx := s.Context()
```

`s.Context()` returns the subtest-scoped context - equivalent to `testcontext.New(s.T())`.

#### Await shorthand

```go
s.Await(func(s *MySuite) {
    resp, err := client.GetStatus(s.Context())
    s.NoError(err)
    s.Equal("ready", resp.Status)
}, await.Timeout(5*time.Second))
```

Inside an `s.Await` callback, `s.Context()` is capped to that await's timeout.

### testvars package

Instead of creating identifiers like task queue name, namespace or worker identity by hand,
use the `testvars` package.

Example:

```go
func TestFoo(t *testing.T) {
    tv := testvars.New(t)

    req := &workflowservice.SignalWithStartWorkflowExecutionRequest{
        RequestId:    tv.Any().String(),
        Namespace:    tv.NamespaceName().String(),
        WorkflowId:   tv.WorkflowID(),
        WorkflowType: tv.WorkflowType(),
        TaskQueue:    tv.TaskQueue(),
        SignalName:   tv.SignalName(),
    }
}
```
Later you can assert on the generated values. `testvars` guarantees to provide the same value every time you call the same method. 

```go
require.Equal(t, tv.WorkflowID(), startedWorkflow.WorkflowId)
```

If you need more than one value for the same entity in one test, you can use `WithEntityNumber()` method to
get a new instance of `testvars` with a different value.

```go
func TestFoo(t *testing.T) {

    tv := testvars.New(t)
    tv1 := tv.WithUpdateIDNumber(1)
    tv2 := tv.WithUpdateIDNumber(2)

    req1 := &workflowservice.UpdateWorkflowExecutionRequest{
        Namespace:         tv1.NamespaceName().String(),
        WorkflowExecution: tv1.WorkflowExecution(),
        Request: &updatepb.Request{
            Meta: &updatepb.Meta{UpdateId: tv1.UpdateID()},
            Input: &updatepb.Input{
                Name: tv1.HandlerName(),
                Args: payloads.EncodeString("args-value-of-" + tv1.UpdateID()),
            },
        },
    }

	req2 := &workflowservice.UpdateWorkflowExecutionRequest{
        Namespace:         tv2.NamespaceName().String(),
        WorkflowExecution: tv2.WorkflowExecution(),
        Request: &updatepb.Request{
            Meta: &updatepb.Meta{UpdateId: tv2.UpdateID()},
            Input: &updatepb.Input{
                Name: tv2.HandlerName(),
                Args: payloads.EncodeString("args-value-of-" + tv2.UpdateID()),
            },
        },
    }
}
```

If you don't care about specific value, you can use `Any()` method to generate a random value.
It indicates that value doesn't matter for this test and will never be asserted on (but required for API, for example).

### testcontext package

There's no need to create your own `context.Context` via `context.WithTimeout`; use `testcontext.New(t)` instead. It returns a test-scoped `context.Context`, memoized per `*testing.T` and canceled on test end or timeout.

### taskpoller package

For end-to-end testing, consider using `taskpoller.TaskPoller` to handle workflow tasks. This is
useful when you need full control over the worker behavior in a way that the SDK cannot provide;
or if there's no SDK support for that API available yet.

You'll find a fully initialized task poller in any functional test suite, look for `s.TaskPoller`.

_NOTE: The previous `testcore.TaskPoller` has been deprecated and should not be used in new code._

### Fault injection

Failpoints inject faults at named places in the server. Test clusters supply the registry that holds
them, and a server enables its own with the static `failpoints.enabled` setting.

`env.InjectFailpoint` registers a failpoint in the test's namespace and removes it at cleanup.
The test fails if the failpoint never fires unless you pass `failpointtest.MayNotFire()`.
Use `testcore.OnEndpoint` to select a full gRPC method or an HTTP method and escaped path.

Set a process's rules with the `testing.failpointRules` dynamic config setting. Rules are read
at startup and reloaded when the dynamic config client sends a change notification. With a client
that cannot notify, changes take effect at the next restart. Invalid updates preserve the previous
rules. Remote `ApplyRules` returns `FailedPrecondition` while dynamic config owns a nonempty set.

#### Control a deployed test server

Build the server with the `test_dep` tag and enable the registry with `failpoints.enabled: true`
or `temporal.WithFailpointRegistry` when embedding the server. Use `common/testing/failpointclient`
to connect directly to the gRPC listener of the service instance whose registry you want to control.
Frontend, Internal Frontend, History, and Matching expose the control service. Instances in the same
process share a registry. Each process in a multi-process deployment has its own registry.

Use the target listener's TLS settings and authorization credentials. Failpoint RPCs are cluster-admin
operations and bypass RPC fault injection so clients can release holds and clear rules.

The control service trusts whoever can reach the listener. History, Matching, and Internal Frontend
authorize it with the internal claim mapper, which grants admin to every caller, so only the network
and client-authenticated TLS protect those listeners. Frontend uses its configured claim mapper and
authorizer, and the default authorizer allows all calls. Anyone who can call the service can change,
hold, or panic the whole process. Enable it only on test clusters, and keep the listeners off any
untrusted network.

Listeners in the same process share remote registrations. You can inject, await, and remove a
failpoint through any of those listeners. The process accepts up to 256 remote registrations
and 1,024 bytes of dimension names and values per scope. One-shot registrations are removed
after the action finishes, including any time it spends holding the call. The List RPC pages
through declared keys, and the Go client's `List` method reads all pages.

Worker has a gRPC listener for health checks and reflection. A standalone Worker process has no failpoint control
endpoint. When Worker shares a process with one of the listed services, use that service's endpoint
to control the shared registry.

### RPC fault injection

The server fires failpoints around unary gRPC calls, the messages of gRPC server streams and
outbound HTTP calls.

#### gRPC fault injection

```go
env.InjectFailpoint(
    grpcfaults.UnaryCall.Before(),
    testcore.OnEndpoint(matchingservice.MatchingService_AddWorkflowTask_FullMethodName),
).Return(serviceerror.NewNotFound("injected fault"))
```

`grpcfaults.UnaryCall.Before()` selects `grpc.unary.before`. An error skips the unary handler.
`grpcfaults.UnaryCall.After()` selects `grpc.unary.after`. An error replaces the handler's result and can
model a lost response. A `CallWith` callback returns an error and takes `context.Context` and
the request before the call, or `grpcfaults.Result` after it. Use `any` for the request argument
when a failpoint can match several request types. These keys apply to unary RPCs.

`grpcfaults.StreamSend` and `grpcfaults.StreamRecv` select `grpc.stream.send.before`,
`grpc.stream.send.after`, `grpc.stream.recv.before`, and `grpc.stream.recv.after`. The send
keys use the outgoing message's scope. The before-receive key has only the method scope, and
the after-receive key runs only after a successful receive and uses the received message's scope.
Each message checks whether the registry is configured when the send or receive starts. Rules
and registrations added after a stream opens can affect subsequent messages. A panic injected
by a stream key returns gRPC `Internal`.

#### HTTP fault injection

Callback delivery and Nexus operation clients support `httpfaults.Call.Before()` (`http.call.before`)
and `httpfaults.Call.After()` (`http.call.after`). A `CallWith` callback takes `context.Context` and
`*http.Request` before the call, or `httpfaults.Result` after it. Both callbacks return an error
to inject a transport failure. Returning `nil` lets the request proceed or preserves the result
of the call. Both result types expose `Request`, `Response`, and `Err`. An HTTP after callback
can modify the returned response in place.

Use `failpointhttp.NewWrapper` to instrument another HTTP client call with a registry and
an optional request scope function.

```go
env.InjectFailpoint(
    httpfaults.Call.After(),
    testcore.OnEndpoint("POST /callback"),
).CallWith(func(_ context.Context, result httpfaults.Result) error {
    httpfaults.SetStatus(result.Response, http.StatusServiceUnavailable)
    return nil
}, failpoint.Once, failpoint.When(func(result httpfaults.Result) bool {
    return result.Response != nil
}))
```

### Persistence fault injection

Use `env.InjectFailpoint` to inject a fault into persistence calls scoped to the test's namespace.
`faultinjection.FailpointWrapper(store, method)` selects the persistence method. Use its `Before()`
key to return an error without running the method, or its `After()` key to replace the method's
result with an error after it runs. A persistence failpoint and the `faultInjection` config (or
`-enableFaultInjection`) are exclusive: a call panics if both apply to a method. Use
`testcore.WithFailpoint` to run a test without the random faults.

```go
env := testcore.NewEnv(t)
key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").Before()
env.InjectFailpoint(key).Return(serviceerror.NewUnavailable("injected persistence failure"))
```

`Return` injects the error on every matching call by default. Pass `failpoint.Once` to inject it
on the first matching call.

```go
env := testcore.NewEnv(t)
key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").Before()
env.InjectFailpoint(key).Return(serviceerror.NewUnavailable("injected persistence failure"), failpoint.Once)
```

The `testcore.WithFailpoint` option configures a failpoint before services start on a dedicated
cluster. It can target startup calls and calls without a namespace, such as `UpdateShard`.
By default, the test fails if an injected failpoint never fires.

### Persistence order enforcement

Use `Block()` to hold matching calls at the selected before or after key. It returns a
`waitBlocked` function that takes a context and reports when a call reaches the block. Use
`Disable()` to release the blocked calls and turn off the failpoint. A blocked call can also end
when its own context is canceled.

```go
key := faultinjection.FailpointWrapper(config.ShardStoreName, "UpdateShard").Before()
var updateShard *failpoint.Failpoint[error]
var waitBlocked func(context.Context) error
testcore.NewEnv(t,
	testcore.WithHistoryShardCount(1),
	testcore.WithFailpoint(key, func(fp *failpoint.Failpoint[error]) {
		updateShard = fp
		waitBlocked = fp.Block()
	}),
)
defer updateShard.Disable()

require.NoError(t, waitBlocked(testcontext.For(t)))

// Check state while UpdateShard is blocked.
updateShard.Disable()
```

### testhooks package

The `testhooks` package injects test-specific behavior into production code paths that are otherwise
difficult to test. This is a **last resort** - prefer mocking and dependency injection when possible.

**Example:**

The UpdateWithStart API has a race window between releasing a lock and starting a workflow where
another request could create the same workflow first. The `UpdateWithStartInBetweenLockAndStart`
hook lets tests inject a callback at this exact point, making it possible to reliably test
conflict handling.

_NOTE: Tests using testhooks must be run with `-tags=test_dep`._

### softassert package

`softassert.That` is a "soft" assertion that logs an error if the given condition is false.

It is useful to highlight invariant violations in production code.
It is *not* a substitute for regular error handling, validation, or control flow.

In functional tests, a failed soft assertion will not stop the test execution immediately, but it
will ultimately fail the test.

### protorequire package

Use `protorequire.ProtoEqual` to compare proto messages with proto semantics.
Prefer a single `ProtoEqual` call over asserting fields one-by-one, since it catches unexpected field changes and keeps the expected value next to the assertion.

To ignore specific fields on the top-level message (e.g. non-deterministic timestamps), pass `protorequire.IgnoreFields`:

```go
protorequire.ProtoEqual(t, expected, actual,
    protorequire.IgnoreFields(
        "execution_duration",
        "schedule_time",
    ),
)
```

### historyrequire package

`historyrequire` has assertions to verify workflow event histories.

Use `EqualHistoryEvents` to assert the full event sequence:

```go
events := env.GetHistory(env.Namespace().String(), workflowExecution)
s.EqualHistoryEvents(`
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled {"Attempt": 1}
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionCompleted`, events)
```

Optional inline JSON (e.g. `{"Attempt": 1}`) can be used to assert on specific attributes.

Use `ContainsHistoryEvents` when you only care about a particular segment:

```go
s.ContainsHistoryEvents(`
  4 WorkflowTaskFailed {"Identity": "worker-1"}
  5 WorkflowTaskScheduled
  6 WorkflowTaskStarted`, events)
```

Use `RequireHistoryEvent` when you only care about a single event type:

```go
completed := s.RequireHistoryEvent(events, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
require.Equal(t, "expected-result", completed.GetWorkflowExecutionCompletedEventAttributes().Result)
```

Or use `RequireNoHistoryEvent` when you expect no event of a given type to be present.

### Test Cluster

Use `testcore.NewEnv(t)` to create a test environment with access to a Temporal cluster for end-to-end testing.

```go
func (s* TestMyFeatureSuite) func TestXYZ(t *testing.T) {
    s := testcore.NewEnv(t)
    // ...
}
```

Note that each test has its own namespace (`s.Namespace()`) for isolation.

## OpenTelemetry (OTEL)

To debug your test by analysing observability traces, set the following environment variables:

```bash
export OTEL_BSP_SCHEDULE_DELAY=100
export OTEL_EXPORTER_OTLP_TRACES_INSECURE=true
export OTEL_TRACES_EXPORTER=otlp
export TEMPORAL_OTEL_DEBUG=true
```

And have an OTEL collector running, such as Grafana Tempo (`make start-dependencies`).

See [tracing.md](../../docs/development/tracing.md) for more details.

## Code coverage

You'll find the code coverage reporting in Codecov: https://app.codecov.io/gh/temporalio/temporal.

Consider installing the [Codecov Browser Extension](https://docs.codecov.com/docs/the-codecov-browser-extension)
to see code coverage directly in GitHub PRs.
