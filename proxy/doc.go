// Package proxy visits the payloads and failures in AdminService traffic and in the server state
// that traffic carries, so that a proxy between clusters can encrypt or decrypt them. It mirrors
// go.temporal.io/api/proxy, which does the same for the public API, and reuses its option types.
//
// # What is visited
//
// Visit walks a message and calls the configured payload and failure visitors on everything it
// can type:
//
//   - Public API messages, from go.temporal.io/api, are handed to go.temporal.io/api/proxy.
//   - Server-internal messages reachable from AdminService requests and responses are walked by
//     generated code. A payload held directly by an internal message is passed to the payload
//     visitor on its own, with SinglePayloadRequired set and Parent set to the message holding it.
//   - Encoded data is decoded, visited, and re-encoded with the encoding it arrived in: history
//     event batches, history task blobs in AddTasks requests, CHASM node and task data, and Anys.
//     Data is only re-encoded if the visit changed it.
//   - The server's system workflows (the batcher, scheduler, and worker deployment workflows)
//     pass server messages to each other inside payloads. Visit accepts those messages too, so a
//     caller that decodes such a payload can visit what it holds. Covers reports whether Visit
//     accepts a message type.
//
// # Where a visit is
//
// Visitors can find out where in the message they are. PathFromContext returns the path of what
// is being visited. Path.FieldName gives the proto full name of the field, such as
// "temporal.server.api.persistence.v1.WorkflowExecutionInfo.memo"; field names repeat across
// messages, so identify a field by its full name. Path.Key gives the map key or list index, such
// as the key of a memo value. Inside a public API message the path is that of the public message,
// since go.temporal.io/api/proxy doesn't track paths.
//
// VisitOptions.MessageHook is called on entering each internal message, and on the decoded events
// of each event batch, before anything inside it is visited. The context it returns is used for
// everything inside the message, so a caller can record what it learns there, such as which
// workflow run the message belongs to, for the visitors below. The walk goes from the outside in,
// so the hook sees enclosing messages first.
//
// # Opaque data
//
// Anything the walk can't type is reported to VisitOptions.Opaque, which is required. That covers
// a blob of unknown type, data that doesn't decode, CHASM data whose type can't be resolved,
// unknown fields in decoded CHASM state, encoded state held in raw bytes fields (such as HSM state
// and import tokens), and an Any whose type is unregistered or has no case here.
//
// Opaque is called once for each non-empty piece, with its path in the visited message, for
// example "DatabaseMutableState/ExecutionInfo/SubStateMachinesByType[callback]/MachinesById[cb1]/Data".
// It may only observe the data. Returning an error fails the visit. Returning nil lets the data
// through unchanged, so plaintext stays plaintext, and the walk carries on with the rest of the
// message.
//
// # Messages are changed in place
//
// Visitors change the caller's message in place. A request visited by an outbound interceptor
// stays changed after the call, so retrying with the same request object visits it again, and a
// visitor that seals payloads seals them twice. Retry with a fresh request, or make the visitor
// idempotent.
//
// # Differences from go.temporal.io/api/proxy
//
//   - Visit walks payloads and failures in one pass, so each blob is decoded and re-encoded once.
//     Failures are visited before payloads unless VisitOptions.FailuresAfter is set.
//   - VisitPayloadsOptions.ContextHook is only called by go.temporal.io/api/proxy, for public
//     messages; it is not called for internal messages. Use VisitOptions.MessageHook for those. To
//     find the namespace of the part being visited, call NamespaceIDFromContext on the visit
//     context.
//   - VisitPayloadsOptions.ConcurrencyLimit only applies inside public messages. Payloads held
//     directly by internal messages are visited one at a time.
//   - VisitPayloadsOptions.SkipSearchAttributes also skips the search attributes held by internal
//     messages, such as WorkflowExecutionInfo.
//   - A history event blob that doesn't decode goes to VisitOptions.EventBlobFallback if it is
//     set, and to Opaque otherwise. See EventBlobFallbackFunc.
//
// # Interceptors
//
// NewVisitorInterceptor and NewVisitorStreamInterceptor visit the traffic on a client connection
// to AdminService, and NewAdminServiceProxyServer serves AdminService by forwarding to such a
// client. The interceptors fail closed: once a direction is enabled, a call whose messages Visit
// doesn't accept fails. Visit only accepts AdminService messages, what they carry, and public API
// messages, so gRPC health checks and calls to other server services, such as HistoryService,
// fail. Don't share the connection with anything but AdminService.
//
//go:generate go run ../cmd/tools/genproxy -out .
package proxy
