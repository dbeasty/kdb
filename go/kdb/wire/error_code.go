package wire

// ErrorCode classifies a failed operation's response so a client can decide whether and when to
// retry without parsing prose - kdb-spec-layer13 Component 51 §8.1. Additive to the pre-existing
// Error *string field on SqlResultMessage/UpsertResultMessage/DocumentGetResultMessage: an old
// client that only reads Error keeps working unchanged, and a new client can additionally read
// Code/RetryAfterMs when present.
type ErrorCode string

const (
	// ErrorCodeBusy: the server cannot admit this operation right now, but the same request is
	// expected to succeed later - retry after RetryAfterMs.
	ErrorCodeBusy ErrorCode = "BUSY"
	// ErrorCodeUnavailable: the server is shutting down (or otherwise cannot accept new work at
	// all right now) - retry after reconnecting, likely to a different/restarted instance.
	ErrorCodeUnavailable ErrorCode = "UNAVAILABLE"
	// ErrorCodeDeadlineExceeded: the caller's own deadline passed before the operation could run.
	// Retryable, but raise the deadline - retrying with the same one is unlikely to help.
	ErrorCodeDeadlineExceeded ErrorCode = "DEADLINE_EXCEEDED"
	// ErrorCodeResourceExhausted: this specific operation is too large to ever be admitted -
	// resubmit smaller, don't just retry as-is.
	ErrorCodeResourceExhausted ErrorCode = "RESOURCE_EXHAUSTED"
	// ErrorCodeConflict: an optimistic-concurrency conflict - see ConflictReportMessage for the
	// structured detail this code accompanies when set on that message type.
	ErrorCodeConflict ErrorCode = "CONFLICT"
	// ErrorCodeSchemaViolation: the transaction itself is invalid - never retry unmodified.
	ErrorCodeSchemaViolation ErrorCode = "SCHEMA_VIOLATION"
	// ErrorCodeUniqueViolation: the write collided with a unique-declared field value another
	// document already holds. Non-retryable like SCHEMA_VIOLATION, but a distinct remedy: the
	// transaction is well-formed, the *value* is taken. A client creating an account needs to
	// tell "that email is in use" from "your payload is malformed" - both would otherwise arrive
	// as SCHEMA_VIOLATION and be indistinguishable without parsing prose.
	ErrorCodeUniqueViolation ErrorCode = "UNIQUE_VIOLATION"
	// ErrorCodeUnauthorized: RBAC denied the operation - never retry unmodified.
	ErrorCodeUnauthorized ErrorCode = "UNAUTHORIZED"
	// ErrorCodeUnsupported: the server understood the request but has nothing configured to
	// serve it - a SEARCH against a runtime with no search index provider, for instance. Never
	// retry unmodified; the remedy is operator-side configuration, not a client-side change.
	ErrorCodeUnsupported ErrorCode = "UNSUPPORTED"
	// ErrorCodeNamespaceMismatch: a peer-sync frame named a namespace this connection does not
	// serve. Never retry unmodified - connect to the listener that serves it.
	ErrorCodeNamespaceMismatch ErrorCode = "NAMESPACE_MISMATCH"
	// ErrorCodeIntegrity: data does not verify against the hash it is stored or sent under - a
	// commit whose history does not build the tree it declares, or attachment bytes the server
	// (or a peer serving BLOB_FETCH) holds that no longer match their content hash. Never retry
	// against the same node: its copy is damaged. Read from another replica, or repair this one.
	ErrorCodeIntegrity ErrorCode = "INTEGRITY"
	// ErrorCodeNotHome: the namespace is single-home and this node is not its home. The message
	// names the home ("home=<addr>"); write there. Retrying here cannot succeed.
	ErrorCodeNotHome ErrorCode = "NOT_HOME"
	// ErrorCodeShallowBoundary: a peer-sync push named a parent that is behind the receiver's
	// snapshot root - history it was bootstrapped without - and the pusher did not send that
	// parent's state. The receiver cannot fetch it from a node that dialled it. A pusher that
	// knows this code sends the state with GRAFT_PUSH on the same session and retries the page
	// (peersync.PushBelowBoundaryError); retrying unmodified cannot succeed.
	ErrorCodeShallowBoundary ErrorCode = "SHALLOW_BOUNDARY"
	// ErrorCodeNotFound: what the request names does not exist - an attachment, a document, or an
	// attachment version no longer retained. Never retry unmodified.
	ErrorCodeNotFound ErrorCode = "NOT_FOUND"
	// ErrorCodeInternal: unclassified - the fallback when no more specific code applies.
	ErrorCodeInternal ErrorCode = "INTERNAL"
	// ErrorCodeValueTooLarge: a write's document value is longer than its namespace allows, or the
	// namespace takes no values. The write is refused whole - never truncated - and the same
	// write is refused again.
	ErrorCodeValueTooLarge ErrorCode = "VALUE_TOO_LARGE"
	// ErrorCodeNamespaceNotFound: the request names a namespace this server does not hold. A
	// read never creates one; a write that may create it does. Retrying the same request is
	// refused the same way until something writes the namespace.
	ErrorCodeNamespaceNotFound ErrorCode = "NAMESPACE_NOT_FOUND"
)
