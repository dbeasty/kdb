package dev.kdb.wire

/**
 * The wire's error codes (go/kdb/wire/error_code.go): the `errorCode` a refusal carries beside
 * its message, so a client decides whether and when to retry without matching text. Kotlin
 * carries them as strings; these are the spellings.
 */
public object WireErrorCodes {
    public const val BUSY: String = "BUSY"
    public const val UNAVAILABLE: String = "UNAVAILABLE"
    public const val DEADLINE_EXCEEDED: String = "DEADLINE_EXCEEDED"
    public const val RESOURCE_EXHAUSTED: String = "RESOURCE_EXHAUSTED"
    public const val CONFLICT: String = "CONFLICT"
    public const val SCHEMA_VIOLATION: String = "SCHEMA_VIOLATION"
    public const val UNIQUE_VIOLATION: String = "UNIQUE_VIOLATION"
    public const val UNAUTHORIZED: String = "UNAUTHORIZED"
    public const val UNSUPPORTED: String = "UNSUPPORTED"
    public const val NAMESPACE_MISMATCH: String = "NAMESPACE_MISMATCH"
    public const val INTEGRITY: String = "INTEGRITY"
    public const val NOT_HOME: String = "NOT_HOME"
    public const val SHALLOW_BOUNDARY: String = "SHALLOW_BOUNDARY"
    public const val NOT_FOUND: String = "NOT_FOUND"
    public const val INTERNAL: String = "INTERNAL"

    /** A document value over the namespace's cap, or a namespace that takes none. */
    public const val VALUE_TOO_LARGE: String = "VALUE_TOO_LARGE"

    /** The request names a namespace the server does not hold; a read never creates one. */
    public const val NAMESPACE_NOT_FOUND: String = "NAMESPACE_NOT_FOUND"
}
