package wire

import (
	"encoding/binary"

	"github.com/limidus/kdb/go/kdb/codec"
)

// Batch point reads (docs/kdb-document-value-and-batch-get-design.md §5), behind wire feature
// WireFeatureDocGetBatch:
//
//	DOCUMENT_GET_BATCH 0x58 -> DOCUMENT_GET_BATCH_RESULT 0x59
//
// Up to MaxDocumentGetBatchIDs ids, read against one commit, answered in request order. With
// HashesOnly the result carries each document's content hash and no body - what a repair scan
// compares against its own copy without pulling the bodies across.
//
// Both are always binary bodies (tag 2), like the attachment messages: ids and hashes travel as
// their 16 and 32 raw bytes, and a later document value (§3) as raw bytes. They are only sent to a
// server whose handshake ack lists the feature; the Kotlin server acks none.

const (
	// WireFeatureDocGetBatch: the peer serves DOCUMENT_GET_BATCH. Only meaningful with
	// WireFeatureBinary.
	WireFeatureDocGetBatch = "doc-get-batch"

	// WireFeatureDocValues: the peer reads and writes document values - Upsert's Value/ValueMode,
	// DocumentGetResult's and a batch entry's Value, a transaction write's value and valueMode, and
	// TxCommit's raw OpValues. Only meaningful with WireFeatureBinary. A server acks it whether or
	// not the namespace has values on; a write of one to a namespace without is refused.
	WireFeatureDocValues = "doc-values"

	// WireFeatureMultiOpValues: the peer reads TX_COMMIT_MULTI's raw op values (field 3). Apart
	// from WireFeatureDocValues because servers acked that before field 3 existed: one of those
	// skips the field and commits each named write with its value empty. A client without it puts
	// cross-namespace values inline in the transaction JSON as base64. Only meaningful with
	// WireFeatureBinary and WireFeatureDocValues.
	WireFeatureMultiOpValues = "multi-op-values"

	// WireFeatureSqlAutoCommit: the server honours SqlExecMessage.AutoCommit - a DML statement
	// sent with it is committed by that same request. A client that sees it acked can send its
	// writes without holding them apart for a TX_COMMIT of their own; without it, the flag is
	// ignored and the reply's ReadOnly=false says a TX_COMMIT is still owed. A server with SQL
	// autocommit switched off (KdbServerRuntime.SetSqlAutoCommit) does not ack it.
	WireFeatureSqlAutoCommit = "sql-autocommit"

	// MaxDocumentGetBatchIDs bounds one batch. More is refused with RESOURCE_EXHAUSTED rather than
	// served in part.
	MaxDocumentGetBatchIDs = 256
	// MaxDocumentGetBatchBytes bounds the bodies one result may carry, under the 16 MiB frame cap
	// with room for the per-entry overhead. A batch whose bodies would exceed it is refused with
	// RESOURCE_EXHAUSTED: the caller asks again with fewer ids. Never truncated.
	MaxDocumentGetBatchBytes = 12 << 20
)

// DocumentGetBatchMessage reads IDs in Namespace (DOCUMENT_GET_BATCH 0x58). MinCommit is the
// single get's session token: the batch is served only once main contains that commit. IDs may
// repeat; each occurrence gets its own entry.
type DocumentGetBatchMessage struct {
	H          Header
	Namespace  string
	IDs        []codec.UUID
	MinCommit  string
	HashesOnly bool
}

func (m DocumentGetBatchMessage) Header() Header { return m.H }

// DocumentGetBatchEntry is one id's answer. Present is false for a document that does not exist at
// CommitHex, and then ContentHash and JSON are empty. JSON is empty under HashesOnly.
type DocumentGetBatchEntry struct {
	ID          codec.UUID
	Present     bool
	ContentHash codec.Hash
	JSON        string
	// Value is the document's value (document.Document.Value), nil for none or under HashesOnly.
	Value []byte
}

// DocumentGetBatchResultMessage answers DOCUMENT_GET_BATCH (DOCUMENT_GET_BATCH_RESULT 0x59): one
// entry per requested id, in request order, all read at CommitHex. Error (with ErrorCode and
// RetryAfterMs) replaces the entries: a batch is answered whole or not at all.
type DocumentGetBatchResultMessage struct {
	H            Header
	Namespace    string
	CommitHex    string
	Entries      []DocumentGetBatchEntry
	Error        string
	ErrorCode    ErrorCode
	RetryAfterMs int
}

func (m DocumentGetBatchResultMessage) Header() Header { return m.H }

// documentBatchBinaryForm reports whether t is an always-binary batch-read message.
func documentBatchBinaryForm(t MessageType) bool {
	return t == MsgDocumentGetBatch || t == MsgDocumentGetBatchResult
}

// appendListUUID writes id's 16 bytes even when it is zero, unlike appendUUID: here the id is a list
// element, and the all-zero id is a document id like any other.
func appendListUUID(b []byte, field int, id codec.UUID) []byte {
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[:8], uint64(id.MSB))
	binary.BigEndian.PutUint64(raw[8:], uint64(id.LSB))
	return appendBytes(b, field, raw[:])
}

func appendDocumentBatchBody(b []byte, message Message) ([]byte, bool) {
	switch m := message.(type) {
	case DocumentGetBatchMessage:
		b = appendString(b, 1, m.Namespace)
		for _, id := range m.IDs {
			b = appendListUUID(b, 2, id)
		}
		b = appendString(b, 3, m.MinCommit)
		b = appendBool(b, 4, m.HashesOnly)
	case DocumentGetBatchResultMessage:
		b = appendString(b, 1, m.Namespace)
		b = appendString(b, 2, m.CommitHex)
		for _, e := range m.Entries {
			b = appendNested(b, 3, func(b []byte) []byte {
				b = appendListUUID(b, 1, e.ID)
				b = appendBool(b, 2, e.Present)
				if e.Present {
					b = appendHash(b, 3, e.ContentHash)
				}
				b = appendString(b, 4, e.JSON)
				return appendBytes(b, 5, e.Value)
			})
		}
		b = appendErr(b, 4, m.Error, m.ErrorCode)
		b = appendInt(b, 6, int64(m.RetryAfterMs))
	default:
		return b, false
	}
	return b, true
}

func decodeDocumentBatchBody(header Header, r *binReader) (Message, bool) {
	switch header.MessageType {
	case MsgDocumentGetBatch:
		m := DocumentGetBatchMessage{H: header}
		for f, wt, ok := r.next(); ok; f, wt, ok = r.next() {
			switch f {
			case 1:
				m.Namespace = r.str(wt)
			case 2:
				m.IDs = append(m.IDs, r.uuid(wt))
			case 3:
				m.MinCommit = r.str(wt)
			case 4:
				m.HashesOnly = r.bool(wt)
			default:
				r.skip(wt)
			}
		}
		return m, true
	case MsgDocumentGetBatchResult:
		m := DocumentGetBatchResultMessage{H: header}
		for f, wt, ok := r.next(); ok; f, wt, ok = r.next() {
			switch f {
			case 1:
				m.Namespace = r.str(wt)
			case 2:
				m.CommitHex = r.str(wt)
			case 3:
				sub := r.sub(wt)
				var e DocumentGetBatchEntry
				for f, wt, ok := sub.next(); ok; f, wt, ok = sub.next() {
					switch f {
					case 1:
						e.ID = sub.uuid(wt)
					case 2:
						e.Present = sub.bool(wt)
					case 3:
						e.ContentHash = sub.hash(wt)
					case 4:
						e.JSON = sub.str(wt)
					case 5:
						e.Value = cloneBytes(sub.bytes(wt))
					default:
						sub.skip(wt)
					}
				}
				r.adopt(&sub)
				m.Entries = append(m.Entries, e)
			case 4:
				m.Error = r.str(wt)
			case 5:
				m.ErrorCode = ErrorCode(r.str(wt))
			case 6:
				m.RetryAfterMs = int(r.int(wt))
			default:
				r.skip(wt)
			}
		}
		return m, true
	default:
		return nil, false
	}
}
