package wire

import "encoding/json"

// jsonByteArray is []byte with JSON marshaling overridden to match Kotlin's default
// kotlinx.serialization behavior for a plain ByteArray field: a JSON array of numbers
// (e.g. [1,2,3]), not Go's encoding/json default of a base64 string for []byte. Every DTO
// field that crosses the wire to/from a Kotlin ByteArray (none of them carry a custom
// @Serializable(with = ...) on the Kotlin side) must use this type instead of []byte, or a
// real cross-language exchange fails outright: the JVM's strict decoder throws
// JsonDecodingException on the unexpected string token and the connection is torn down
// (see kdb/interop and kdb/client's *_interop_test.go, which caught this against a live JVM
// server - go test ./... with no build tags never exercises real cross-language JSON, so
// nothing else would have caught it).
type jsonByteArray []byte

func (b jsonByteArray) MarshalJSON() ([]byte, error) {
	if len(b) == 0 {
		return []byte("[]"), nil
	}
	ints := make([]int, len(b))
	for i, v := range b {
		ints[i] = int(v)
	}
	return json.Marshal(ints)
}

func (b *jsonByteArray) UnmarshalJSON(data []byte) error {
	var ints []int
	if err := json.Unmarshal(data, &ints); err != nil {
		return err
	}
	out := make([]byte, len(ints))
	for i, v := range ints {
		out[i] = byte(v)
	}
	*b = out
	return nil
}

type payloadEnvelope struct {
	Kind         string           `json:"kind"`
	Handshake    *handshakeDto    `json:"handshake,omitempty"`
	HandshakeAck *handshakeAckDto `json:"handshakeAck,omitempty"`
	DeltaCommit  *deltaCommitDto  `json:"deltaCommit,omitempty"`
	CommitFetch  *commitFetchDto  `json:"commitFetch,omitempty"`
	PeerError    *peerErrorDto    `json:"peerError,omitempty"`

	// Peer sync v2 (Go-only) - see sync_v2_ops.go.
	SyncHello          *syncHelloDto          `json:"syncHello,omitempty"`
	SyncHelloAck       *syncHelloAckDto       `json:"syncHelloAck,omitempty"`
	RefsRequest        *refsRequestDto        `json:"refsRequest,omitempty"`
	RefsResult         *refsResultDto         `json:"refsResult,omitempty"`
	FetchRequest       *fetchRequestDto       `json:"fetchRequest,omitempty"`
	PackPage           *packPageDto           `json:"packPage,omitempty"`
	RefUpdate          *refUpdateDto          `json:"refUpdate,omitempty"`
	RefUpdateAck       *refUpdateAckDto       `json:"refUpdateAck,omitempty"`
	SnapshotFetch      *snapshotFetchDto      `json:"snapshotFetch,omitempty"`
	SnapshotPage       *snapshotPageDto       `json:"snapshotPage,omitempty"`
	ProjectFetch       *projectFetchDto       `json:"projectFetch,omitempty"`
	ProjectPage        *projectPageDto        `json:"projectPage,omitempty"`
	ProjectWrite       *projectWriteDto       `json:"projectWrite,omitempty"`
	ProjectWriteResult *projectWriteResultDto `json:"projectWriteResult,omitempty"`
	TreeNodes          *treeNodesDto          `json:"treeNodes,omitempty"`
	TreeNodesResult    *treeNodesResultDto    `json:"treeNodesResult,omitempty"`
	ObjectFetch        *objectFetchDto        `json:"objectFetch,omitempty"`
	ObjectFetchResult  *objectFetchResultDto  `json:"objectFetchResult,omitempty"`
	DocFetch           *docFetchDto           `json:"docFetch,omitempty"`
	DocFetchResult     *docFetchResultDto     `json:"docFetchResult,omitempty"`
	GraftPush          *snapshotPageDto       `json:"graftPush,omitempty"`
	GraftPushResult    *graftPushResultDto    `json:"graftPushResult,omitempty"`
	MetaView           *metaViewDto           `json:"metaView,omitempty"`
	MetaViewResult     *metaViewResultDto     `json:"metaViewResult,omitempty"`
	HomeRequest        *homeRequestDto        `json:"homeRequest,omitempty"`
	HomeRequestResult  *homeRequestResultDto  `json:"homeRequestResult,omitempty"`
	SquashHead         *squashHeadDto         `json:"squashHead,omitempty"`
	RefsWatch          *refsWatchDto          `json:"refsWatch,omitempty"`
	RefsChanged        *refsChangedDto        `json:"refsChanged,omitempty"`
	SquashHeadResult   *squashHeadResultDto   `json:"squashHeadResult,omitempty"`
	CommitPush         *commitPushDto         `json:"commitPush,omitempty"`
	CommitPushAck      *commitPushAckDto      `json:"commitPushAck,omitempty"`
	DagDiff            *dagDiffDto            `json:"dagDiff,omitempty"`
	TransactionReplay  *transactionReplayDto  `json:"transactionReplay,omitempty"`
	ConflictReport     *conflictReportDto     `json:"conflictReport,omitempty"`
	CompactionNotice   *compactionNoticeDto   `json:"compactionNotice,omitempty"`
	IceArchiveNotice   *iceArchiveNoticeDto   `json:"iceArchiveNotice,omitempty"`
	SnapshotRequest    *snapshotRequestDto    `json:"snapshotRequest,omitempty"`
	SnapshotResponse   *snapshotResponseDto   `json:"snapshotResponse,omitempty"`
	PositionAck        *positionAckDto        `json:"positionAck,omitempty"`
	SchemaPush         *schemaPushDto         `json:"schemaPush,omitempty"`
	SessionBegin       *sessionBeginDto       `json:"sessionBegin,omitempty"`
	SessionBeginAck    *sessionBeginAckDto    `json:"sessionBeginAck,omitempty"`
	SqlExec            *sqlExecDto            `json:"sqlExec,omitempty"`
	SqlResult          *sqlResultDto          `json:"sqlResult,omitempty"`
	TxCommit           *txCommitDto           `json:"txCommit,omitempty"`
	TxRollback         *txRollbackDto         `json:"txRollback,omitempty"`

	// Component 40 additions - see document_ops.go.
	DocumentGet       *documentGetDto       `json:"documentGet,omitempty"`
	DocumentGetResult *documentGetResultDto `json:"documentGetResult,omitempty"`
	Upsert            *upsertDto            `json:"upsert,omitempty"`
	UpsertResult      *upsertResultDto      `json:"upsertResult,omitempty"`

	// Document-lease additions - see lock_ops.go.
	LockAcquire *lockAcquireDto `json:"lockAcquire,omitempty"`
	LockRenew   *lockRenewDto   `json:"lockRenew,omitempty"`
	LockRelease *lockReleaseDto `json:"lockRelease,omitempty"`
	LockResult  *lockResultDto  `json:"lockResult,omitempty"`

	// Search additions (Layer 16, both trees) - see search_ops.go.
	Search       *searchDto       `json:"search,omitempty"`
	SearchResult *searchResultDto `json:"searchResult,omitempty"`

	// History additions (Go-only) - see history_ops.go.
	HistoryList   *historyListDto   `json:"historyList,omitempty"`
	HistoryResult *historyResultDto `json:"historyResult,omitempty"`
	Revert        *revertDto        `json:"revert,omitempty"`
	RevertResult  *revertResultDto  `json:"revertResult,omitempty"`

	// Cross-namespace commit additions (Go-only) - see multi_commit_ops.go.
	TxCommitMulti       *txCommitMultiDto       `json:"txCommitMulti,omitempty"`
	TxCommitMultiResult *txCommitMultiResultDto `json:"txCommitMultiResult,omitempty"`
}

type handshakeDto struct {
	NodeID                    string            `json:"nodeId"`
	Namespaces                []string          `json:"namespaces"`
	LocalHeads                map[string]string `json:"localHeads"`
	SupportsZstd              bool              `json:"supportsZstd"`
	SupportsIndexHints        bool              `json:"supportsIndexHints"`
	SupportsDirectDeltaIngest bool              `json:"supportsDirectDeltaIngest"`
	MaxFrameBytes             int               `json:"maxFrameBytes"`
	PreferredEncodings        []string          `json:"preferredEncodings"`
	ClientMode                string            `json:"clientMode"`
	ProtocolVersion           int               `json:"protocolVersion"`
	User                      *string           `json:"user,omitempty"`
	Password                  *string           `json:"password,omitempty"`
	Token                     *string           `json:"token,omitempty"`
	Filter                    *string           `json:"filter,omitempty"`
	WireFeatures              []string          `json:"wireFeatures,omitempty"`
}

type handshakeAckDto struct {
	Accepted           bool              `json:"accepted"`
	NegotiatedEncoding string            `json:"negotiatedEncoding"`
	ProtocolVersion    int               `json:"protocolVersion"`
	RemoteHeads        map[string]string `json:"remoteHeads"`
	RejectionReason    *string           `json:"rejectionReason,omitempty"`
	ServerVersion      string            `json:"serverVersion,omitempty"`
	WireFeatures       []string          `json:"wireFeatures,omitempty"`
}

type deltaCommitDto struct {
	Namespace        string         `json:"namespace"`
	CommitHashHex    string         `json:"commitHashHex"`
	ParentHashHex    string         `json:"parentHashHex"`
	TimestampMicros  int64          `json:"timestampMicros"`
	Operations       []opDto        `json:"operations"`
	IndexHints       []indexHintDto `json:"indexHints"`
	SchemaDeltaBytes jsonByteArray  `json:"schemaDeltaBytes,omitempty"`
}

type commitFetchDto struct {
	Namespace    string  `json:"namespace"`
	SinceHashHex *string `json:"sinceHashHex"`
	MaxCommits   int     `json:"maxCommits"`
	// HaveHexes (Go-only, additive): more commits the fetcher already has, besides SinceHash.
	HaveHexes []string `json:"haveHexes,omitempty"`
}

type commitPushDto struct {
	Namespace      string        `json:"namespace"`
	CommitsPayload jsonByteArray `json:"commitsPayload"`
	// Stubs (Go-only, additive): archived commits the sender can only name.
	Stubs []commitStubDto `json:"stubs,omitempty"`
	// More (Go-only, additive): further pages of this push follow; store, do not decide yet.
	More bool `json:"more,omitempty"`
}

type commitStubDto struct {
	OriginalHashHex string `json:"originalHashHex"`
	ArchiveLocation string `json:"archiveLocation"`
	StubbedAtMicros int64  `json:"stubbedAtMicros"`
}

type peerErrorDto struct {
	Namespace string    `json:"namespace"`
	Code      ErrorCode `json:"code"`
	Message   string    `json:"message"`
}

type commitPushAckDto struct {
	Namespace      string `json:"namespace"`
	AppliedCommits int    `json:"appliedCommits"`
	HeadHex        string `json:"headHex"`
}

type dagDiffDto struct {
	Namespace     string `json:"namespace"`
	LocalHeadHex  string `json:"localHeadHex"`
	RemoteHeadHex string `json:"remoteHeadHex"`
}

type transactionReplayDto struct {
	Namespace        string        `json:"namespace"`
	BaseVersionHex   string        `json:"baseVersionHex"`
	TransactionBytes jsonByteArray `json:"transactionBytes"`
}

type conflictReportDto struct {
	Namespace    string        `json:"namespace"`
	ReportBytes  jsonByteArray `json:"reportBytes"`
	ErrorCode    *ErrorCode    `json:"errorCode,omitempty"`
	RetryAfterMs *int          `json:"retryAfterMs,omitempty"`
}

type compactionNoticeDto struct {
	NamespaceID    string `json:"namespaceId"`
	BoundaryHex    string `json:"boundaryHex"`
	IssuedAtMillis int64  `json:"issuedAtMillis"`
}

type iceArchiveNoticeDto struct {
	Namespace       string `json:"namespace"`
	OriginalHashHex string `json:"originalHashHex"`
	ArchiveLocation string `json:"archiveLocation"`
	BundleHashHex   string `json:"bundleHashHex"`
}

type snapshotRequestDto struct {
	Namespace     string  `json:"namespace"`
	AnchorHashHex *string `json:"anchorHashHex"`
}

type snapshotResponseDto struct {
	Namespace     string        `json:"namespace"`
	AnchorHashHex string        `json:"anchorHashHex"`
	SnapshotBytes jsonByteArray `json:"snapshotBytes"`
	Compressed    bool          `json:"compressed"`
}

type positionAckDto struct {
	Namespace     string `json:"namespace"`
	CommitHashHex string `json:"commitHashHex"`
}

type schemaPushDto struct {
	Namespace   string        `json:"namespace"`
	SchemaBytes jsonByteArray `json:"schemaBytes"`
	Revision    int64         `json:"revision"`
}

type sessionBeginDto struct {
	Namespace       string  `json:"namespace"`
	SessionID       *string `json:"sessionId"`
	ReadConsistency string  `json:"readConsistency"`
	BaseVersionHex  *string `json:"baseVersionHex"`
}

type sessionBeginAckDto struct {
	Namespace       string `json:"namespace"`
	SessionID       string `json:"sessionId"`
	HeadHex         string `json:"headHex"`
	ReadConsistency string `json:"readConsistency"`
	// Error explains a rejected session begin (empty SessionID) - authentication or
	// authorization failure - instead of leaving the client to guess. Optional so older peers'
	// frames (which never send it) still decode; Kotlin's SessionBeginAckDto carries the same
	// nullable field (coordinated change - see kdb-finish-up-plan Phase 2.7).
	Error *string `json:"error,omitempty"`
}

type sqlExecDto struct {
	Namespace      string  `json:"namespace"`
	SessionID      string  `json:"sessionId"`
	SQL            string  `json:"sql"`
	ParametersJSON *string `json:"parametersJson"`
	PageSize       int     `json:"pageSize,omitempty"`
	Continuation   string  `json:"continuation,omitempty"`
	AutoCommit     bool    `json:"autoCommit,omitempty"`
}

type sqlResultDto struct {
	Namespace         string     `json:"namespace"`
	SessionID         string     `json:"sessionId"`
	Columns           []string   `json:"columns"`
	Rows              [][]string `json:"rows"`
	RowsAffected      int        `json:"rowsAffected"`
	ResolvedCommitHex string     `json:"resolvedCommitHex"`
	ReadOnly          bool       `json:"readOnly"`
	Error             *string    `json:"error"`
	GeneratedIDs      []string   `json:"generatedIds"`
	// ErrorCode/RetryAfterMs are additive to Error - see SqlResultMessage's identical fields'
	// doc comment (kdb-spec-layer13 Component 51 §8.1).
	ErrorCode    *ErrorCode `json:"errorCode,omitempty"`
	RetryAfterMs *int       `json:"retryAfterMs,omitempty"`
	// Continuation is the paged-SELECT token (SqlResultMessage.ContinuationToken).
	Continuation string `json:"continuation,omitempty"`
	// CellKinds is SqlResultMessage.CellKinds as one digit per cell, row by row ("0125...").
	CellKinds string `json:"cellKinds,omitempty"`
}

type txCommitDto struct {
	Namespace        string        `json:"namespace"`
	SessionID        string        `json:"sessionId"`
	TransactionBytes jsonByteArray `json:"transactionBytes"`
}

type txRollbackDto struct {
	Namespace string `json:"namespace"`
	SessionID string `json:"sessionId"`
}

type opDto struct {
	Kind  string  `json:"kind"`
	DocID *string `json:"docId,omitempty"`
	Patch *string `json:"patch,omitempty"`
	// Replace marks a write whose patch is the whole document rather than a merge patch.
	// Additive and omitted when false, so every existing frame and golden fixture is unchanged.
	Replace          bool    `json:"replace,omitempty"`
	Path             *string `json:"path,omitempty"`
	BlobHashHex      *string `json:"blobHashHex,omitempty"`
	MigrationID      *string `json:"migrationId,omitempty"`
	MigrationPayload *string `json:"migrationPayload,omitempty"`
	// attachmentPut / attachmentDelete: the attachment's ID and name, and (put) its content hash
	// scheme, content hash (in blobHashHex), size and media type.
	AttachmentID *string `json:"attachmentId,omitempty"`
	Name         *string `json:"name,omitempty"`
	Scheme       *int    `json:"scheme,omitempty"`
	Size         *int64  `json:"size,omitempty"`
	Mime         *string `json:"mime,omitempty"`
	// write: the document's value (document.WriteOp.Value), base64 in JSON, and on a request what
	// to do with it - "set" or "clear"; omitted means keep. Additive and omitted when unused, so
	// every existing frame and fixture is unchanged.
	Value     []byte `json:"value,omitempty"`
	ValueMode string `json:"valueMode,omitempty"`
}

type indexHintDto struct {
	IndexID       string  `json:"indexId"`
	FieldName     string  `json:"fieldName"`
	IndexType     string  `json:"indexType"`
	Action        string  `json:"action"`
	DocID         string  `json:"docId"`
	Key           *string `json:"key"`
	CommitHashHex string  `json:"commitHashHex"`
}
