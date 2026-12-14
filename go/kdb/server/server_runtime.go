package server

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	kdberr "github.com/limidus/kdb/go/kdb/error"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/sql"
	"github.com/limidus/kdb/go/kdb/storage"
	"github.com/limidus/kdb/go/kdb/transaction"
	"github.com/limidus/kdb/go/kdb/wire"
)

// DefaultWriteTimeout bounds how long a commit may wait queued behind other commits before
// giving up with a *DeadlineExceededError - see writeGate. Deliberately short: a client that
// hasn't heard back this long has likely already moved on (kdb-spec-layer13 Component 49 §6.2).
const DefaultWriteTimeout = 5 * time.Second

// DefaultMaxQueuedWrites bounds how many commits may be waiting at once before new ones are
// rejected outright with *BusyError instead of joining an unbounded queue - see writeGate.
const DefaultMaxQueuedWrites = 64

// KdbServerRuntime wraps an embedded runtime with write coordination. One instance serves one
// namespace (matching the Kotlin KdbServerRuntime's per-namespace TransactionEngine cache
// described in component 38 spec §3 - the multi-namespace registry lives in
// ServerRuntimeRegistry below, not here).
type KdbServerRuntime struct {
	Runtime *embed.EmbeddedKdbRuntime

	// maxResultRows is the most rows one SQL reply may carry (see MaxResultRows). Atomic so a
	// live settings change cannot race the readers on the wire path.
	maxResultRows atomic.Int64
	// maxResultBytes is the most encoded row bytes one SQL reply may carry (see MaxResultBytes).
	maxResultBytes atomic.Int64
	// sqlAutoCommitOff switches SQL autocommit off (see SqlAutoCommit). Inverted so the zero
	// value is the default, on.
	sqlAutoCommitOff atomic.Bool

	TransactionEngine transaction.Engine
	// UpsertEngine commits with ConflictPolicyLastWrite, backing Upsert below - component 40
	// spec §5: "Upsert never conflicts and never needs a BaseVersion", distinct from Commit's
	// STRICT/CAS semantics. A separate transaction.Engine instance, not a per-call policy
	// override, because Engine bakes its conflict policy in at construction.
	UpsertEngine  transaction.Engine
	DocumentLocks *transaction.LockManager

	// sqlEngineMu guards sqlEngine and sqlIndexProvider: SetSQLIndexProvider rebuilds the engine
	// while connections may be executing statements against the previous one.
	sqlEngineMu sync.RWMutex
	// sqlEngine reads through an expiryHidingAdapter (see expiry.go): head reads never return an
	// expired document, historical reads are untouched. Built by rebuildSQLEngine.
	sqlEngine sql.Engine
	// sqlIndexProvider backs MATCH/SIMILARITY/FUSE and indexed lookups, and - when it also
	// implements sql.IndexDDLExecutor - CREATE INDEX / DROP INDEX. nil (the default) means no
	// indexes: every query is a full scan and index DDL is refused, which is exactly the
	// behaviour before Layer 16. See SetSQLIndexProvider.
	sqlIndexProvider sql.IndexProvider

	// searchProvider serves SEARCH frames (kdb-spec-layer16 §11); see SetSearchProvider. nil -
	// the default - answers every search with an UNSUPPORTED "no index configured for search"
	// error. Behind an accessor rather than an exported field because the wiring that owns the
	// fulltext/vector indexes may install it after listeners are already accepting.
	searchProviderMu sync.RWMutex
	searchProvider   SearchProvider

	// AuthEngine authenticates/authorizes both at the wire layer (handshake/session-begin, see
	// wire_listen.go) and at commit time (see Commit) - one engine for both, so RBAC changes
	// (e.g. a revoked grant) take effect for the very next commit, not just the next connection.
	// Defaults to auth.AllowAll; set to auth.NewRegistryAuthEngine(store) to enable RBAC
	// (component 38 spec §4, sub-phase C).
	AuthEngine auth.Engine
	// CertPolicy maps verified client certificates to RBAC users and refuses denied ones at the
	// handshake (auth.AuthenticateWithCert). nil: certificates only get a connection through TLS.
	CertPolicy *auth.CertPolicy

	// Operations, when set, records how long each wire request takes (op_stats.go). Set it
	// before the listeners start; nil records nothing.
	Operations *OpStats

	// CommitListener, if set, is invoked with namespaceID and the new commit after every
	// successful Commit/Upsert/Replay - the cross-write notification bridge a stream hub's
	// Publish needs to fan a live write out to Mode 1/2 subscribers without polling (Kotlin's
	// Component 44: EmbeddedKdbRuntime.addCommitListener/notifyCommit, wired to
	// streamHub.publish(...) in KdbServiceMain.kt). Called synchronously, after persistence, from
	// inside runTransaction's success path - keep it fast and non-blocking (e.g. StreamHub.Publish
	// itself only does a best-effort non-blocking fan-out). nil (the default) means no
	// notification; existing callers see no behavior change.
	CommitListener func(namespaceID string, commit document.Commit)

	// headWatch are peer sync sessions watching this namespace's head (WatchHead).
	headWatch headWatchers

	refCount atomic.Int32
	closeMu  sync.Mutex

	// sessionSeq is unused since session ids became process-unique (see sessionOrdinals); kept
	// only so the struct layout other files rely on is unchanged.
	// It lives here rather than on SessionManager because a manager is per-connection while the
	// document lock manager, which keys ownership by session id, is per-runtime.
	sessionSeq atomic.Int64

	// schemaMu guards Runtime.Schema: CREATE TABLE (executed via SqlExec) updates it after
	// construction, and that update must not race with concurrent readers on other
	// connections. Use Schema()/SetSchema() rather than touching Runtime.Schema directly.
	schemaMu sync.RWMutex

	// writeGate serializes calls into TransactionEngine.Commit - the same load-bearing
	// exclusion a bare sync.Mutex would give (transaction.Engine.Commit reads the DAG head, runs
	// conflict detection against it, and only then appends the new commit, none of it holding
	// the DAG lock), plus a bounded queue and a per-caller deadline a bare mutex can't express
	// (see writeGate's own doc comment, kdb-spec-layer13 Component 49 §6.2 - "start only what we
	// can finish" applied to time).
	//
	// It is no longer the only thing standing between two racing writers and a lost write:
	// InMemoryCommitDag.AppendCommit now compare-and-swaps the branch head against the anchor it
	// was given, so a writer that lost the race gets a *dag.HeadConflictError instead of an
	// acknowledged-but-orphaned commit. The gate is still what keeps that from being the normal
	// outcome under load - it makes writers queue rather than collide - and it is what an
	// embedded caller driving Engine.Commit on a shared *InMemoryCommitDag still wants for
	// throughput, but the correctness floor is in the DAG itself now.
	writeGate *writeGate
	// CoalesceWrites commits the last-write-wins single-document writes (Upsert, Replace, Delete)
	// queued at the write gate together, several per commit, never two to one document (W8; see
	// write_batch.go). Off in a runtime built directly; kdb-service turns it on by default. With it
	// off every write is its own commit.
	CoalesceWrites bool
	batcher        writeBatcher

	// WriteTimeout bounds how long a commit may wait queued before *DeadlineExceededError.
	// Defaults to DefaultWriteTimeout; safe to change at any time.
	WriteTimeout time.Duration
	// PeerCreateOnPush lets a v2 peer push into a namespace this process does not hold yet,
	// creating it. Off by default - see peersync.V2HostConfig.CreateOnPush.
	PeerCreateOnPush bool
	// PeerAuthorizeDocuments asks the auth engine about every document a peer's push writes or
	// deletes, not only whether it may push to the namespace (peersync.V2HostConfig).
	PeerAuthorizeDocuments bool
	// PeerSyncMaxConnections caps concurrently-accepted connections on this runtime's peer-sync
	// listener (ListenPeerSync). 0 means DefaultPeerSyncMaxConnections; negative means unlimited.
	PeerSyncMaxConnections int
	// HandoverPolicy decides peers' requests to become a namespace's home (HOME_REQUEST); nil
	// refuses them all. See HandoverRequest.
	HandoverPolicy HandoverPolicy
	// lastUsed is when the namespace set last handed this runtime out, in Unix seconds - for
	// idle close (NamespaceSet.CloseIdle).
	lastUsed atomic.Int64
	// NodeID is this node's identity (embed.LoadOrCreateNodeID): it authors every commit this
	// runtime makes and names it to peers. Defaults to ProcessNodeID at construction.
	NodeID codec.UUID
	// PeerSyncConflictPolicy selects how the peer-sync listener resolves a same-document
	// divergence pushed by a peer (see peersync.ResolutionOptions.Policy). Zero value
	// (ConflictPolicyAppendOnly) keeps the safe default: disjoint-document histories
	// auto-merge, same-document divergence returns a ConflictReport for the operator to
	// resolve. Set ConflictPolicyLastWrite for symmetric later-timestamp-wins convergence
	// (kdb-service's --peer-conflict-policy last-write).
	PeerSyncConflictPolicy transaction.ConflictPolicy

	// draining is set by an orderly shutdown (kdb-spec-layer13 Component 50) to reject every
	// new write immediately with *UnavailableError, ahead of even the memory-pressure check -
	// once draining, there is no budget left to spend on partial work.
	draining atomic.Bool

	// dag is the concrete DAG transaction.Engine's Commit/Replay/Merge/Validate require -
	// unwrapped once here from Runtime.DAG, whether that's a bare *dag.InMemoryCommitDag (memory
	// runtimes) or a *embed.PersistingCommitDAG's delegate (file-backed runtimes). nil only if
	// Runtime.DAG is some third, unsupported dag.CommitDAG implementation.
	dag *dag.InMemoryCommitDag
	// attachUploads are the attachment uploads in progress (attachments_wire.go).
	attachUploads attachmentUploads
	// persister is non-nil only for file-backed runtimes. commitWith calls Engine.Commit against
	// dag directly (Engine needs the concrete type; PersistingCommitDAG can't be passed to it -
	// see Persist's own doc comment), which bypasses PersistingCommitDAG.AppendCommit and
	// therefore the durability it provides - persister.Persist is called explicitly afterward to
	// restore it. Before this field existed, a file-backed runtime's DAG never matched the old
	// direct *dag.InMemoryCommitDag type assertion at all, so every commit failed outright with
	// "commit requires an InMemoryCommitDag" - the native Go server's --data-dir mode was
	// entirely unable to write.
	persister *embed.PersistingCommitDAG

	// memGuard is nil by default (no memory limit configured, never rejects) - opt in via
	// SetMemoryLimit. See MemoryGuard's own doc comment for why this exists: an uncompacted
	// in-memory commit DAG grows without bound by design, so a constrained deployment needs to
	// reject new writes gracefully once it nears its budget, not get OOM-killed with no signal
	// to the client.
	memGuard *MemoryGuard
	// admission is nil by default, and non-nil exactly when memGuard has a configured budget -
	// see SetMemoryBudget. It is what turns the guard from a periodic sampler into real
	// admission control: work reserves the memory it is expected to hold before it starts,
	// rather than being waved through on the strength of a reading up to one poll interval old.
	admission *Admission
	// MaxConnections caps concurrently-accepted connections on listeners this runtime serves
	// (kdb-spec-layer13 Component 49 §6.5); 0 means unlimited. Set before calling ListenSqlWire.
	MaxConnections int
	// MaxQueuedReplyBytesPerConn bounds the encoded reply bytes one wire connection may have
	// waiting to be written before its reader stops taking new frames (MaxQueuedReplyBytes).
	// 0 selects DefaultMaxQueuedReplyBytes; negative disables the bound. Set before listening.
	MaxQueuedReplyBytesPerConn int64
	// ReplyWriteTimeout bounds each reply write on the listeners this runtime serves; a peer
	// that does not read for this long is disconnected. 0 selects core.DefaultWriteTimeout;
	// negative disables the bound. Set before listening.
	ReplyWriteTimeout time.Duration

	// UniqueKeys enforces unique-declared schema fields across every writer on this runtime.
	// Shared by TransactionEngine and UpsertEngine - see NewKdbServerRuntime.
	UniqueKeys *transaction.UniqueKeyRegistry
	// UniqueKeyRebuildError records a failed registry rebuild (data already violating a declared
	// constraint, or an unreadable document). Non-nil means the registry may be incomplete, so
	// enforcement is best-effort until an operator resolves it; surfaced rather than swallowed
	// because silently degrading a correctness guarantee is worse than the violation itself.
	UniqueKeyRebuildError error

	// changes is which documents recent commits wrote, for immediate UPDATEs (change_log.go). Kept
	// from the first one on: changesWanted is set before it reads the head it starts from, so
	// every commit it can ask about is recorded, and a namespace that never runs one keeps none.
	changes       changeLog
	changesWanted atomic.Bool

	// sweeperState holds document-expiry configuration and the sweeper goroutine (expiry.go).
	sweeperState

	// Conflicts is this namespace's queue of replication conflicts - refused ref updates, unique
	// duplicates and unverifiable cross-namespace parts. Durable under a file-backed runtime's
	// data root, in memory otherwise.
	Conflicts *peersync.ConflictQueue
	// home is this namespace's single-home assignment, if any - see home.go.
	home atomic.Pointer[Home]
	// resolution is the namespace's conflict resolution chain, a replicated definition (nil: none).
	resolution atomic.Pointer[peersync.ResolutionChain]
	// catchUp is the namespace's catch-up policy, a replicated definition (nil: squash allowed) -
	// see catchup_policy.go.
	catchUp atomic.Pointer[CatchUpPolicy]
	// procs holds the namespace's stored procedures by name, also replicated definitions - see
	// procedures.go.
	procs procsField
	// ReadThrough, on a filtered projection, answers client reads of documents the projection
	// does not hold from the source (see ReadDocument). nil: those reads find nothing.
	ReadThrough *ReadThrough
	// SessionWait bounds how long a read carrying a session token waits for this replica to catch
	// up (see AwaitCommit); 0 means DefaultSessionWait.
	SessionWait time.Duration
	// ProjectionOf, when set, makes this namespace a filtered projection of that source namespace
	// (see peersync.SyncProjection): its content comes only from the source, so every write but
	// the projection's own is refused, clients' and peers' alike.
	ProjectionOf string
	// ProjectionWriteBack lets a projection take client writes, committed here at once and sent
	// to the source on each sync - see writeback.go. ProjectionFilter is the projection's filter,
	// which decides whether a document put back after a rejected write still belongs here.
	ProjectionWriteBack bool
	ProjectionFilter    string
	writeBack           writeBackState
	// Meta, when set, records this namespace's definition changes (schema, index DDL) into the
	// replicated metadata namespace - see MetaStore.
	Meta *MetaStore
	// foreignGroups maps a cross-namespace group decided on another host to the commit that
	// brought its part here - see trackForeignGroupPart. Memory only: across a restart, the
	// flag an arrived part leaves in the conflict queue stands in for its entry here.
	foreignGroups sync.Map
	// inboundState records peers that fetch from this namespace - see inbound_peers.go.
	inboundOnce  sync.Once
	inboundState *inboundPeers

	// groupPublishing counts cross-namespace transactions currently publishing a commit into this
	// namespace, and groupVersion counts every one that has. NamespaceSet.Snapshot reads both on
	// either side of its head reads to tell whether a group was half-published under it.
	groupPublishing atomic.Int64
	groupVersion    atomic.Uint64
	// fenced is set once a cross-namespace transaction this namespace took part in failed after
	// publishing: the in-memory state then holds a commit recovery will roll back, so every later
	// write is refused until the namespace is reopened. See docs/kdb-cross-namespace-transactions-plan.md §4.5.
	fenced atomic.Pointer[error]
	// Namespaces, when set, is the set this runtime belongs to, through which a listener serving
	// it can reach the process's other namespaces - cross-namespace commits, and reads routed by
	// namespace. nil (the default) keeps every frame on this runtime, as before.
	Namespaces *NamespaceSet
	// soloNamespaceSet backs namespaceSet() for a runtime with no Namespaces configured.
	soloNamespaceSet
	// sharedGovernance is set when memGuard and admission belong to another runtime (see
	// ShareGovernanceWith), which then owns stopping the guard.
	sharedGovernance bool

	// premerges counts what became of Upsert premerges at the gate front (upsert_premerge.go).
	premerges premergeStats
	// inFlight is each document's newest premerge whose Upsert has not finished, which the next
	// Upsert of the document builds on (upsert_premerge.go).
	inFlight inFlightPremerges
	// premergeRetries, when set by a test, replaces DefaultPremergeRetries.
	premergeRetries atomic.Pointer[int32]
	// afterPremerge, when set by a test, runs between an Upsert's premerge and its queueing.
	afterPremerge atomic.Pointer[func(attempt int)]

	// hookMu guards beforeSqlExec, which a test may set while the listener is already running.
	hookMu sync.RWMutex
	// beforeSqlExec, when set by a test, runs at the top of every SqlExec dispatch - the way a
	// test blocks one session's statement to prove other frames on the connection keep flowing
	// (kdb-spec-layer16 §12). Never set in production.
	beforeSqlExec func(msg wire.SqlExecMessage)
}

// SetBeforeSqlExecHookForTest installs a hook run at the top of every SqlExec dispatch, for
// tests that need to hold one statement open while other frames arrive on the same connection.
// Exported for tests in this package's own suite; never called in production.
func (s *KdbServerRuntime) SetBeforeSqlExecHookForTest(hook func(msg wire.SqlExecMessage)) {
	s.hookMu.Lock()
	s.beforeSqlExec = hook
	s.hookMu.Unlock()
}

func (s *KdbServerRuntime) beforeSqlExecHook() func(msg wire.SqlExecMessage) {
	s.hookMu.RLock()
	defer s.hookMu.RUnlock()
	return s.beforeSqlExec
}

// openConflictQueue opens rt's conflict queue, falling back to memory - with the reason logged -
// if the durable one cannot be read, rather than refusing to open the namespace over it.
func openConflictQueue(rt *embed.EmbeddedKdbRuntime) *peersync.ConflictQueue {
	if rt.DataRoot != "" && !rt.ReadOnly {
		q, err := peersync.NewConflictQueue(peersync.ConflictQueueDir(rt.DataRoot, rt.DefaultNamespace))
		if err == nil {
			return q
		}
		slog.Warn("replication conflict queue unreadable; keeping this session's conflicts in memory",
			"namespace", rt.DefaultNamespace, "error", err)
	}
	q, _ := peersync.NewConflictQueue("")
	return q
}

// NewKdbServerRuntime creates a server runtime with ref-count 1, wiring the transaction and SQL
// engines against rt's DAG/storage. rt.DAG must be a *dag.InMemoryCommitDag or a
// *embed.PersistingCommitDAG wrapping one (true of every runtime
// embed.OpenMemoryRuntime/OpenFileRuntime construct today); Commit/Query return an error
// otherwise rather than panicking.
func NewKdbServerRuntime(rt *embed.EmbeddedKdbRuntime) *KdbServerRuntime {
	var d *dag.InMemoryCommitDag
	var persister *embed.PersistingCommitDAG
	switch concrete := rt.DAG.(type) {
	case *dag.InMemoryCommitDag:
		d = concrete
	case *embed.PersistingCommitDAG:
		d = concrete.Delegate()
		persister = concrete
	}
	// One registry, shared by both engines. Commit and Upsert write documents into the same
	// namespace, so two registries would each be blind to the other's claims and neither would
	// be authoritative - a client could take an email through Upsert that Commit believed free.
	uniqueKeys := transaction.NewUniqueKeyRegistry()
	engineOpts := transaction.EngineOptions{UniqueKeys: uniqueKeys, Preconditions: true}
	s := &KdbServerRuntime{
		Runtime:           rt,
		TransactionEngine: transaction.NewEngineWithOptions(transaction.ConflictPolicyStrict, nil, engineOpts),
		UpsertEngine:      transaction.NewEngineWithOptions(transaction.ConflictPolicyLastWrite, nil, engineOpts),
		DocumentLocks:     transaction.NewLockManager(),
		UniqueKeys:        uniqueKeys,
		AuthEngine:        auth.AllowAll,
		dag:               d,
		persister:         persister,
		writeGate:         newWriteGate(DefaultMaxQueuedWrites),
		WriteTimeout:      DefaultWriteTimeout,
		NodeID:            ProcessNodeID(),
	}
	s.Conflicts = openConflictQueue(rt)
	// The SQL engine reads through the expiry filter, not the raw adapter - this is the one place
	// the read side of §9.5 is applied to SQL, since go/kdb/sql knows nothing about expiry.
	s.rebuildSQLEngine()
	s.refCount.Store(1)
	// Populate the registry from what is already on disk. A failure here is reported by
	// RebuildUniqueKeys' own caller, not swallowed - but it must not prevent the runtime from
	// being constructed: a namespace whose stored data already violates a unique constraint is
	// an operator problem to see and fix, and refusing to open the runtime at all would remove
	// every tool for fixing it. Writes that would compound the violation are still rejected,
	// because a duplicate present in the rebuild is a claimed key like any other.
	if err := s.RebuildUniqueKeys(); err != nil {
		s.UniqueKeyRebuildError = err
	}
	return s
}

// SQLEngine returns the engine SQL statements execute against. Safe for concurrent use with
// SetSQLIndexProvider.
func (s *KdbServerRuntime) SQLEngine() sql.Engine {
	s.sqlEngineMu.RLock()
	defer s.sqlEngineMu.RUnlock()
	return s.sqlEngine
}

// SetSQLIndexProvider installs (or, with nil, removes) the index provider the SQL engine plans
// and executes against - kdb-spec-layer16 §9.1/§9.3: MATCH, SIMILARITY and FUSE, indexed exact
// and range lookups, and, when the provider also implements sql.IndexDDLExecutor, CREATE INDEX /
// DROP INDEX. The engine is rebuilt around it, so this is safe to call while connections are
// live: statements already executing finish against the previous engine, the next one uses this.
func (s *KdbServerRuntime) SetSQLIndexProvider(provider sql.IndexProvider) {
	s.sqlEngineMu.Lock()
	s.sqlIndexProvider = provider
	s.sqlEngineMu.Unlock()
	s.rebuildSQLEngine()
}

// SQLIndexProvider returns the configured index provider, or nil when queries are full scans.
func (s *KdbServerRuntime) SQLIndexProvider() sql.IndexProvider {
	s.sqlEngineMu.RLock()
	defer s.sqlEngineMu.RUnlock()
	return s.sqlIndexProvider
}

// rebuildSQLEngine constructs the SQL engine over the expiry-filtering storage view and the
// current index provider.
func (s *KdbServerRuntime) rebuildSQLEngine() {
	s.sqlEngineMu.Lock()
	defer s.sqlEngineMu.Unlock()
	s.rebuildSQLEngineLocked()
}

// rebuildSQLEngineLocked is rebuildSQLEngine's body, for callers already holding sqlEngineMu.
// ReopenWith is the one: it swaps the runtime and the DAG and rebuilds the engine under a single
// hold, so no query can observe an engine built against the namespace that was just closed.
func (s *KdbServerRuntime) rebuildSQLEngineLocked() {
	store := &expiryHidingAdapter{Adapter: s.Runtime.Storage, runtime: s}
	if s.sqlIndexProvider == nil {
		// Deliberately NewEngine, not NewEngineWithIndexes(.., nil): a nil provider stored in a
		// non-nil interface would make the engine believe it has one.
		s.sqlEngine = sql.NewEngine(store, s.dag)
	} else {
		s.sqlEngine = sql.NewEngineWithIndexes(store, s.dag, s.sqlIndexProvider)
	}
	sql.SetAttachmentBlobs(s.sqlEngine, s.Runtime)
}

// SetSearchProvider installs (or, with nil, removes) the provider that serves SEARCH frames -
// kdb-spec-layer16 §11, Component 69. Safe to call at any time, including while connections are
// live: the next SEARCH uses the new provider. Until one is set every search is refused with
// ErrSearchNotConfigured (wire.ErrorCodeUnsupported).
func (s *KdbServerRuntime) SetSearchProvider(provider SearchProvider) {
	s.searchProviderMu.Lock()
	s.searchProvider = provider
	s.searchProviderMu.Unlock()
}

// SearchProvider returns the provider serving SEARCH frames, or nil when none is configured.
func (s *KdbServerRuntime) SearchProvider() SearchProvider {
	s.searchProviderMu.RLock()
	defer s.searchProviderMu.RUnlock()
	return s.searchProvider
}

// RebuildUniqueKeys repopulates the unique-key registry from the namespace's documents at the
// current head. Called at construction and again whenever the schema changes, since a migration
// that turns a field unique has to be validated against data written before the constraint
// existed.
func (s *KdbServerRuntime) RebuildUniqueKeys() error {
	if s.UniqueKeys == nil {
		return nil
	}
	head, err := s.Runtime.DAG.Head()
	if err != nil {
		return err
	}
	commit, ok := s.Runtime.DAG.GetCommit(head)
	if !ok {
		return nil
	}
	return s.rebuildUniqueKeysAt(commit.DocumentTreeHash)
}

// rebuildUniqueKeysAt is RebuildUniqueKeys from the documents of the tree treeHash rather than
// the head's: for a snapshot bootstrap, whose documents are claimed before main names them.
func (s *KdbServerRuntime) rebuildUniqueKeysAt(treeHash codec.Hash) error {
	if s.UniqueKeys == nil {
		return nil
	}
	return s.UniqueKeys.Rebuild(s.Runtime.DefaultNamespace, s.Runtime.Storage, treeHash, s.Schema())
}

// nextSessionOrdinal returns the next runtime-unique session ordinal.
func (s *KdbServerRuntime) nextSessionOrdinal() int64 { return sessionOrdinals.Add(1) }

// sessionOrdinals mints session ids unique across the whole process, not just one runtime. A
// connection can now hold sessions on several namespaces - each bound to its own runtime - in one
// session map, and two runtimes counting independently would both hand out "sess-1".
var sessionOrdinals atomic.Int64

// Schema returns the runtime's current schema (safe for concurrent use with SetSchema).
func (s *KdbServerRuntime) Schema() schema.KdbSchema {
	s.schemaMu.RLock()
	defer s.schemaMu.RUnlock()
	return s.Runtime.Schema
}

// SetSchema updates the runtime's schema, e.g. after a CREATE TABLE (safe for concurrent use
// with Schema).
func (s *KdbServerRuntime) SetSchema(sch schema.KdbSchema) {
	s.schemaMu.Lock()
	s.Runtime.Schema = sch
	s.schemaMu.Unlock()
	// The new schema may declare a field unique that was not before. The registry is keyed by
	// the schema's unique fields, so it has to be rebuilt against the new one - otherwise the
	// constraint would only bind documents written from now on, and every pre-existing duplicate
	// would stay invisible.
	if err := s.RebuildUniqueKeys(); err != nil {
		s.UniqueKeyRebuildError = err
	}
}

// SetSchemaChecked is SetSchema that refuses a schema whose unique constraints the existing data
// already violates, leaving the previous schema in place. This is the migration path: turning a
// field unique when two documents already share a value is a change that cannot be honored, and
// applying it anyway would leave the namespace permanently inconsistent with its own schema.
func (s *KdbServerRuntime) SetSchemaChecked(sch schema.KdbSchema) error {
	previous := s.Schema()
	s.schemaMu.Lock()
	s.Runtime.Schema = sch
	s.schemaMu.Unlock()
	if err := s.RebuildUniqueKeys(); err != nil {
		s.schemaMu.Lock()
		s.Runtime.Schema = previous
		s.schemaMu.Unlock()
		// Restore the registry to match the schema we just rolled back to, so a rejected
		// migration leaves no trace.
		if rebuildErr := s.RebuildUniqueKeys(); rebuildErr != nil {
			s.UniqueKeyRebuildError = rebuildErr
		}
		return err
	}
	s.UniqueKeyRebuildError = nil
	return nil
}

// SetWriteQueueCapacityForTest replaces the write gate with one of the given queue capacity -
// exported only for other packages' tests (e.g. go/kdb/client's end-to-end BUSY test) that need
// to deterministically fill the queue over a real wire connection; production code should use
// the constructor-provided default (DefaultMaxQueuedWrites) or set it via a future config surface
// rather than calling this directly.
func (s *KdbServerRuntime) SetWriteQueueCapacityForTest(maxQueued int) {
	s.writeGate = newWriteGate(maxQueued)
}

// AcquireWriteSlotForTest occupies one write-gate slot (queue or running) exactly as commitWith
// would, returning a release func - exported only for other packages' tests that need to drive
// the gate to capacity from outside this package. Blocks (respecting no deadline) until a queue
// slot is available; use a background goroutine plus a short sleep to occupy the running slot
// first if the test needs a queued (not just running) waiter.
func (s *KdbServerRuntime) AcquireWriteSlotForTest() (release func(), err error) {
	return s.writeGate.acquire(context.Background())
}

// AcquireWriteSlotWithContextForTest is AcquireWriteSlotForTest with a caller-supplied context,
// for tests that need a bounded wait instead of blocking forever.
func (s *KdbServerRuntime) AcquireWriteSlotWithContextForTest(ctx context.Context) (release func(), err error) {
	return s.writeGate.acquire(ctx)
}

// WriteQueueDepth is how many writers are queued or running on the write gate right now: 0
// means no write is in flight at all. Exported as a load signal for background work that would
// rather not contend with commits - the maintenance loop
// (embed.MaintenanceOptions.Busy) is the caller this exists for.
//
// A sample, not a reservation: the depth can change the instant after it is read, so a caller
// gets "the server was quiet a moment ago", which is the right granularity for deciding whether
// now is a good time to start a minutes-scale maintenance pass and the wrong one for anything
// that needs the server to *stay* quiet.
func (s *KdbServerRuntime) WriteQueueDepth() int {
	if s == nil || s.writeGate == nil {
		return 0
	}
	return s.writeGate.queueDepth()
}

// BeginDraining rejects every subsequent write immediately with *UnavailableError - the first
// step of an orderly shutdown (kdb-spec-layer13 Component 50): stop admitting new work before
// doing anything else, so nothing new can start while draining, flushing, and closing happen.
// Idempotent; does not affect reads, and does not itself wait for in-flight writes to finish -
// callers that need that should wait on their own tracking of outstanding commitWith calls, or
// rely on WriteTimeout to bound how long any of them can still be running.
func (s *KdbServerRuntime) BeginDraining() {
	s.draining.Store(true)
}

// IsDraining reports whether BeginDraining has been called - consulted by the admin endpoint's
// /readyz so load balancers stop routing to a server that is refusing new writes.
func (s *KdbServerRuntime) IsDraining() bool {
	return s.draining.Load()
}

// WaitForWritesToDrain blocks until every already-admitted write has finished (the write gate
// is empty) or timeout elapses, returning true if the gate quiesced in time. Call BeginDraining
// first - without it, new writes keep being admitted and this can never settle. Polling (10ms)
// rather than a broadcast keeps writeGate's acquire/release fast path untouched for the one
// call site that only runs once per process shutdown.
func (s *KdbServerRuntime) WaitForWritesToDrain(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if s.writeGate.quiesced() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Retain increments the reference count.
func (s *KdbServerRuntime) Retain() {
	s.refCount.Add(1)
}

// Release decrements the reference count; once it reaches zero, stops the memory guard and
// closes the underlying embedded runtime - flushing and sealing the active delta segment (see
// EmbeddedKdbRuntime.Close, kdb-spec-layer13 Component 47 §4.5). This is what makes an ordinary
// process shutdown (a service's SIGTERM handler calling Release, not just an orderly abort - see
// AbortWatchdog) actually reach that flush/seal path, rather than the process exiting with
// in-memory state never given the chance to leave the log in its cleanest, fastest-to-replay
// shape (still safe to skip entirely - a kill -9 relies on the same replay path succeeding
// without any of this having run - just slower on the next open).
func (s *KdbServerRuntime) Release() {
	if s.refCount.Add(-1) > 0 {
		return
	}
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.refCount.Load() > 0 {
		return
	}
	// The sweeper commits through this runtime; it has to be gone before storage closes.
	s.stopSweeper()
	if !s.sharedGovernance {
		s.memGuard.Stop()
	}
	if s.Runtime != nil {
		s.Runtime.Close()
	}
}

// SetMemoryLimit opts this runtime into memory-pressure backpressure with the default rescue
// reserve and scan row budget. Retained as the narrow form of SetMemoryBudget, which is what
// kdb-service calls.
func (s *KdbServerRuntime) SetMemoryLimit(limitBytes uint64, rejectFraction float64) {
	s.SetMemoryBudget(limitBytes, rejectFraction, DefaultRescueReserveBytes, DefaultScanRowBudget)
}

// SetMemoryBudget opts this runtime into kdb-spec-layer13 Component 48's memory admission: an
// operation reserves the bytes it is estimated to hold before it runs, and is rejected with a
// typed, actionable error if that reservation cannot be met. Pass limitBytes == 0 (the default,
// if this is never called) to disable entirely, restoring the pre-Component-48 behavior of
// admitting everything.
//
// rejectFraction is the fraction of limitBytes at which writes start being shed (the entry point
// of ZoneHigh; the other zones are positioned relative to it - see zoneFractionOfReject).
// reserveBytes is the rescue reserve held back for the abort sequence (§5.6), and scanRowBudget
// caps rows *examined* per scan (§5.2).
//
// Typically called once at startup with the deployment's known memory budget; safe to call again
// to change it, and safe to call concurrently with in-flight work - grants already issued against
// the previous Admission release against that same instance, since a Grant holds its own
// reference to the Admission that issued it.
func (s *KdbServerRuntime) SetMemoryBudget(limitBytes uint64, rejectFraction float64, reserveBytes int64, scanRowBudget int64) {
	s.memGuard.Stop()
	s.memGuard = NewMemoryGuard(limitBytes, rejectFraction)
	s.admission = NewAdmission(s.memGuard, reserveBytes, scanRowBudget)
}

// ShareGovernanceWith makes this runtime admit and shed work through primary's memory guard and
// grant pool rather than its own. One process has one memory budget: a namespace opened on demand
// beside the primary must draw on the same one, or its writes and scans would bypass admission
// entirely, and a guard per namespace would each measure the same process and trip together.
// The primary owns the guard; releasing this runtime does not stop it.
func (s *KdbServerRuntime) ShareGovernanceWith(primary *KdbServerRuntime) {
	if primary == nil || primary.memGuard == nil {
		return
	}
	s.memGuard.Stop()
	s.memGuard = primary.memGuard
	s.admission = primary.admission
	s.sharedGovernance = true
}

// Admission exposes the grant system, for metrics and tests. Nil when no budget is configured.
func (s *KdbServerRuntime) Admission() *Admission { return s.admission }

// MemoryZone reports the current pressure zone - ZoneNormal when no budget is configured.
func (s *KdbServerRuntime) MemoryZone() Zone { return s.memGuard.CurrentZone() }

// Commit authorizes every operation in tx against principal, then commits it via the
// transaction engine, serialized against concurrent commits to the same runtime (see commitMu).
// namespaceID is accepted for interface parity with the component spec's illustrative signature;
// this runtime is already scoped to one namespace via Runtime.DAG, so it is not otherwise
// consulted.
//
// Re-checking here, not just at the wire layer's SqlExec/TxCommit dispatch, is deliberate
// defense in depth (component 38 spec §5): a caller with its own path into Commit - bypassing
// the wire layer entirely - still gets checked, matching the Kotlin reference's
// AuthorizingTransactionEngine, which wraps TransactionEngine itself rather than relying on the
// wire host to remember to ask. AuthEngine defaults to auth.AllowAll, so this is a no-op for a
// server that hasn't opted into RBAC.
func (s *KdbServerRuntime) Commit(namespaceID string, tx document.Transaction, sessionID string, principal auth.Principal) (document.Commit, error) {
	_ = namespaceID
	_ = sessionID
	return s.commitWith(s.TransactionEngine, tx, principal)
}

// Upsert writes docID unconditionally in namespaceID via UpsertEngine (ConflictPolicyLastWrite),
// matching component 40 spec §3/§5's Upsert contract: no BaseVersion, never conflicts. A new
// document is stored exactly as supplied; an existing one is updated by a shallow root-level
// merge of jsonBody onto the stored body (document.Document.Merge), so a key jsonBody omits
// keeps its stored value.
//
// The merge reads the document at the head the write lands on, resolved at the front of the
// write gate where nothing else can move it - the way Cassandra applies a mutation to the
// partition as it is at that moment (AtomicBTreePartition) rather than to a snapshot taken
// earlier. Resolving the head before queueing, as this once did, merged a writer that had queued
// behind another onto the version before that one, and wrote back a body without the fields the
// writer ahead had just set; LAST_WRITE detects no conflicts, so nothing reported the loss.
//
// The merge itself is worked out before the gate, also as AtomicBTreePartition does it: build the
// update off the lock, then install it only if what it was built from is still current (there a
// compare-and-swap of the partition's root, here a comparison of the document's content hash at
// the gate front), else redo it under the lock. Reading the stored body, parsing both sides,
// re-encoding and validating were over half of what each write held the gate for; at the front
// only a hash lookup in the live tree remains when nothing else wrote the document meanwhile.
//
// On a document written often, merging onto head made the premerge stale whenever another
// Upsert of it was queued ahead - 18% of writes at update@32 on zipfian keys, each then merged
// again under the gate. So the premerge builds on the result of the Upsert of the same document
// queued ahead of it, when there is one (premerge, inFlight): current at the gate whenever that
// write commits as built. A premerge that is stale anyway is redone off the gate up to
// DefaultPremergeRetries times - the gate front hands the gate back (errStalePremerge) and the
// merge is rebuilt, then queued again: AtomicBTreePartition's retry. Only after that does the
// gate merge the patch itself, so a document no premerge keeps up with still keeps every field.
// All attempts share one deadline.
func (s *KdbServerRuntime) Upsert(namespaceID string, docID codec.UUID, jsonBody string, principal auth.Principal) (document.Commit, error) {
	txID, err := codec.RandomUUID()
	if err != nil {
		return document.Commit{}, err
	}
	tx := s.authored(document.Transaction{
		ID:         txID,
		Operations: []document.Op{document.WriteOp{DocID: docID, Patch: jsonBody}},
		Timestamp:  codec.TimestampNow(),
	})
	opts := txOptions{atHead: true, deadline: time.Now().Add(s.writeTimeout())}
	if s.coalescing() {
		if c, err, alone := s.upsertCoalesced(namespaceID, docID, jsonBody, tx, principal); !alone {
			return c, err
		}
	}
	return s.clientWrite(tx, func() (document.Commit, error) {
		for attempt := 0; ; attempt++ {
			c, err := s.upsertAttempt(namespaceID, docID, jsonBody, tx, principal, opts, attempt)
			if err != errStalePremerge {
				return c, err
			}
		}
	})
}

// upsertCoalesced is an Upsert's trip through a batch of writes committed together (W8),
// premerged and recorded in flight like any attempt. A premerge stale at the gate front is merged
// there, as shared work in the batch's one commit, rather than sent back. alone: the batch was
// rejected, and the caller commits the write by itself (upsertAttempt, which may retry).
func (s *KdbServerRuntime) upsertCoalesced(namespaceID string, docID codec.UUID, jsonBody string, tx document.Transaction, principal auth.Principal) (document.Commit, error, bool) {
	pre, flight, havePre := s.premerge(namespaceID, docID, jsonBody)
	committed := false
	if havePre {
		defer func() { s.inFlight.done(docID, flight, committed) }()
	}
	s.runAfterPremergeHook(0)
	w := &batchedWrite{tx: tx, docID: docID, bytes: len(jsonBody), op: func(headOK bool, headTree codec.Hash) document.Op {
		switch {
		case !havePre || !headOK:
			s.premerges.none.Add(1)
		case pre.stillCurrent(s, namespaceID, docID, headTree):
			s.premerges.current.Add(1)
			return document.WriteOp{DocID: docID, Patch: pre.body, Replace: true, Prevalidated: true}
		default:
			s.premerges.mergedAtGate.Add(1)
		}
		return document.WriteOp{DocID: docID, Patch: jsonBody}
	}}
	c, err, alone := s.commitCoalesced(w, principal)
	committed = !alone && err == nil
	return c, err, alone
}

// upsertAttempt is one trip of an Upsert through the write gate: the premerge, the queue, and at
// the front either the premerge installed, the patch merged under the gate, or - while retries
// remain - the gate handed back with errStalePremerge. The premerge leaves inFlight however the
// attempt ends, so a document's later Upserts never build on a write that is gone.
func (s *KdbServerRuntime) upsertAttempt(namespaceID string, docID codec.UUID, jsonBody string, tx document.Transaction, principal auth.Principal, opts txOptions, attempt int) (document.Commit, error) {
	pre, flight, havePre := s.premerge(namespaceID, docID, jsonBody)
	committed := false
	if havePre {
		defer func() { s.inFlight.done(docID, flight, committed) }()
	}
	s.runAfterPremergeHook(attempt)
	mayRetry := attempt < s.premergeRetryLimit()
	c, err := s.runTransaction(tx, principal, opts, func() (transactionResult, error) {
		live := tx
		head, commit, ok, err := s.Runtime.DAG.HeadCommit()
		if err != nil {
			return nil, err
		}
		live.BaseVersion = head
		switch {
		case !havePre || !ok:
			s.premerges.none.Add(1)
		case pre.stillCurrent(s, namespaceID, docID, commit.DocumentTreeHash):
			s.premerges.current.Add(1)
			live.Operations = []document.Op{document.WriteOp{DocID: docID, Patch: pre.body, Replace: true, Prevalidated: true}}
		case mayRetry:
			s.premerges.retried.Add(1)
			return nil, errStalePremerge
		default:
			s.premerges.mergedAtGate.Add(1)
		}
		return s.UpsertEngine.Commit(live, s.dag, s.Runtime.Storage, s.Schema(), nil, s.clientMessage(live))
	})
	committed = err == nil
	return c, err
}

// Replace writes jsonBody as the whole of docID in namespaceID - whatever was stored before - at the
// head the write lands on, and never conflicts (ConflictPolicyLastWrite, as Upsert). It is the
// write Upsert installs once its merge is worked out, offered directly: the body is checked to be
// a JSON object and its version hashed before the write gate (as Upsert's premerge does), so the
// gate front only checks the schema and installs it. The commit records an ordinary write of the
// body, exactly as an Upsert creating the document would.
func (s *KdbServerRuntime) Replace(namespaceID string, docID codec.UUID, jsonBody string, principal auth.Principal) (document.Commit, error) {
	if _, err := document.FromJSONWithID(docID, jsonBody); err != nil {
		return document.Commit{}, err
	}
	if preparer, ok := s.Runtime.Storage.(storage.VersionPreparer); ok {
		preparer.PrepareVersion(namespaceID, document.Document{ID: docID, JSON: jsonBody})
	}
	return s.writeAtHead([]document.Op{document.WriteOp{DocID: docID, Patch: jsonBody, Replace: true, Prevalidated: true}}, principal)
}

// Delete removes docID from namespaceID at the head the write lands on, and never conflicts.
// Deleting a document that is not there commits a delete of nothing, as a transaction would.
func (s *KdbServerRuntime) Delete(namespaceID string, docID codec.UUID, principal auth.Principal) (document.Commit, error) {
	_ = namespaceID
	return s.writeAtHead([]document.Op{document.DeleteOp{DocID: docID}}, principal)
}

// writeAtHead commits ops on whatever the head is at the front of the write gate, last write wins:
// Upsert's path for writes that need no merge.
func (s *KdbServerRuntime) writeAtHead(ops []document.Op, principal auth.Principal) (document.Commit, error) {
	txID, err := codec.RandomUUID()
	if err != nil {
		return document.Commit{}, err
	}
	tx := s.authored(document.Transaction{ID: txID, Operations: ops, Timestamp: codec.TimestampNow()})
	if len(ops) == 1 && s.coalescing() {
		w := &batchedWrite{tx: tx, docID: opDocID(ops[0]), bytes: transactionPayloadBytes(tx), op: singleOp(ops[0])}
		if c, err, alone := s.commitCoalesced(w, principal); !alone {
			return c, err
		}
	}
	return s.clientWrite(tx, func() (document.Commit, error) {
		return s.runTransaction(tx, principal, txOptions{atHead: true}, func() (transactionResult, error) {
			live := tx
			head, err := s.Runtime.DAG.Head()
			if err != nil {
				return nil, err
			}
			live.BaseVersion = head
			return s.UpsertEngine.Commit(live, s.dag, s.Runtime.Storage, s.Schema(), nil, s.clientMessage(live))
		})
	})
}

// premergedUpsert is an Upsert's result worked out ahead of the write gate: the whole document it
// would store, and the version of the document it was merged onto (absent for a new document).
type premergedUpsert struct {
	body   string
	source codec.Hash
	absent bool
}

// premerge resolves an Upsert before the gate and records it in inFlight, which the caller leaves
// with inFlight.done. ok is false when the gate should do the work as it always has: no DAG, a body
// that does not merge (the gate reports the error), or storage that cannot say which version a
// tree holds. The schema is still checked at the gate, against the schema as it is then; only the
// JSON-object check is not repeated.
//
// The merge is onto the version the document will have when this write reaches the gate, as far
// as can be told now: the result of the newest Upsert of it still in flight, if there is one -
// it is queued ahead of this one - else the version at head. On a document written often, every
// writer merging onto head while the writers ahead of it were still queued found its merge stale
// at the gate; built on the write ahead, it is current there whenever that write commits as built.
// Whether it is current is still decided at the gate front, by content hash, so building on a
// write that then fails or is redone only costs this one a retry.
func (s *KdbServerRuntime) premerge(namespaceID string, docID codec.UUID, patch string) (*premergedUpsert, *inFlightPremerge, bool) {
	hasher, isHasher := s.Runtime.Storage.(storage.DocumentHasher)
	if s.dag == nil || !isHasher {
		return nil, nil, false
	}
	_, commit, ok, err := s.Runtime.DAG.HeadCommit()
	if err != nil || !ok {
		return nil, nil, false
	}
	tree := commit.DocumentTreeHash
	source, found, resolved := hasher.DocumentHash(namespaceID, docID, tree)
	if !resolved {
		return nil, nil, false
	}
	pre := &premergedUpsert{body: patch}
	var base *document.Document
	ahead := s.inFlight.newest(docID)
	if ahead != nil {
		h, err := (document.Document{ID: docID, JSON: ahead.pre.body}).ContentHash()
		if err != nil {
			return nil, nil, false
		}
		base, pre.source = &document.Document{ID: docID, JSON: ahead.pre.body}, h
	} else if found {
		stored, err := s.Runtime.Storage.GetDocument(namespaceID, docID, tree)
		if err != nil || stored == nil {
			return nil, nil, false
		}
		base, pre.source = stored, source
	} else {
		pre.absent = true
	}
	if base == nil {
		if _, err := document.FromJSONWithID(docID, patch); err != nil {
			return nil, nil, false
		}
	} else {
		merged, err := base.Merge(patch)
		if err != nil {
			return nil, nil, false
		}
		pre.body = merged.JSON
	}
	// The version's hashing too: its content hash and Merkle leaf depend on nothing the gate
	// decides. (Cassandra keeps Merkle trees off the write path altogether and builds them at
	// repair time; KDB's commits name their tree, so the tree is updated per commit, but the
	// part of that update that is the version's own can be done here.)
	if preparer, ok := s.Runtime.Storage.(storage.VersionPreparer); ok {
		preparer.PrepareVersion(namespaceID, document.Document{ID: docID, JSON: pre.body})
	}
	return pre, s.inFlight.push(docID, pre, ahead), true
}

// stillCurrent reports whether the document the merge was built from is still the one tree holds.
func (p *premergedUpsert) stillCurrent(s *KdbServerRuntime, namespaceID string, docID codec.UUID, tree codec.Hash) bool {
	hasher, ok := s.Runtime.Storage.(storage.DocumentHasher)
	if !ok {
		return false
	}
	h, found, resolved := hasher.DocumentHash(namespaceID, docID, tree)
	if !resolved {
		return false
	}
	if p.absent {
		return !found
	}
	return found && h == p.source
}

// pinBaseTree keeps the document tree of commit base resolvable without a rebuild until the
// returned release runs, and returns a no-op release when it cannot: no DAG, an adapter with no
// bounded tree cache to pin in (anything memory-backed), or a commit this runtime does not hold.
// A missing pin costs a rebuild, never correctness - see storage.TreePinner.
//
// The release is idempotent, so it is safe to defer and also call explicitly.
func (s *KdbServerRuntime) pinBaseTree(base codec.Hash) (release func()) {
	noop := func() {}
	if s.dag == nil {
		return noop
	}
	pinner, ok := s.Runtime.Storage.(storage.TreePinner)
	if !ok {
		return noop
	}
	commit, found := s.dag.GetCommit(base)
	if !found {
		return noop
	}
	treeHash := commit.DocumentTreeHash
	pinner.PinTree(treeHash)
	var once sync.Once
	return func() { once.Do(func() { pinner.UnpinTree(treeHash) }) }
}

// Replay applies tx directly on top of the current head, ignoring tx.BaseVersion - the Mode 2
// (write-back stream) counterpart to Commit, backing TransactionReplay (kdb-spec.md §8.5/§8.1's
// Mode 2 definition). A write-back client has no independent local DAG to anchor optimistic
// concurrency on, so unlike Commit there is no "did anything change since I read?" check -
// matches transaction.Engine.Replay's own base==baseline==target==replayTarget shape (Kotlin's
// DefaultTransactionEngine.replay is identical), and mirrors Kotlin's own
// SqlWireHost.handleTransactionReplay/KdbServerRuntime.replay, which always replays onto
// whatever the current head is at call time, computed by the caller (see wire_listen.go's
// handleTransactionReplay) rather than trusting a client-supplied target.
func (s *KdbServerRuntime) Replay(namespaceID string, tx document.Transaction, replayTarget codec.Hash, principal auth.Principal) (document.Commit, error) {
	_ = namespaceID
	return s.replayWith(s.TransactionEngine, tx, replayTarget, principal)
}

func (s *KdbServerRuntime) commitWith(engine transaction.Engine, tx document.Transaction, principal auth.Principal) (document.Commit, error) {
	tx = s.authored(tx)
	return s.clientWrite(tx, func() (document.Commit, error) {
		return s.runTransaction(tx, principal, txOptions{}, func() (transactionResult, error) {
			return engine.Commit(tx, s.dag, s.Runtime.Storage, s.Schema(), nil, s.clientMessage(tx))
		})
	})
}

// clientWrite runs a client's write. On a write-back projection it is serialized with the
// projection's other writers and, once committed, joins the writes waiting to go to the source.
func (s *KdbServerRuntime) clientWrite(tx document.Transaction, run func() (document.Commit, error)) (document.Commit, error) {
	if !s.writeBackOn() {
		return run()
	}
	st := &s.writeBack
	st.mu.Lock()
	defer st.mu.Unlock()
	c, err := run()
	if err != nil {
		// A write can fail after reaching the DAG (durability, indexes); the DAG is the truth.
		st.loaded = false
		return c, err
	}
	w, ok, werr := s.pendingWrite(c)
	if werr != nil {
		// The commit landed; its pending write is read from the DAG again on the next load.
		st.loaded = false
		return c, nil
	}
	if ok && st.loaded {
		st.pending = append(st.pending, w)
	}
	return c, nil
}

// clientMessage is the message a client commit carries. Called under the write gate.
func (s *KdbServerRuntime) clientMessage(tx document.Transaction) string {
	if s.writeBackOn() {
		return s.localWriteMessage(tx)
	}
	return s.commitMessage()
}

func (s *KdbServerRuntime) replayWith(engine transaction.Engine, tx document.Transaction, replayTarget codec.Hash, principal auth.Principal) (document.Commit, error) {
	tx = s.authored(tx)
	return s.clientWrite(tx, func() (document.Commit, error) {
		return s.runTransaction(tx, principal, txOptions{}, func() (transactionResult, error) {
			return engine.Replay(tx, s.dag, s.Runtime.Storage, s.Schema(), replayTarget, s.clientMessage(tx))
		})
	})
}

// authored stamps this node as tx's author. The commit records where it was made - the thing
// peers, conflict reports and audits need - rather than whatever a client put there, which was a
// fresh random UUID per write and so identified nothing.
func (s *KdbServerRuntime) authored(tx document.Transaction) document.Transaction {
	if s.NodeID != (codec.UUID{}) {
		tx.AuthorNodeID = s.NodeID
	}
	return tx
}

type transactionResult = transaction.TransactionResult

// txOptions are the per-call knobs runTransaction's three public callers do not need but the
// runtime's own internal commits (the expiry sweeper) do.
type txOptions struct {
	// system marks a commit the runtime makes on its own behalf; RBAC is not consulted, because
	// there is no grant that could describe "the server enforcing its own policy". Only set from
	// inside this package, never from a principal a client presented. The commit message travels
	// with the engine call the caller builds, not here.
	system bool
	// atHead marks a transaction that takes its base version at the front of the write gate
	// (Upsert): there is no earlier base for the queue wait to pin.
	atHead bool
	// deadline, when set, is when the caller stops waiting for the gate, in place of WriteTimeout
	// from now: an Upsert that queues again after a stale premerge keeps its first deadline.
	deadline time.Time
}

// writeTimeout is how long a writer may wait for the write gate.
func (s *KdbServerRuntime) writeTimeout() time.Duration {
	if s.WriteTimeout > 0 {
		return s.WriteTimeout
	}
	return DefaultWriteTimeout
}

// runTransaction holds every cross-cutting concern Commit/Upsert/Replay share (draining,
// memory-pressure rejection, authorization, the writeGate's serialization+timeout+backpressure,
// and persisting a successful result) - call does only the one thing that differs between them:
// which transaction.Engine method to invoke and with what target.
func (s *KdbServerRuntime) runTransaction(tx document.Transaction, principal auth.Principal, opts txOptions, call func() (transactionResult, error)) (document.Commit, error) {
	// Checked in cheapest-first order, before authorization or taking the write gate: a server
	// shedding load should do as little work per rejected request as possible, and a rejection
	// reason "closer to the front" (shutting down entirely) makes every later check moot anyway.
	if err := s.admitWrite(tx, principal, opts.system); err != nil {
		return document.Commit{}, err
	}
	if s.dag == nil {
		return document.Commit{}, fmt.Errorf("kdb server: commit requires an InMemoryCommitDag (or a wrapper exposing one), got %T", s.Runtime.DAG)
	}
	// The base version has to survive the queue, not just the commit. It was resolved by the
	// caller before this call and is not consulted until transaction.Engine.Commit runs at the
	// front of the write gate, which can be a long way behind up to DefaultMaxQueuedWrites other
	// writers - and Commit hard-fails with BaseNotFoundError if it has been reclaimed by then.
	// Nothing else roots it: a base version is not a branch head. (Replay needs no equivalent -
	// it ignores tx.BaseVersion and targets the live head, which is a branch head already.)
	if !opts.atHead {
		defer s.dag.Pin(tx.BaseVersion)()
	}
	// The base version's *tree* has to survive the same window, and for a sharper reason than
	// the commit does. Keeping the commit only keeps Commit from hard-failing; keeping the tree
	// is what stops the schema phase rebuilding it, once per operation, on the commit path.
	//
	// Best-effort here on purpose: a client-supplied BaseVersion can name a tree that was
	// evicted long before this call, and no pin can retroactively make it resident. Callers
	// that resolve their own base from head before queueing (the system writes in meta.go and
	// expiry.go) pin it at that moment instead, which is the only point at which the tree is
	// certain to still be there. This one then nests harmlessly on top; tree pins are counted.
	// Upsert has no such base: it reads the live head at the gate front (opts.atHead).
	if !opts.atHead {
		defer s.pinBaseTree(tx.BaseVersion)()
	}
	deadline := opts.deadline
	if deadline.IsZero() {
		deadline = time.Now().Add(s.writeTimeout())
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	// Reserve the memory this commit is estimated to hold, for as long as it holds it. Held
	// across the whole of runTransaction - including PersistAsync's durability wait - because
	// that is genuinely how long the commit occupies memory; releasing at the write gate instead
	// would let the next writer be admitted against capacity this one has not actually given
	// back yet, which is the exact over-admission the grant system exists to prevent.
	grant, err := s.admission.Acquire(ctx, ClassWrite, transactionPayloadBytes(tx))
	if err != nil {
		return document.Commit{}, err
	}
	defer grant.Release()

	release, err := s.writeGate.acquire(ctx)
	if err != nil {
		return document.Commit{}, err
	}
	// The gate is released explicitly on the success path, as soon as this
	// commit's position in the delta log is fixed - see below. releaseOnce
	// keeps the deferred release (which covers every other path) from
	// double-releasing the gate's semaphore.
	var releaseOnce sync.Once
	releaseNow := func() { releaseOnce.Do(release) }
	defer releaseNow()
	return s.commitAtGateFront(tx, call, releaseNow)
}

// commitAtGateFront is runTransaction's work at the front of the write gate, which the caller
// holds: index preparation, the engine call, and - on success - queueing the commit for
// durability, releasing the gate (releaseNow) as soon as its log position is fixed, then waiting
// for it to be durable and notifying. Shared with CommitImmediate, whose transaction is only
// known once it holds the gate.
func (s *KdbServerRuntime) commitAtGateFront(tx document.Transaction, call func() (transactionResult, error), releaseNow func()) (document.Commit, error) {
	// Index extraction and validation happen before the commit lands (Component 68): a value
	// the indexes cannot accept rejects the transaction here, rather than leaving index state
	// disagreeing with the documents it describes.
	preparedIndexes, indexProvider, err := s.prepareIndexes(tx)
	if err != nil {
		return document.Commit{}, err
	}

	result, err := call()
	if err != nil {
		return document.Commit{}, err
	}
	switch r := result.(type) {
	case transaction.ResultSuccess:
		// Which documents it wrote, for the immediate UPDATEs queued behind it (changeLog).
		if s.changesWanted.Load() {
			s.changes.record(r.Commit)
		}
		// Applied under the gate so index state advances in commit order. The hints ride along
		// on the commit for replication.
		if indexProvider != nil {
			stored, err := indexProvider.preparedForStored(tx.Operations, preparedIndexes, r.Commit.Operations)
			if err != nil {
				return document.Commit{}, err
			}
			hints, err := indexProvider.commitToIndexes(stored, r.Commit.Hash)
			if err != nil {
				return document.Commit{}, err
			}
			_ = hints
		}
		// Queueing happens under the gate because queue order is delta-log
		// order, and two commits racing to enqueue would desync the log from
		// the DAG's actual commit order. Waiting for the write to reach disk
		// does not: once queued, this commit's position is fixed, so the gate
		// can go to the next writer while this one's fsync is still in flight.
		// That is what lets concurrent commits share a single fsync instead of
		// each paying a full physical sync in strict sequence.
		var waitDurable func() error
		if s.persister != nil {
			waitDurable, err = s.persister.PersistAsync(r.Commit)
			if err != nil {
				return document.Commit{}, err
			}
		}
		releaseNow()
		if indexProvider != nil {
			// The stores' bookkeeping, now that the next writer can have the gate: overlapped
			// with this commit's wait for its sync.
			indexProvider.maintain()
		}
		if waitDurable != nil {
			if err := waitDurable(); err != nil {
				return document.Commit{}, err
			}
		}
		if s.CommitListener != nil {
			s.CommitListener(s.Runtime.DefaultNamespace, r.Commit)
		}
		s.notifyHeadWatchers()
		return r.Commit, nil
	case transaction.ResultConflict:
		// Sampled here, at the moment of failure, rather than when the response is shaped: the
		// queue depth that made this transaction's base version stale is the one standing right
		// now, and it can have changed by the time the frame is written.
		return document.Commit{}, &ConflictError{Report: r.Report, RetryAfterMs: s.conflictRetryAfterMs()}
	case transaction.ResultSchemaError:
		return document.Commit{}, &SchemaError{Violations: r.Violations}
	case transaction.ResultAborted:
		return document.Commit{}, r.Cause
	default:
		return document.Commit{}, fmt.Errorf("kdb server: unrecognized transaction result %T", result)
	}
}

// admitWrite is the cheapest-first front of every write path: refusals that need no gate, no
// memory and no look at the data. Shared by runTransaction and NamespaceSet, so a cross-namespace
// participant is refused for exactly the reasons a single-namespace commit would be.
func (s *KdbServerRuntime) admitWrite(tx document.Transaction, principal auth.Principal, system bool) error {
	// Checked in cheapest-first order, before authorization or taking the write gate: a server
	// shedding load should do as little work per rejected request as possible, and a rejection
	// reason "closer to the front" (shutting down entirely) makes every later check moot anyway.
	if s.draining.Load() {
		return &UnavailableError{Reason: "server is shutting down"}
	}
	// A read-only runtime has no WAL and no delta writer at all, so a write that got this far
	// would fail deep in the storage engine with an error naming a missing component rather than
	// the actual reason. Refused at the front, in the same cheapest-first spirit as draining.
	if err := s.Runtime.AssertWritable(); err != nil {
		return err
	}
	if err := s.checkDocumentValues(tx); err != nil {
		return err
	}
	if err := s.fenceErr(); err != nil {
		return err
	}
	if s.ProjectionOf != "" && !system {
		if err := s.admitProjectionWrite(tx); err != nil {
			return err
		}
	}
	if !system {
		if err := s.admitHome(); err != nil {
			return err
		}
	}
	if !system {
		if err := s.authorizeOperations(tx, principal); err != nil {
			return err
		}
	}
	return nil
}

// fence refuses every later write with cause. Idempotent; the first cause is kept.
func (s *KdbServerRuntime) fence(cause error) {
	s.fenced.CompareAndSwap(nil, &cause)
}

// fenceErr is the reason this runtime refuses writes, or nil.
func (s *KdbServerRuntime) fenceErr() error {
	if p := s.fenced.Load(); p != nil {
		return *p
	}
	return nil
}

// GetDocument reads docID's current JSON at the DAG's current head, or (nil, false, nil) if it
// doesn't exist. Backs component 40's GetJSON - a direct point lookup, not expressible as SQL
// today (no WHERE-by-document-identity predicate; see wire_listen.go's handleDocumentGet).
// treeSizeAt returns the namespace document count at the given commit - O(1) via the document
// tree's tracked size. This is the single strongest pre-execution predictor of a scan's cost,
// and it is already resolved on every read path; 0 when the commit or tree is missing (the
// query itself will surface that as a real error).
func (s *KdbServerRuntime) treeSizeAt(head codec.Hash) int {
	commit, ok := s.Runtime.DAG.GetCommit(head)
	if !ok {
		return 0
	}
	tree, ok := s.Runtime.DAG.GetDocumentTree(commit.DocumentTreeHash)
	if !ok {
		return 0
	}
	return tree.Size()
}

func (s *KdbServerRuntime) GetDocument(namespaceID string, docID codec.UUID) (json string, commitHex string, found bool, err error) {
	doc, commitHex, found, err := s.GetDocumentFull(namespaceID, docID)
	return doc.JSON, commitHex, found, err
}

// GetDocumentFull is GetDocument returning the whole document, its value included.
func (s *KdbServerRuntime) GetDocumentFull(namespaceID string, docID codec.UUID) (document.Document, string, bool, error) {
	// One HeadCommit rather than Head + GetCommit: those were two RLock/RUnlock pairs on the
	// DAG's shared RWMutex, i.e. four atomic read-modify-writes on one cache line for a read
	// that mutates nothing - measured at 40% of all CPU samples under 1024 concurrent
	// readers, and the reason aggregate read throughput was *below* single-threaded
	// (docs/benchmarks/workload-matrix.md, Finding 2). HeadCommit is one atomic load, and it
	// additionally guarantees head and commit describe the same instant.
	head, commit, ok, err := s.Runtime.DAG.HeadCommit()
	if err != nil {
		return document.Document{}, "", false, err
	}
	if !ok {
		return document.Document{}, "", false, fmt.Errorf("kdb server: head commit %s missing", head.Hex())
	}
	doc, err := s.Runtime.Storage.GetDocument(namespaceID, docID, commit.DocumentTreeHash)
	if err != nil {
		return document.Document{}, "", false, err
	}
	if doc == nil {
		return document.Document{}, head.Hex(), false, nil
	}
	// Reads at head honour document expiry between sweeps (kdb-spec-layer16 §9.5): an expired
	// document is reported absent exactly as if the sweeper had already deleted it.
	if s.isExpiredAtHead(doc.JSON) {
		return document.Document{}, head.Hex(), false, nil
	}
	return *doc, head.Hex(), true, nil
}

// authorizeOperations checks every op in tx against principal via s.AuthEngine.Authorizer,
// matching kdb-auth-store's AuthorizingTransactionEngine.kt: a per-document write/delete check
// for each operation, not just one check for the transaction as a whole.
func (s *KdbServerRuntime) authorizeOperations(tx document.Transaction, principal auth.Principal) error {
	authorizer := s.AuthEngine.Authorizer()
	for _, op := range tx.Operations {
		var action auth.Action
		switch o := op.(type) {
		case document.WriteOp:
			action = auth.DocumentWriteAction{Namespace: s.Runtime.DefaultNamespace, DocID: o.DocID.String()}
		case document.DeleteOp:
			action = auth.DocumentDeleteAction{Namespace: s.Runtime.DefaultNamespace, DocID: o.DocID.String()}
		case document.AttachmentPutOp:
			// An attachment is part of its document: changing it takes the document's write
			// permission - there is no separate attachment ACL.
			action = auth.DocumentWriteAction{Namespace: s.Runtime.DefaultNamespace, DocID: o.DocID.String()}
		case document.AttachmentDeleteOp:
			action = auth.DocumentWriteAction{Namespace: s.Runtime.DefaultNamespace, DocID: o.DocID.String()}
		default:
			continue
		}
		if err := authorizer.Authorize(context.Background(), principal, action); err != nil {
			return &AuthorizationError{Cause: err}
		}
	}
	return nil
}

// AuthorizationError wraps an RBAC denial at commit time, distinct from a conflict (component 38
// spec §6).
type AuthorizationError struct {
	Cause error
}

func (e *AuthorizationError) Error() string { return "authorization denied: " + e.Cause.Error() }
func (e *AuthorizationError) Unwrap() error { return e.Cause }

// ConflictError wraps a transaction engine conflict report, matching the wire-level
// ConflictReport message type (component 38 spec §6).
type ConflictError struct {
	Report kdberr.ConflictReport
	// RetryAfterMs is how long the server suggests waiting before re-reading and retrying,
	// computed at the moment of failure from live write-gate pressure and jittered per response
	// (conflictRetryAfterMs). It travels with the error so that every path which turns a
	// conflict into a wire response - classifyError, and the two ConflictReportMessage call
	// sites in wire_listen.go - reports the same number from one source rather than each
	// inventing its own.
	RetryAfterMs int
}

func (e *ConflictError) Error() string {
	return "conflict: transaction " + e.Report.TransactionID + " base " + e.Report.BaseHash + " vs target " + e.Report.TargetHash
}

// SchemaError wraps schema/preflight violations from a failed commit (component 38 spec §6).
type SchemaError struct {
	Violations []transaction.OperationViolation
}

func (e *SchemaError) Error() string {
	if len(e.Violations) == 0 {
		return "schema violation"
	}
	// Name what actually failed. "3 operation(s) rejected" tells a client nothing it can act on -
	// a unique-value collision and a malformed payload need entirely different responses, and
	// both used to arrive as the same sentence.
	var parts []string
	for _, v := range e.Violations {
		for _, fv := range v.Violations {
			detail := fv.ViolationType.String()
			if fv.FieldName != "" {
				detail = fv.FieldName + ": " + detail
			}
			if fv.Detail != "" {
				detail += " (" + fv.Detail + ")"
			}
			parts = append(parts, fmt.Sprintf("op %d: %s", v.OpIndex, detail))
		}
	}
	if len(parts) == 0 {
		return fmt.Sprintf("schema violation: %d operation(s) rejected", len(e.Violations))
	}
	return "schema violation: " + strings.Join(parts, "; ")
}

// HasUniqueViolation reports whether any rejected operation collided with a unique constraint,
// which callers classify differently from an ordinary schema problem.
func (e *SchemaError) HasUniqueViolation() bool {
	for _, v := range e.Violations {
		for _, fv := range v.Violations {
			if fv.ViolationType == kdberr.UniqueConstraint {
				return true
			}
		}
	}
	return false
}

// ServerRuntimeRegistry holds shared server runtimes by key.
type ServerRuntimeRegistry struct {
	mu       sync.Mutex
	runtimes map[string]*KdbServerRuntime
}

// NewServerRuntimeRegistry returns an empty registry.
func NewServerRuntimeRegistry() *ServerRuntimeRegistry {
	return &ServerRuntimeRegistry{runtimes: make(map[string]*KdbServerRuntime)}
}

// GetOrOpen returns an existing runtime or opens a new one, retaining a reference for the
// caller either way - every successful call must be balanced by exactly one Release(key).
func (r *ServerRuntimeRegistry) GetOrOpen(key string, open func() (*KdbServerRuntime, error)) (*KdbServerRuntime, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rt, ok := r.runtimes[key]; ok {
		rt.Retain()
		return rt, nil
	}
	rt, err := open()
	if err != nil {
		return nil, err
	}
	// NewKdbServerRuntime already starts refCount at 1 - that single implicit reference is this
	// first caller's own, so no additional Retain() belongs here. The previous code retained
	// twice on top of it (refCount 3 for the first caller, 2 for every later cache-hit caller),
	// so Release could never actually bring a runtime's refCount to zero.
	r.runtimes[key] = rt
	return rt, nil
}

// Release releases a registry entry reference. Once the last outstanding reference is released
// (refCount reaches zero - see KdbServerRuntime.Release, which also closes the underlying
// runtime at that point), the entry is removed from the registry so a later GetOrOpen for the
// same key reopens fresh rather than reusing an already-closed, zero-refCount instance.
func (r *ServerRuntimeRegistry) Release(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rt, ok := r.runtimes[key]
	if !ok {
		return
	}
	rt.Release()
	if rt.refCount.Load() <= 0 {
		delete(r.runtimes, key)
	}
}

// ProjectionReadOnlyError refuses a write to a filtered projection: its content is the source's,
// so a write belongs on the source, and reaches the projection from there.
type ProjectionReadOnlyError struct {
	Namespace, Source string
}

func (e *ProjectionReadOnlyError) Error() string {
	return fmt.Sprintf("namespace %s is a read-only projection of %s; write to %s instead", e.Namespace, e.Source, e.Source)
}

// SqlAutoCommit reports whether SQL autocommit is on: a DML statement outside a transaction, on
// a session in autocommit mode (how a session starts) or sent with
// wire.SqlExecMessage.AutoCommit, is committed by its own request. On by default. Off, every
// statement is buffered until COMMIT or TX_COMMIT, SET AUTOCOMMIT = ON is refused and
// wire.WireFeatureSqlAutoCommit is not acked - the behaviour before autocommit existed.
func (s *KdbServerRuntime) SqlAutoCommit() bool { return !s.sqlAutoCommitOff.Load() }

// SetSqlAutoCommit switches SQL autocommit on or off for connections that handshake from then
// on. A connection already open keeps what its handshake agreed, since its client relies on it.
func (s *KdbServerRuntime) SetSqlAutoCommit(on bool) { s.sqlAutoCommitOff.Store(!on) }

// DefaultMaxResultRows is the default bound on rows in one SQL reply.
const DefaultMaxResultRows = 10_000

// MaxResultRows is the most rows a SELECT may return. A query whose result is larger fails with
// RESOURCE_EXHAUSTED rather than being cut short (sql.ResultRowLimitError). It bounds the reply
// and the memory the admission cost model grants for it; it does not bound scan work, which is
// ScanRowBudget's job.
func (s *KdbServerRuntime) MaxResultRows() int {
	if n := s.maxResultRows.Load(); n > 0 {
		return int(n)
	}
	return DefaultMaxResultRows
}

// SetMaxResultRows changes the bound; n <= 0 restores the default.
func (s *KdbServerRuntime) SetMaxResultRows(n int) {
	if n <= 0 {
		n = DefaultMaxResultRows
	}
	s.maxResultRows.Store(int64(n))
}
