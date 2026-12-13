package embed

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/storage"
	storio "github.com/limidus/kdb/go/kdb/storage/io"
	s3io "github.com/limidus/kdb/go/kdb/storage/io/s3"
)

// FileRuntimeOptions configures file-backed embedded runtime storage.
type FileRuntimeOptions struct {
	// S3 enables an S3-compatible replica tier (LocalStack, MinIO, or AWS).
	// When nil, S3 is loaded from environment via s3io.ConfigFromEnv if set.
	S3 *s3io.Config
	// S3Archive enables an S3-compatible *archive* tier, which is not the same thing as the
	// replica above and is configured separately because it does a different job.
	//
	// A replica mirrors the primary including its deletions. An archive mirrors writes and never
	// deletions, so it keeps what the primary reclaims - which is what turns a history=none
	// compaction from destruction of the commits into eviction from local disk. Point it at a
	// different bucket or prefix from the replica: they will hold different things by design, and
	// sharing a location would have the replica's deletions remove what the archive is retaining.
	//
	// When nil, loaded from KDB_S3_ARCHIVE_BUCKET and friends via s3io.ArchiveConfigFromEnv.
	S3Archive *s3io.Config
	// ArchiveBlobs replaces the object store the archive writes to. A test seam: it lets the
	// archive be exercised end to end against s3io.NewMemoryBlobStore rather than against a real
	// bucket, which is the difference between the restore path being tested and being asserted
	// about. Ignored unless S3Archive is set.
	ArchiveBlobs s3io.BlobStore
	// ReplicationPolicy controls whether replica failures fail the operation.
	ReplicationPolicy storio.ReplicationPolicy

	// Storage is the engine tuning this runtime opens with. The zero value is
	// the previous hardcoded behavior (DurabilitySync, CompressionZSTD), so
	// callers that don't care can leave it alone.
	Storage StorageOptions

	// ReadOnly opens the data directory for reading only, under a *shared* directory lock, so
	// several reader processes can attach at once alongside (but never during) a single writer's
	// exclusive hold. The runtime creates no WAL and no delta segment writer, and every write
	// path on it returns ErrReadOnly rather than failing somewhere deeper.
	//
	// Requires flock(2), so unix only - see acquireDirLockShared. A read-only runtime observes
	// the writer's commits as of the moment it opened; call Refresh to pick up newer ones.
	ReadOnly bool

	// DocumentValueMaxBytes turns document values on (docs/kdb-document-value-and-batch-get-design.md)
	// and caps each one: a write whose value is longer is refused. 0 leaves them off for a
	// namespace that never had them. Turning them on records the namespace's "document-values"
	// feature, after which builds that do not know values refuse to open it; it cannot be turned
	// off again, and a namespace that has the feature keeps reading its values with any cap.
	// At most MaxDocumentValueBytes.
	DocumentValueMaxBytes int

	// forceHistoryStrategy skips the check that a namespace is being
	// opened as what it was built as. Reserved for
	// MigrateHistoryStrategy, which holds the exclusive maintenance lock
	// and is in the middle of making the marker true.
	forceHistoryStrategy bool

	// alreadyLocked says the caller already holds this data directory's
	// exclusive maintenance lock, so this open must not try to take it
	// again - flock would refuse a second acquisition, even from the
	// process holding it. Reserved for MigrateHistoryStrategy, which locks
	// the directory and then needs a runtime inside that lock.
	alreadyLocked bool
}

// StorageOptions carries the storage-engine settings a caller may override.
// Kept separate from the engine's own storage.StorageEngineConfig because that
// struct also holds wiring (the IO shim) that OpenFileRuntime owns and callers
// must not set.
type StorageOptions struct {
	// MemoryBudgetBytes caps the hot tier this runtime may hold in memory; on
	// a Host, it is the pool the host's namespaces divide. A positive value is
	// taken as given and belongs to this runtime or host alone.
	//
	// Zero draws from the process's default pool: DefaultMemoryBudgetBytes, a
	// sixteenth of the memory the process may use, between 64 MiB and
	// 256 MiB, divided among every default-sized store open in the process
	// rather than taken by each. Set it to bound KDB to a figure the
	// application chose, or to give a store a cache of its own.
	MemoryBudgetBytes int64

	// Durability decides how much of the write-out a commit waits for. Zero
	// value is storage.DurabilitySync.
	Durability storage.Durability
	// Compression is the codec newly-written frames use. Zero value means
	// "unset" and resolves to storage.CompressionZSTD; the v2 page format
	// records the codec per frame, so changing this leaves existing segments
	// readable.
	Compression *storage.CompressionCodec
	// AsyncSyncIntervalMillis is the background sync period under
	// storage.DurabilityAsync. Zero uses the engine default.
	AsyncSyncIntervalMillis int64
	// HistoryStrategy selects how this namespace serves reads at
	// historical commits - see storage.HistoryStrategy. The zero value
	// means "whatever this namespace already is", which is what any
	// caller that does not care should pass; a value that disagrees with
	// the namespace's recorded strategy is refused at open rather than
	// silently ignored, because the two leave different things on disk.
	HistoryStrategy storage.HistoryStrategy

	// HistoryMode selects how long this namespace keeps the past - see
	// storage.HistoryMode. The zero value means "whatever this namespace
	// already is". Like HistoryStrategy, a value that disagrees with the
	// namespace's recorded mode is refused at open rather than silently
	// ignored, because the two do not leave the same bytes on disk.
	HistoryMode storage.HistoryMode
	// Retain bounds how much of the past storage.HistoryModeNone keeps.
	// Ignored under HistoryModeFull, which keeps everything. The zero
	// value resolves to storage.DefaultRetentionDuration.
	Retain storage.RetentionWindow

	// DocumentCacheBytes caps how many bytes of document versions stay
	// resident before the oldest are evicted and re-read on demand. Zero
	// takes half the hot-tier budget. Raising it trades memory for fewer
	// cold reads; lowering it, the reverse.
	DocumentCacheBytes int64
	// BoundedLiveBodies: see storage.StorageEngineConfig.BoundedLiveBodies. FileRuntimeOptionsFromEnv
	// turns it on unless KDB_BOUNDED_LIVE_BODIES=off; the zero value here is off.
	BoundedLiveBodies bool
	// LargeCommitBodyBytes: see storage.StorageEngineConfig.LargeCommitBodyBytes. Zero is the
	// default threshold (16 KiB); negative turns filing bodies by value off.
	// FileRuntimeOptionsFromEnv reads KDB_LARGE_COMMIT_BODY_BYTES.
	LargeCommitBodyBytes int64
	// DocumentCopies: see storage.StorageEngineConfig.DocumentCopies - trade disk for read CPU,
	// switchable between opens. FileRuntimeOptionsFromEnv reads KDB_DOCUMENT_COPIES (on/off).
	DocumentCopies bool
	// CoalescedWrites: see storage.StorageEngineConfig.CoalescedWrites. Set it with the server
	// runtime's CoalesceWrites, so documents written in batches are read without their batch.
	// FileRuntimeOptionsFromEnv reads KDB_COALESCE_WRITES, the service's own switch.
	CoalescedWrites bool
	// CommitOpsBytes caps how many bytes of commit operations the DAG
	// keeps resident. Zero takes a quarter of the hot-tier budget.
	CommitOpsBytes int64
	// HistoryTreeCacheBytes caps how many bytes of historical document
	// trees stay resident before the least recently used are evicted and
	// obtained again on demand. Zero takes a quarter of the hot-tier
	// budget. The current tree is not subject to it.
	HistoryTreeCacheBytes int64
	// DeltaMaxSegmentBytes caps the active delta segment, after which the
	// writer seals it and starts the next one. It matters beyond file
	// tidiness: retention only ever reclaims *sealed* segments, so without
	// rotation a process that never restarts holds every commit it has made
	// in one segment truncation is required to leave alone. Zero uses
	// delta.DefaultDeltaMaxSegmentBytes (64 MiB).
	DeltaMaxSegmentBytes int64

	// TreeChainLimit is how many delta tree objects may stack up before a
	// full one is written, under the objects history strategy. Zero uses
	// the built-in default of 32.
	TreeChainLimit int
	// DisableCheckpoints stops this namespace writing the checkpoint that
	// lets the next open skip the delta log; every open then replays it in
	// full. Off by default.
	DisableCheckpoints bool

	// AttachmentUploadGrace is how long the attachment store keeps a finished upload no commit
	// references yet (attachstore.Config.UploadGrace): the longest a client may take between
	// uploading an attachment and committing it. Zero uses the default, one hour.
	AttachmentUploadGrace time.Duration
	// AttachmentDeltaStepBytes bounds the work one maintenance pass spends diffing replaced
	// attachment versions into deltas (attachstore.Config.DeltaStepBytes); a larger version is
	// diffed over several passes. Zero uses the default, 4 GiB.
	AttachmentDeltaStepBytes int64
	// DisableAttachmentDeltas keeps every attachment version as the original file, whole:
	// maintenance never re-stores a replaced version as a delta (attachstore.Config.DisableDeltas).
	// Maintenance turns deltas already stored back into whole copies. Off by default - deltas
	// are on.
	DisableAttachmentDeltas bool

	// CloseCompactionBytes bounds the SSTable merge closing the namespace may do: close merges
	// the tables only when they hold at most this many bytes, and otherwise leaves them to the
	// next maintenance pass or to the background merge the next open starts. Zero uses
	// DefaultCloseCompactionBytes; negative means close never merges. Close used to merge every
	// table whatever their size, which made it take time proportional to the namespace (14 s
	// for 3M documents).
	CloseCompactionBytes int64
	// DisableBackgroundCompaction stops a writable open from merging the namespace's SSTables in
	// the background when it finds enough of them (sstable.DefaultCompactionTrigger). That merge
	// is what keeps the table count bounded for a runtime that never runs maintenance; closing
	// the namespace cancels it rather than waiting for it. Off by default.
	DisableBackgroundCompaction bool

	// Graph selects how much of the on-disk commit graph work is active
	// for this namespace - see docs/kdb-commit-graph-on-disk.md, and
	// dag.GraphSettings for what each field turns on.
	//
	// The zero value is the behaviour that predates all of it, so leaving
	// this alone changes nothing. Everything in here is off by default on
	// purpose: it is history and recovery machinery, the database serves
	// the latest dataset, and none of it may show up in a read benchmark.
	Graph dag.GraphSettings

	// TreeFile pages the live document tree's cold records to mapped segment files
	// (ns/<namespace>/tree/, document.TreeFile) so the tree's heap does not grow with the
	// namespace; TreeResidentBytes is the resident overlay before the tree is written out again
	// (document.DefaultTreeResidentBytes when not positive). FileRuntimeOptionsFromEnv turns it on
	// unless KDB_TREE_FILE=off; the zero value here is off.
	TreeFile          bool
	TreeResidentBytes int64
	// TreeMaxSegments is the longest chain of tree segments before a compaction
	// (document.DefaultTreeMaxSegments when not positive). For tests; there is no setting for it.
	TreeMaxSegments int

	// AttachmentSetBudgetBytes is how much memory the attachment set pool keeps sets in before it
	// spills them to the namespace's blob store (document.DefaultAttachmentSetBudget when not
	// positive). Every set any version of the attachment table had stays readable, from disk.
	AttachmentSetBudgetBytes int64

	// SyncMode selects the physical sync primitive every flush uses. The zero
	// value is storio.SyncModeFull (F_FULLFSYNC on darwin) - the previous
	// hardcoded behavior; storio.SyncModeFast trades power-loss protection for
	// an order-of-magnitude cheaper sync (see the SyncMode docs).
	SyncMode storio.SyncMode

	// PreallocateSegments creates each new delta segment at its full size, with
	// extents allocated and zeroed, instead of growing it one append at a time.
	// Off by default.
	//
	// The point is what it does to a sync. A file that is still growing makes
	// every sync commit its new size, which is metadata, so fdatasync cannot
	// skip it; a file that never changes size takes data-only syncs. It is a
	// physical-layout switch, not a format change, and images written with it on
	// and off are readable by processes with the opposite setting - see
	// docs/kdb-segment-preallocation-plan.md.
	//
	// Deliberately a switch rather than a size. The size that is correct is the
	// one segments rotate at (DeltaMaxSegmentBytes, or its default), and only
	// that one: preallocating less leaves every segment growing again past the
	// preallocated region, and preallocating more wastes the difference on every
	// segment. Exposing a second number to keep in step with the first would
	// invite exactly one bug, and a silent one - so the size is derived, and
	// tuning DeltaMaxSegmentBytes down for a small instance tunes this with it.
	PreallocateSegments bool
}

// envBytes reads a non-negative byte count, or zero when the variable is
// unset or unparseable. Unparseable is zero rather than an error for the
// same reason KDB_HISTORY_STRATEGY ignores a typo here: this function
// returns no error, and zero means "use the default", which is the safe
// reading of a value nobody can interpret.
func envBytes(name string) int64 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// FileRuntimeOptionsFromEnv returns options with S3 config from KDB_S3_* env
// vars and the history strategy from KDB_HISTORY_STRATEGY.
//
// An unrecognized KDB_HISTORY_STRATEGY is ignored rather than fatal here,
// because this returns no error and a typo must not silently become "open
// this namespace as something else": leaving it unset means "whatever the
// namespace already is", which is the safe reading. Callers that want a
// typo reported should parse it themselves with
// storage.ParseHistoryStrategy.
func FileRuntimeOptionsFromEnv() FileRuntimeOptions {
	opts := FileRuntimeOptions{S3: s3io.ConfigFromEnv()}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv("KDB_HISTORY_STRATEGY"))); raw != "" {
		if s, err := storage.ParseHistoryStrategy(raw); err == nil {
			opts.Storage.HistoryStrategy = s
		}
	}
	if raw := strings.TrimSpace(os.Getenv("KDB_HISTORY_MODE")); raw != "" {
		// Unparseable is ignored for the same reason KDB_HISTORY_STRATEGY
		// ignores a typo: this returns no error, and "whatever the
		// namespace already is" is the only safe reading of a value
		// nobody can interpret. It is emphatically the safe reading here,
		// where the other answer starts deleting segments.
		if m, err := storage.ParseHistoryMode(raw); err == nil {
			opts.Storage.HistoryMode = m
		}
	}
	if raw := strings.TrimSpace(os.Getenv("KDB_RETAIN_DURATION")); raw != "" {
		if d, err := storage.ParseRetentionDuration(raw); err == nil {
			opts.Storage.Retain.Duration = d
		}
	}
	opts.Storage.Retain.Commits = envBytes("KDB_RETAIN_COMMITS")
	opts.Storage.DocumentCacheBytes = envBytes("KDB_DOCUMENT_CACHE_BYTES")
	// On by default since the 2026-10-14 benchmark pass (docs/benchmarks/2026-10-14-consolidated-pass.md):
	// live data larger than memory is the point, and with second-chance eviction bounded bodies
	// read as fast as pinned ones. KDB_BOUNDED_LIVE_BODIES=off keeps every live version resident.
	opts.Storage.BoundedLiveBodies = envBoolDefault("KDB_BOUNDED_LIVE_BODIES", true)
	opts.Storage.DocumentCopies = envBool("KDB_DOCUMENT_COPIES")
	opts.Storage.CoalescedWrites = envBool("KDB_COALESCE_WRITES")
	if v, ok := os.LookupEnv("KDB_LARGE_COMMIT_BODY_BYTES"); ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			opts.Storage.LargeCommitBodyBytes = n
		}
	}
	opts.Storage.CommitOpsBytes = envBytes("KDB_COMMIT_OPS_BYTES")
	opts.Storage.HistoryTreeCacheBytes = envBytes("KDB_HISTORY_TREE_CACHE_BYTES")
	opts.Storage.PreallocateSegments = envBool("KDB_PREALLOCATE_SEGMENTS")
	switch strings.ToLower(strings.TrimSpace(os.Getenv("KDB_CHECKPOINTS"))) {
	case "off", "false", "0":
		opts.Storage.DisableCheckpoints = true
	}
	opts.Storage.Graph = graphSettingsFromEnv()
	// On by default since the same pass: about neutral on throughput, and what bounds the live
	// tree's heap. KDB_TREE_FILE=off holds the tree in the heap.
	opts.Storage.TreeFile = envBoolDefault("KDB_TREE_FILE", true)
	opts.Storage.TreeResidentBytes = envBytes("KDB_TREE_RESIDENT_BYTES")
	opts.Storage.AttachmentSetBudgetBytes = envBytes("KDB_ATTACHMENT_SET_BUDGET")
	return opts
}

// graphSettingsFromEnv reads the commit-graph feature flags.
//
// KDB_GRAPH_FILE defaults on: the mapped commit graph passed its gates (PRs #159 and #161 -
// at 1M documents / 2M commits, 201 MB live heap after open against 1,282 MB with the graph
// in the heap, the workload matrix within noise) and the plan's rule is that a flag flips to
// the default once it has. "off" still turns it off. The others default off, so an unset or
// unparseable variable leaves the behaviour that predates them. Same reading as envBytes
// and KDB_HISTORY_STRATEGY: this returns no error, and "what it did
// before" is the only safe interpretation of a value nobody can parse.
func graphSettingsFromEnv() dag.GraphSettings {
	return dag.GraphSettings{
		AncestryPruning: envBool("KDB_ANCESTRY_PRUNING"),
		FileEnabled:     envBoolDefault("KDB_GRAPH_FILE", true),
		RebuildCommits:  envInt("KDB_GRAPH_REBUILD_COMMITS"),
		MaxSegments:     envInt("KDB_GRAPH_MAX_SEGMENTS"),
		ChunkBytes:      envInt("KDB_GRAPH_CHUNK_BYTES"),
		AnchorInterval:  envInt("KDB_HISTORY_ANCHOR_INTERVAL"),
		Memory:          envGraphMemory(),
	}
}

// envGraphMemory reads KDB_GRAPH_MEMORY. Unset or unparseable is the default, with a log line for
// the unparseable case - it cannot be reported as an error from here, and "what it did before" is
// the only safe reading, as with the other graph variables.
func envGraphMemory() dag.GraphMemory {
	raw := os.Getenv("KDB_GRAPH_MEMORY")
	if strings.TrimSpace(raw) == "" {
		return "" // unset: the default, resolved by normalization like every other graph setting
	}
	m, err := dag.ParseGraphMemory(raw)
	if err != nil {
		log.Printf("kdb: ignoring KDB_GRAPH_MEMORY: %v", err)
		return ""
	}
	return m
}

// envBool reads an on/off switch, defaulting to off. "on", "true", "yes"
// and "1" enable; everything else, including an unparseable value, leaves
// it off.
func envBool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "on", "true", "yes", "1":
		return true
	}
	return false
}

// envBoolDefault is envBool for a switch whose default is def: unset or unrecognized gives def,
// and only an explicit on/off value overrides it.
func envBoolDefault(name string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "on", "true", "yes", "1":
		return true
	case "off", "false", "no", "0":
		return false
	}
	return def
}

// envInt reads a non-negative count, or zero when the variable is unset or
// unparseable - zero meaning "use the default", exactly as in envBytes.
func envInt(name string) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0
	}
	return n
}
