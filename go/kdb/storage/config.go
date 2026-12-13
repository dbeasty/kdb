package storage

// Durability selects how strongly a namespace's writes are synced to
// disk before WriteBlob returns. See docs/benchmarks/phase0-baseline.md
// Phase 4 for the throughput/durability tradeoff this exists to make
// explicit and per-namespace rather than a single global default.
type Durability int

const (
	// DurabilitySync fsyncs (via group commit) before every write
	// acknowledgement. Default; matches pre-Phase-4 behavior.
	DurabilitySync Durability = iota
	// DurabilityAsync acknowledges writes once appended to the WAL in
	// memory, syncing on a background timer instead of per-write. A
	// crash can lose up to one sync interval of acknowledged writes.
	DurabilityAsync
	// DurabilityMemoryOnly never syncs the WAL to disk; durability is
	// whatever periodic checkpointing the caller layers on top. Intended
	// for namespaces that treat data as reconstructable/ephemeral.
	DurabilityMemoryOnly
)

// StorageEngineConfig bundles runtime limits with a platform I/O shim.
type StorageEngineConfig struct {
	PageTargetSizeBytes int64
	PageMaxSizeBytes    int64
	// GlobalMemoryBudgetBytes, if > 0, is used directly as the hot-tier
	// byte budget (block cache + memtable sizing). If <= 0, it is
	// resolved from HotTierMemory instead (see ResolveHotTierBytes) -
	// small by default, configurable via an absolute value or a
	// percentage of total system memory. Set this field directly only
	// when you want to bypass that resolution entirely.
	GlobalMemoryBudgetBytes int64
	// HotTierMemory configures the hot-tier budget when
	// GlobalMemoryBudgetBytes is left at zero. See Phase 5 of
	// docs/benchmarks/phase0-baseline.md.
	HotTierMemory         HotTierMemoryConfig
	CompressionCodec      CompressionCodec
	DefaultIndexRetention IndexRetention
	IOShim                PlatformIOShim
	// Durability controls WAL sync behavior for this namespace. Zero
	// value is DurabilitySync, preserving prior behavior.
	Durability Durability
	// AsyncSyncIntervalMillis is the background fsync period used when
	// Durability is DurabilityAsync. Zero uses a built-in default.
	AsyncSyncIntervalMillis int64
	// WalMaxSegmentBytes caps the active WAL segment; a write that would
	// exceed it rotates to a new segment first. Zero uses the spec
	// default (64 MiB). See docs/kdb-spec-layer4a-component10a-wal.md.
	WalMaxSegmentBytes int64
	// WalSkipCorruptRecords makes recovery skip records that fail their
	// checksum instead of failing the whole replay. Default false.
	WalSkipCorruptRecords bool
	// Reclaim is how eagerly this namespace acts on what its retention
	// window has released - see ReclaimMode. Zero is ReclaimBalanced.
	// Separate from HistoryMode on purpose: the mode says what may be
	// reclaimed, this says whether anything is.
	Reclaim ReclaimMode
	// DeltaMaxSegmentBytes caps the active *delta* segment, which is a
	// different thing from the WAL's cap above and matters for a different
	// reason: retention can only ever reclaim a sealed segment, never the
	// one being written to, so without rotation a process that runs for
	// weeks holds every commit it has made in one open segment that
	// nothing may delete. Zero uses DefaultDeltaMaxSegmentBytes.
	//
	// A floor rather than a ceiling, like the retention window: rotation
	// is checked at batch boundaries, so a segment may overshoot by the
	// last batch written into it.
	DeltaMaxSegmentBytes int64
	// HistoryStrategy decides how reads at historical commits are served
	// after a restart - see HistoryStrategy. Resolved from the namespace's
	// own marker at open, so the zero value here is normal.
	HistoryStrategy HistoryStrategy
	// HistoryMode decides how long this namespace keeps the past - see
	// HistoryMode. Resolved from the namespace's own marker at open, so
	// the zero value here is normal.
	HistoryMode HistoryMode
	// Retain bounds how much of the past HistoryModeNone keeps. Ignored
	// under HistoryModeFull.
	Retain RetentionWindow
	// DocumentCacheBytes caps how many bytes of document versions stay
	// resident before the oldest are evicted and re-read on demand. Zero
	// derives it from the hot-tier budget; see ResolvedDocumentCacheBytes.
	DocumentCacheBytes int64
	// BoundedLiveBodies lets the document versions the live tree names be evicted like any other,
	// once the commit that wrote them is in the delta log, so live data no longer has to fit in
	// memory: an evicted live version is read back through its location record or the cold
	// loader. Off, every live version stays pinned in memory, as before. Ignored for a namespace
	// with no cold path (the in-memory runtime), whose versions exist nowhere else.
	BoundedLiveBodies bool
	// CommitOpsBytes caps how many bytes of commit operations the DAG
	// keeps resident. Zero derives it from the hot-tier budget; see
	// ResolvedCommitOpsBytes.
	CommitOpsBytes int64
	// TreeChainLimit is how many delta tree objects may stack up before a
	// full one is written, under the objects history strategy. Zero uses
	// DefaultTreeChainLimit. Lower means cheaper historical reads and more
	// bytes written; higher, the reverse.
	TreeChainLimit int
	// MemtableFlushBytes is how large the in-memory blob generation may
	// grow before it is written out as an SSTable. Zero derives it from
	// the hot-tier budget; see ResolvedMemtableFlushBytes.
	MemtableFlushBytes int64
	// HistoryTreeCacheBytes caps how many bytes of historical document
	// trees stay resident before the least recently used are evicted and
	// obtained again on demand. Zero derives it from the hot-tier budget;
	// see ResolvedHistoryTreeBytes.
	HistoryTreeCacheBytes int64
	// DeltaFrameCacheBytes caps how many bytes of decompressed delta frames a
	// namespace keeps for cold reads (see delta.FrameCache). Zero derives it
	// from the hot-tier budget; see ResolvedDeltaFrameCacheBytes. Negative
	// turns the cache off.
	DeltaFrameCacheBytes int64
	// DisableCheckpoints stops this namespace writing the checkpoint that
	// lets the next open skip the delta log. Off by default. Worth turning
	// on to measure or debug the replay path, or where the checkpoint's
	// own write is not wanted; the cost is that every open replays the log
	// in full.
	DisableCheckpoints bool
	// LargeCommitBodyBytes is how many bytes of other versions a document version's commit frame
	// must hold, besides the version itself, before the version's body is filed in the blob store
	// itself instead of as a location record pointing into the frame (objects history strategy
	// only). A location costs a cold read the whole frame - one 4 MiB import commit decompressed
	// to return one 16 KiB document - so a bulk write's documents are filed by value, at the cost
	// of a second copy of their bytes. Cold reads that still meet such a frame through a location
	// file what they decoded the same way. Zero takes the threshold DocumentCopies and CoalescedWrites
	// pick; negative never files bodies; a positive value overrides both.
	LargeCommitBodyBytes int64
	// DocumentCopies trades disk for read CPU: on, a version is filed by value once its frame
	// holds DocumentCopiesBodyBytes (16 KiB) besides it, instead of DefaultLargeCommitBodyBytes
	// (64 KiB). It can be changed between opens: a writable open that finds the namespace filed
	// for the other threshold re-files its existing versions in the background (engine
	// RefileVersions), so turning it off gives the copies' disk back once the blob store merges.
	DocumentCopies bool
	// CoalescedWrites says the namespace's single-document writes are committed several per
	// commit (the server's CoalesceWrites): a version is then filed by value once its frame holds
	// CoalescedWritesBodyBytes (4 KiB) besides it. A batch's frame holds up to 16 KiB of other
	// writers' documents, and a read through a location decompresses all of it to return one of
	// them - which took 13-18% off point reads after a batched load. Like DocumentCopies it can
	// change between opens, and the next writable open re-files in the background.
	CoalescedWrites bool
}

// DefaultLargeCommitBodyBytes is the filing threshold with DocumentCopies off: a version whose
// frame holds 64 KiB besides it is part of a bulk write read one document at a time later. A
// single ordinary document, or a commit of a few small ones, stays below it and keeps its 17-byte
// location - the log is its only copy.
const DefaultLargeCommitBodyBytes = 64 << 10

// DocumentCopiesBodyBytes is the filing threshold with DocumentCopies on: Cassandra's default
// compression chunk, the most it decompresses to read one row. qtask's import commits, split at
// 64 KiB of bodies, all fall short of DefaultLargeCommitBodyBytes and past this; filing them by
// value took qtask's mixed workload from 141 to 178 actions/s (#332) and its data directory from
// 954 to 1467 MiB.
const DocumentCopiesBodyBytes = 16 << 10

// CoalescedWritesBodyBytes is the filing threshold with CoalescedWrites on. A read of a version
// left on its frame decompresses at most this much besides the version; a batch of five or more
// 1 KB writes is past it and is read from the blob store alone, as Cassandra reads a row from
// its SSTable and never from the commit log. Measured (rwcompare, 100k 1 KB documents): point
// reads after a batched load 0.82-0.92x of unbatched at 64 KiB, 1.02-1.07x at 4 KiB; a threshold
// of one byte read no faster and took 13% more disk.
const CoalescedWritesBodyBytes = 4 << 10

// ResolvedLargeCommitBodyBytes is the large-commit threshold in force, or 0 when bodies are never
// filed by value.
func (c StorageEngineConfig) ResolvedLargeCommitBodyBytes() int64 {
	switch {
	case c.LargeCommitBodyBytes < 0:
		return 0
	case c.LargeCommitBodyBytes == 0 && c.CoalescedWrites:
		return CoalescedWritesBodyBytes // the lowest of the switches' thresholds
	case c.LargeCommitBodyBytes == 0 && c.DocumentCopies:
		return DocumentCopiesBodyBytes
	case c.LargeCommitBodyBytes == 0:
		return DefaultLargeCommitBodyBytes
	}
	return c.LargeCommitBodyBytes
}

// ResolvedGlobalMemoryBudgetBytes returns GlobalMemoryBudgetBytes if set,
// otherwise resolves HotTierMemory (falling back to DefaultHotTierBytes).
func (c StorageEngineConfig) ResolvedGlobalMemoryBudgetBytes() int64 {
	if c.GlobalMemoryBudgetBytes > 0 {
		return c.GlobalMemoryBudgetBytes
	}
	return ResolveHotTierBytes(c.HotTierMemory)
}
