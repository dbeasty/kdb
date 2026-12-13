package server

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/limidus/kdb/go/kdb/wire"
)

// OpStats records how long the requests wire clients send take: a count, an error count and a
// latency histogram per kind of request, and the slowest recent ones in full.
//
// It exists so an operator can answer "what is the database doing, and how fast" for application
// traffic, which before this was answerable only for statements typed into the control plane.
//
// It sits on the path of every request, so recording one is a clock read and a handful of atomic
// adds - no lock, no allocation. Only a request slower than SlowThreshold takes the lock, to be
// remembered with its text.
type OpStats struct {
	since time.Time
	kinds [opKindCount]opKindStats

	// slowNs is SlowThreshold in nanoseconds, read on every request.
	slowNs atomic.Int64
	mu     sync.Mutex
	slow   []SlowOp // ring, oldest overwritten
	next   int
	slowN  int64
}

// OpKind is a kind of request.
type OpKind int

const (
	OpSelect OpKind = iota
	OpWrite         // SQL that is not a SELECT: DML buffered on the session, DDL, immediate statements
	OpCommit
	OpRollback
	OpGet
	OpGetBatch
	OpUpsert
	OpSearch
	OpHistory
	OpLock
	OpAttachment
	OpOther
	opKindCount
)

var opKindNames = [opKindCount]string{
	"select", "write", "commit", "rollback", "get", "get_batch", "upsert", "search", "history", "lock",
	"attachment", "other",
}

func (k OpKind) String() string { return opKindNames[k] }

// opBuckets is the histogram's size. Bucket i counts requests that took under 2^i microseconds
// and at least 2^(i-1); the last takes everything slower (over ~9 minutes).
const opBuckets = 30

type opKindStats struct {
	count, errors, totalNs, maxNs atomic.Int64
	buckets                       [opBuckets]atomic.Int64
}

// SlowOp is one request that took longer than the slow threshold.
type SlowOp struct {
	When      time.Time `json:"when"`
	Kind      string    `json:"kind"`
	Namespace string    `json:"namespace,omitempty"`
	// Detail is the statement's text for SQL, cut to slowDetailChars; empty for other requests.
	// Parameters are never recorded: they are the data.
	Detail    string  `json:"detail,omitempty"`
	ElapsedMs float64 `json:"elapsedMs"`
	Failed    bool    `json:"failed,omitempty"`
}

const (
	slowRingSize    = 100
	slowDetailChars = 300
	// DefaultSlowThreshold is how slow a request must be to be remembered in full.
	DefaultSlowThreshold = 50 * time.Millisecond
)

// NewOpStats returns an empty recorder.
func NewOpStats() *OpStats {
	s := &OpStats{since: time.Now()}
	s.slowNs.Store(int64(DefaultSlowThreshold))
	return s
}

// SetSlowThreshold changes how slow a request must be to be remembered in full.
func (s *OpStats) SetSlowThreshold(d time.Duration) {
	if d > 0 {
		s.slowNs.Store(int64(d))
	}
}

// record notes one request of kind that took d. slow is called only for a request over the
// threshold, to describe it.
func (s *OpStats) record(kind OpKind, d time.Duration, failed bool, slow func() (namespace, detail string)) {
	k := &s.kinds[kind]
	ns := int64(d)
	k.count.Add(1)
	k.totalNs.Add(ns)
	if failed {
		k.errors.Add(1)
	}
	b := bits.Len64(uint64(ns / 1000))
	if b >= opBuckets {
		b = opBuckets - 1
	}
	k.buckets[b].Add(1)
	for {
		cur := k.maxNs.Load()
		if ns <= cur || k.maxNs.CompareAndSwap(cur, ns) {
			break
		}
	}
	if ns < s.slowNs.Load() {
		return
	}
	namespace, detail := slow()
	if len(detail) > slowDetailChars {
		detail = detail[:slowDetailChars] + "…"
	}
	op := SlowOp{When: time.Now().UTC(), Kind: kind.String(), Namespace: namespace, Detail: detail,
		ElapsedMs: float64(d.Microseconds()) / 1000, Failed: failed}
	s.mu.Lock()
	s.slowN++
	if len(s.slow) < slowRingSize {
		s.slow = append(s.slow, op)
	} else {
		s.slow[s.next] = op
		s.next = (s.next + 1) % slowRingSize
	}
	s.mu.Unlock()
}

// OpKindSummary is one kind of request's numbers since the process started.
type OpKindSummary struct {
	Kind   string  `json:"kind"`
	Count  int64   `json:"count"`
	Errors int64   `json:"errors"`
	MeanMs float64 `json:"meanMs"`
	// P50Ms, P95Ms and P99Ms are read off a histogram whose buckets double in width, so each is
	// good to within a factor of two; MaxMs and MeanMs are exact.
	P50Ms float64 `json:"p50Ms"`
	P95Ms float64 `json:"p95Ms"`
	P99Ms float64 `json:"p99Ms"`
	MaxMs float64 `json:"maxMs"`
}

// OpStatsSnapshot is everything an OpStats holds, at one moment.
type OpStatsSnapshot struct {
	Since           time.Time       `json:"since"`
	Total           int64           `json:"total"`
	Kinds           []OpKindSummary `json:"kinds"`
	SlowThresholdMs float64         `json:"slowThresholdMs"`
	// SlowTotal counts every request over the threshold; Slow holds the most recent of them,
	// newest first.
	SlowTotal int64    `json:"slowTotal"`
	Slow      []SlowOp `json:"slow"`
}

// Snapshot reports what has been recorded. Kinds nothing was recorded for are left out.
func (s *OpStats) Snapshot() OpStatsSnapshot {
	out := OpStatsSnapshot{Since: s.since.UTC(), Kinds: []OpKindSummary{}, Slow: []SlowOp{},
		SlowThresholdMs: float64(s.slowNs.Load()) / 1e6}
	for i := range s.kinds {
		k := &s.kinds[i]
		n := k.count.Load()
		if n == 0 {
			continue
		}
		var counts [opBuckets]int64
		var seen int64
		for b := range counts {
			counts[b] = k.buckets[b].Load()
			seen += counts[b]
		}
		maxMs := float64(k.maxNs.Load()) / 1e6
		out.Total += n
		out.Kinds = append(out.Kinds, OpKindSummary{
			Kind: OpKind(i).String(), Count: n, Errors: k.errors.Load(),
			MeanMs: round3(float64(k.totalNs.Load()) / float64(n) / 1e6),
			P50Ms:  round3(quantile(counts[:], seen, 0.50, maxMs)),
			P95Ms:  round3(quantile(counts[:], seen, 0.95, maxMs)),
			P99Ms:  round3(quantile(counts[:], seen, 0.99, maxMs)),
			MaxMs:  round3(maxMs),
		})
	}
	s.mu.Lock()
	out.SlowTotal = s.slowN
	for i := len(s.slow) - 1; i >= 0; i-- {
		out.Slow = append(out.Slow, s.slow[(s.next+i)%len(s.slow)])
	}
	s.mu.Unlock()
	return out
}

func round3(v float64) float64 { return float64(int64(v*1000+0.5)) / 1000 }

// quantile is the q-quantile in milliseconds of a histogram whose bucket b spans
// [2^(b-1), 2^b) microseconds, placed within its bucket by how far into it the rank falls, and
// never above the largest value seen.
func quantile(counts []int64, total int64, q, maxMs float64) float64 {
	if total == 0 {
		return 0
	}
	rank := q * float64(total)
	var cum float64
	for b, c := range counts {
		if c == 0 {
			continue
		}
		if cum+float64(c) >= rank {
			lo, hi := 0.0, 1.0
			if b > 0 {
				lo, hi = float64(uint64(1)<<(b-1)), float64(uint64(1)<<b)
			}
			v := (lo + (hi-lo)*(rank-cum)/float64(c)) / 1000
			if v > maxMs {
				v = maxMs
			}
			return v
		}
		cum += float64(c)
	}
	return maxMs
}

// opKindOf classifies a request.
func opKindOf(message wire.Message) OpKind {
	switch msg := message.(type) {
	case wire.SqlExecMessage:
		if isPlainSelect(msg.SQL) {
			return OpSelect
		}
		return OpWrite
	case wire.TxCommitMessage, wire.TxCommitMultiMessage:
		return OpCommit
	case wire.TxRollbackMessage:
		return OpRollback
	case wire.DocumentGetMessage:
		return OpGet
	case wire.DocumentGetBatchMessage:
		return OpGetBatch
	case wire.UpsertMessage:
		return OpUpsert
	case wire.SearchMessage:
		return OpSearch
	case wire.HistoryListMessage:
		return OpHistory
	case wire.LockAcquireMessage, wire.LockRenewMessage, wire.LockReleaseMessage:
		return OpLock
	case wire.AttachmentUploadMessage, wire.AttachmentGetMessage, wire.AttachmentListMessage:
		return OpAttachment
	default:
		return OpOther
	}
}

// replyFailed reports whether reply is an error reply. Only the reply types that carry SQL and
// document results are looked at; the rest count as succeeded.
func replyFailed(reply wire.Message) bool {
	if r, ok := reply.(wire.SqlResultMessage); ok {
		return r.Error != nil
	}
	return false
}

// slowDetail names the namespace and, for SQL, the statement of a request being remembered as slow.
func slowDetail(message wire.Message) (namespace, detail string) {
	switch msg := message.(type) {
	case wire.SqlExecMessage:
		return msg.Namespace, msg.SQL
	case wire.TxCommitMessage:
		return msg.Namespace, ""
	case wire.UpsertMessage:
		return msg.Namespace, ""
	case wire.DocumentGetMessage:
		return msg.Namespace, ""
	}
	return "", ""
}
