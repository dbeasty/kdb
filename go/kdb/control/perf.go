package control

import (
	"encoding/json"
	"math"
	"net/http"
	"runtime"
	"runtime/metrics"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/sql"
)

// queryLog remembers the statements recently run through the control plane, with how long each
// took. It is what the Performance tab reads.
//
// Only control-plane statements: the wire listeners record no per-statement latency, and this
// package cannot see their traffic. The endpoint says so rather than letting an empty list read as
// "the database is idle".
type queryLog struct {
	mu      sync.Mutex
	entries []queryEntry // ring, oldest overwritten
	next    int
	total   int64
}

type queryEntry struct {
	When         string  `json:"when"`
	Namespace    string  `json:"namespace"`
	User         string  `json:"user"`
	Kind         string  `json:"kind"`
	SQL          string  `json:"sql"`
	ElapsedMs    float64 `json:"elapsedMs"`
	Rows         int     `json:"rows"`
	RowsExamined int     `json:"rowsExamined"`
	Plan         string  `json:"plan,omitempty"`
	Error        string  `json:"error,omitempty"`

	started time.Time
	frozen  bool
}

// elapsed is the time since the statement started, or the time it took once that is settled.
func (e *queryEntry) elapsed() float64 {
	if e.frozen {
		return e.ElapsedMs
	}
	return msOf(time.Since(e.started))
}

const (
	queryLogSize    = 200
	queryLogSQLChar = 300
)

func newQueryLog() *queryLog { return &queryLog{entries: make([]queryEntry, 0, queryLogSize)} }

func (q *queryLog) record(e queryEntry) {
	if len(e.SQL) > queryLogSQLChar {
		e.SQL = e.SQL[:queryLogSQLChar] + "…"
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.total++
	if len(q.entries) < queryLogSize {
		q.entries = append(q.entries, e)
		return
	}
	q.entries[q.next] = e
	q.next = (q.next + 1) % queryLogSize
}

// snapshot returns the remembered statements newest first, and the total ever recorded.
func (q *queryLog) snapshot() ([]queryEntry, int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]queryEntry, 0, len(q.entries))
	for i := len(q.entries) - 1; i >= 0; i-- {
		out = append(out, q.entries[(q.next+i)%len(q.entries)])
	}
	return out, q.total
}

func msOf(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }

// latencySummary describes a set of durations in milliseconds. samples is sorted in place.
func latencySummary(samples []float64) map[string]any {
	if len(samples) == 0 {
		return map[string]any{"count": 0}
	}
	sort.Float64s(samples)
	pick := func(p float64) float64 {
		i := int(p*float64(len(samples))+0.5) - 1
		if i < 0 {
			i = 0
		}
		if i >= len(samples) {
			i = len(samples) - 1
		}
		return samples[i]
	}
	var sum float64
	for _, v := range samples {
		sum += v
	}
	return map[string]any{
		"count": len(samples), "minMs": samples[0],
		// To the microsecond, like the samples: a mean carried to sixteen digits claims a
		// precision the clock did not have.
		"meanMs": math.Round(sum/float64(len(samples))*1000) / 1000,
		"p50Ms":  pick(0.50), "p95Ms": pick(0.95), "p99Ms": pick(0.99), "maxMs": samples[len(samples)-1],
	}
}

var perfSamples = []string{
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/total:bytes",
	"/memory/classes/heap/released:bytes",
	"/gc/cycles/total:gc-cycles",
	"/gc/heap/allocs:bytes",
	"/gc/heap/goal:bytes",
}

// GET /v1/ops/perf - one sample of process health, and the statements recently run here.
//
// Gauges and running totals rather than rates: the caller samples on its own clock and takes the
// differences, so two dashboards polling at different intervals do not disturb each other.
// runtime/metrics is read instead of runtime.ReadMemStats because the latter stops the world, and
// a dashboard left open must not add pauses to the database it is watching.
func (s *Server) handleOpsPerf(w http.ResponseWriter, _ *http.Request, _ auth.Principal) {
	samples := make([]metrics.Sample, len(perfSamples))
	for i, name := range perfSamples {
		samples[i].Name = name
	}
	metrics.Read(samples)
	u := func(i int) uint64 {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			return samples[i].Value.Uint64()
		}
		return 0
	}
	entries, total := s.queries.snapshot()
	var lat []float64
	// Never nil: an empty list must reach the page as [], not null.
	slowest := append([]queryEntry{}, entries...)
	for _, e := range entries {
		if e.Error == "" {
			lat = append(lat, e.ElapsedMs)
		}
	}
	sort.SliceStable(slowest, func(i, j int) bool { return slowest[i].ElapsedMs > slowest[j].ElapsedMs })
	if len(slowest) > 10 {
		slowest = slowest[:10]
	}
	if len(entries) > 50 {
		entries = entries[:50]
	}
	rt := s.opts.Runtime
	writeJSON(w, http.StatusOK, map[string]any{
		"at":            s.opts.Now().UTC().Format(time.RFC3339Nano),
		"uptimeSeconds": int64(s.opts.Now().Sub(s.started) / time.Second),
		"process": map[string]any{
			"goroutines":         runtime.NumGoroutine(),
			"cpus":               runtime.NumCPU(),
			"gomaxprocs":         runtime.GOMAXPROCS(0),
			"heapLiveBytes":      u(0),
			"memoryTotalBytes":   u(1) - u(2),
			"gcCycles":           u(3),
			"allocatedBytes":     u(4),
			"heapGoalBytes":      u(5),
			"memoryZone":         rt.MemoryZone().String(),
			"draining":           rt.IsDraining(),
			"namespacesAttached": len(s.namespaces().Namespaces()),
		},
		"queries": map[string]any{
			"total":   total,
			"latency": latencySummary(lat),
			"recent":  entries,
			"slowest": slowest,
			"note": "statements run through this control plane only (the SQL tab, the benchmark, " +
				"and MCP tools). Application traffic is under \"wire\".",
		},
		"wire": s.wirePerf(),
	})
}

// wirePerf is what wire-protocol clients - the application - have been doing: per kind of
// request, how many, how many failed and how long they took, and the slowest recent ones.
func (s *Server) wirePerf() map[string]any {
	if s.opts.Operations == nil {
		return map[string]any{"recorded": false,
			"note": "this process does not record wire-protocol request latency"}
	}
	snap := s.opts.Operations.Snapshot()
	return map[string]any{
		"recorded": true, "since": snap.Since, "total": snap.Total, "kinds": snap.Kinds,
		"slowThresholdMs": snap.SlowThresholdMs, "slowTotal": snap.SlowTotal, "slow": snap.Slow,
		"note": "every request wire clients sent since the process started. Percentiles are read " +
			"off a histogram whose buckets double in width, so each is good to within a factor of " +
			"two; the mean and the maximum are exact. Statement parameters are never recorded.",
	}
}

type benchRequest struct {
	SQL    string `json:"sql"`
	Params []any  `json:"params"`
	At     string `json:"at"`
	Runs   int    `json:"runs"`
}

const (
	benchMaxRuns = 200
	benchBudget  = 10 * time.Second
)

// POST /v1/ns/{ns}/sql/bench - run one SELECT repeatedly and report how long it takes.
//
// Timed here rather than in the browser so the numbers describe the query and not the network or
// the JSON in between. SELECT only: repeating a write is not a measurement, it is a hundred
// commits. Bounded twice, by run count and by a wall-clock budget, so a slow query costs at most
// the budget plus one run.
func (s *Server) handleSQLBench(w http.ResponseWriter, r *http.Request, principal auth.Principal, ns string, rt *serverRuntime) {
	var req benchRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "could not read request body: "+err.Error())
		return
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeError(w, http.StatusBadRequest, "bad_request", `"sql" is required`)
		return
	}
	stmt, err := sql.DefaultParser{}.Parse(req.SQL)
	if err != nil {
		writeError(w, http.StatusBadRequest, "parse_error", err.Error())
		return
	}
	if classify(stmt) != stmtSelect {
		writeError(w, http.StatusBadRequest, "select_only",
			"only a SELECT can be benchmarked: running a statement that changes data many times would change it many times")
		return
	}
	params, err := bindParams(req.Params)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	commitHash, err := s.resolveRevisionFor(rt, req.At)
	if err != nil {
		s.writeRevisionError(w, err)
		return
	}
	runs := req.Runs
	if runs <= 0 {
		runs = 20
	}
	if runs > benchMaxRuns {
		runs = benchMaxRuns
	}

	var (
		samples []float64
		stats   sql.ExecStats
		rows    int
		plan    string
	)
	started := time.Now()
	for i := 0; i < runs; i++ {
		if r.Context().Err() != nil {
			break
		}
		stats = sql.ExecStats{}
		ctx := sql.QueryContext{
			NamespaceID: ns, Schema: rt.Schema(), AtCommit: &commitHash,
			Parameters: params, MaxRows: 2000, Stats: &stats,
		}
		if adm := rt.Admission(); adm != nil {
			ctx.RowBudget = int(adm.ScanRowBudget())
		}
		t0 := time.Now()
		res, err := rt.SQLEngine().Execute(req.SQL, ctx)
		took := time.Since(t0)
		if err != nil {
			s.queries.record(queryEntry{When: s.opts.Now().UTC().Format(time.RFC3339), Namespace: ns,
				User: principal.ID, Kind: "bench", SQL: req.SQL, ElapsedMs: msOf(took), Error: err.Error()})
			writeError(w, http.StatusBadRequest, "query_failed", err.Error())
			return
		}
		samples = append(samples, msOf(took))
		rows, plan = len(res.Rows), res.Plan
		if time.Since(started) > benchBudget {
			break
		}
	}
	first := 0.0
	if len(samples) > 0 {
		first = samples[0]
	}
	done := len(samples)
	summary := latencySummary(samples)
	s.queries.record(queryEntry{When: s.opts.Now().UTC().Format(time.RFC3339), Namespace: ns,
		User: principal.ID, Kind: "bench", SQL: req.SQL, ElapsedMs: summary["p50Ms"].(float64),
		Rows: rows, RowsExamined: stats.RowsExamined, Plan: plan})
	body := map[string]any{
		"namespace": ns, "resolvedCommit": commitHash.Hex(),
		"runsRequested": runs, "runs": done, "latency": summary, "firstRunMs": first,
		"totalMs": msOf(time.Since(started)), "rowCount": rows, "plan": plan,
		"rowsExamined": stats.RowsExamined, "docsRead": stats.DocsRead,
		"docBytesRead": stats.DocBytesRead, "retainedBytes": stats.RetainedBytes,
	}
	if done < runs {
		body["stoppedEarly"] = true
		body["note"] = "stopped at the 10 second budget before every requested run completed"
	}
	writeJSON(w, http.StatusOK, body)
}
