package control

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/script"
	"github.com/limidus/kdb/go/kdb/server"
)

// Trial runs of stored procedures.
//
// A conflict procedure normally runs in the middle of a merge, where its only visible effect is
// the merge it produced. This runs one on its own, against a conflict the operator describes, and
// reports everything it did: the argument it was handed, each database read it made with what came
// back and how long it took, what it logged, what it returned, and how the server would read that
// return value. Nothing is written - a procedure cannot write, and the decision is not applied.

type traceSide struct {
	// Doc is the side's document, or null when that side deleted it.
	Doc    json.RawMessage `json:"doc"`
	NodeID string          `json:"nodeId"`
	Commit string          `json:"commit"`
	// TimestampMicros is when that side's commit was made.
	TimestampMicros int64 `json:"timestampMicros"`
}

type traceRequest struct {
	// Name runs a procedure this namespace already holds. Source runs text supplied with the
	// request instead; exactly one of the two.
	Name   string `json:"name"`
	Source string `json:"source"`
	// Mode is "read" (default: the procedure may read the database and log) or "pure" (as inside
	// a merge: no database, no clock, no randomness, no log).
	Mode string `json:"mode"`
	// The sample conflict.
	DocID  string          `json:"docId"`
	Base   json.RawMessage `json:"base"`
	Local  traceSide       `json:"local"`
	Remote traceSide       `json:"remote"`
	// Steps also records each statement as it runs: its line, and the variables whose values
	// changed since the statement before (script.CallStepped). MaxSteps bounds how many are
	// kept; 0 means script.DefaultMaxSteps.
	Steps    bool `json:"steps"`
	MaxSteps int  `json:"maxSteps"`
}

type traceEvent struct {
	Seq       int     `json:"seq"`
	AtMs      float64 `json:"atMs"`
	Kind      string  `json:"kind"` // get | query
	Detail    string  `json:"detail"`
	Params    []any   `json:"params,omitempty"`
	ElapsedMs float64 `json:"elapsedMs"`
	Result    string  `json:"result,omitempty"`
	Bytes     int     `json:"bytes"`
	Error     string  `json:"error,omitempty"`
}

const traceResultPreview = 2000

// tracingHost records every read a procedure makes through the real host.
type tracingHost struct {
	inner   script.Host
	started time.Time
	mu      sync.Mutex
	events  []traceEvent
}

func (h *tracingHost) add(kind, detail string, params []any, t0 time.Time, result string, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ev := traceEvent{
		Seq: len(h.events) + 1, AtMs: msOf(t0.Sub(h.started)), Kind: kind, Detail: detail,
		Params: params, ElapsedMs: msOf(time.Since(t0)), Bytes: len(result),
	}
	if len(result) > traceResultPreview {
		result = result[:traceResultPreview] + "…"
	}
	ev.Result = result
	if err != nil {
		ev.Error = err.Error()
	}
	h.events = append(h.events, ev)
}

func (h *tracingHost) Get(docID string) (string, error) {
	t0 := time.Now()
	body, err := h.inner.Get(docID)
	h.add("get", docID, nil, t0, body, err)
	return body, err
}

func (h *tracingHost) Query(sql string, params []any) (string, error) {
	t0 := time.Now()
	rows, err := h.inner.Query(sql, params)
	h.add("query", sql, params, t0, rows, err)
	return rows, err
}

func rawToBody(raw json.RawMessage) *string {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return nil
	}
	return &text
}

// POST /v1/ns/{ns}/procedures/trace
//
// Registered as a read. Running a procedure the namespace already holds is one: it is the code a
// merge would run anyway. Running source sent with the request is asking the server to execute
// code of the caller's choosing, so that needs the grant that would let the caller define a
// procedure - write on the namespace - though not --control-write, since nothing is stored.
func (s *Server) handleTraceProcedure(w http.ResponseWriter, r *http.Request, principal auth.Principal, ns string, rt *serverRuntime) {
	var req traceRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "could not read request body: "+err.Error())
		return
	}
	source, origin := req.Source, "request"
	switch {
	case req.Name != "" && req.Source != "":
		writeError(w, http.StatusBadRequest, "bad_request", `give "name" or "source", not both`)
		return
	case req.Name != "":
		src, ok := rt.ProcedureSource(req.Name)
		if !ok {
			writeError(w, http.StatusNotFound, "not_found", "this node holds no procedure named "+req.Name+" in "+ns)
			return
		}
		source, origin = src, "stored"
	case strings.TrimSpace(req.Source) == "":
		writeError(w, http.StatusBadRequest, "bad_request", `"name" or "source" is required`)
		return
	default:
		if !s.authorizeWith(w, r, rt, principal, auth.SqlExecAction{Namespace: ns, ReadOnly: false}) {
			return
		}
	}
	mode := script.ModeRead
	switch req.Mode {
	case "", "read":
	case "pure":
		mode = script.ModePure
	default:
		writeError(w, http.StatusBadRequest, "bad_request", `"mode" must be "read" or "pure"`)
		return
	}
	docID := req.DocID
	if docID == "" {
		docID = "00000000-0000-4000-8000-000000000001"
	}
	in := script.ConflictInput{
		DocID: docID, Base: rawToBody(req.Base),
		Local: rawToBody(req.Local.Doc), Remote: rawToBody(req.Remote.Doc),
		LocalOrigin:  script.Origin{NodeID: req.Local.NodeID, Commit: req.Local.Commit, TimestampMicros: req.Local.TimestampMicros},
		RemoteOrigin: script.Origin{NodeID: req.Remote.NodeID, Commit: req.Remote.Commit, TimestampMicros: req.Remote.TimestampMicros},
	}
	args, err := script.ConflictArgs(in)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_sample", "the sample conflict could not be built: "+err.Error())
		return
	}

	host := &tracingHost{inner: rt.ProcedureHost(), started: time.Now()}
	var res script.Result
	var steps *script.StepTrace
	var callErr error
	if req.Steps {
		var trace script.StepTrace
		res, trace, callErr = server.ProcedureRuntime().CallStepped(r.Context(), source, mode, host, args, req.MaxSteps)
		steps = &trace
	} else {
		res, callErr = server.ProcedureRuntime().Call(r.Context(), source, mode, host, args)
	}
	elapsed := msOf(time.Since(host.started))

	body := map[string]any{
		"namespace": ns, "procedure": req.Name, "sourceFrom": origin,
		"sourceHash": script.SourceHash(source), "mode": map[script.Mode]string{script.ModeRead: "read", script.ModePure: "pure"}[mode],
		"args": json.RawMessage(args), "events": host.events, "logs": res.Logs,
		"elapsedMs": elapsed, "applied": false,
	}
	if host.events == nil {
		body["events"] = []traceEvent{}
	}
	if steps != nil {
		if steps.Steps == nil {
			steps.Steps = []script.Step{}
		}
		body["steps"], body["stepsTruncated"] = steps.Steps, steps.Truncated
		body["source"] = source
		body["stepsNote"] = "one entry per statement, in the order they ran. \"changed\" holds the " +
			"variables whose value differs from the step before, as JSON. A stepped run watches " +
			"the procedure through a rewritten copy of its source, so its timings are slower than " +
			"a real run's."
	}
	if res.Logs == nil {
		body["logs"] = []string{}
	}
	if mode == script.ModePure {
		body["note"] = "pure mode is how a procedure runs inside a merge: it has no kdb object, so it " +
			"cannot read the database or log. Trace in read mode to see kdb.log output."
	}
	if callErr != nil {
		kind := "runtime"
		switch {
		case errors.Is(callErr, script.ErrCompile):
			kind = "compile"
		case errors.Is(callErr, script.ErrTimeout):
			kind = "timeout"
		case errors.Is(callErr, script.ErrDenied):
			kind = "denied"
		case errors.Is(callErr, script.ErrOutput):
			kind = "output"
		}
		body["ok"] = false
		body["error"] = map[string]string{"kind": kind, "message": callErr.Error()}
		writeJSON(w, http.StatusOK, body)
		return
	}
	body["returned"] = json.RawMessage(res.Value)
	if !json.Valid([]byte(res.Value)) {
		body["returned"] = res.Value
	}
	dec, decErr := script.ParseDecision(res.Value)
	if decErr != nil {
		body["ok"] = false
		body["error"] = map[string]string{"kind": "decision", "message": decErr.Error()}
		writeJSON(w, http.StatusOK, body)
		return
	}
	body["ok"] = true
	body["decision"] = describeDecision(dec)
	writeJSON(w, http.StatusOK, body)
}

func describeDecision(d script.Decision) map[string]any {
	side := []string{"local (side0)", "remote (side1)"}
	switch d.Kind {
	case script.DecideTake:
		return map[string]any{"kind": "take", "side": d.Side,
			"meaning": "keep the " + side[d.Side] + " document whole and discard the other"}
	case script.DecideDoc:
		return map[string]any{"kind": "doc", "doc": json.RawMessage(d.Doc),
			"meaning": "store the document the procedure built"}
	case script.DecideFork:
		return map[string]any{"kind": "fork", "side": d.Side,
			"meaning": "keep the " + side[d.Side] + " document at this id and write the other to a new document"}
	case script.DecideDelete:
		return map[string]any{"kind": "delete", "meaning": "the document does not survive the merge"}
	default:
		return map[string]any{"kind": "defer",
			"meaning": "no opinion; the next rule in the namespace's resolution chain decides"}
	}
}
