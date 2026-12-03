package peersync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/dag"
	kdbjson "github.com/limidus/kdb/go/kdb/json"
)

// Resolution chains: a namespace's ordered rules for settling a same-document conflict during a
// merge, tried in order until one decides.
//
// Every rule is a pure function of what both nodes merging the same two heads hold alike - the
// two values, their common base, and the commits that wrote them - and is symmetric in the two
// sides. That is what keeps merge commits identical across nodes: a merge's hash covers its
// result, so two nodes whose rules decide differently build different merges and never converge.
// For the same reason a chain must be the same on every node; it is replicated as a definition
// (server.MetaStore), and peers compare chain hashes before they merge (ResolutionChain.Hash).
//
// Resolution that needs arbitrary logic - an application's business rules, a person - does not
// belong here. It happens after the merge: the conflict is queued and its resolution is an
// ordinary commit, which replicates like any write.

// Rule kinds.
const (
	// RuleSourcePriority prefers the value written by the higher-ranked node: Nodes lists node ids,
	// highest first; a node not listed ranks below every listed one. Equal ranks do not decide.
	RuleSourcePriority = "source-priority"
	// RuleValidity prefers the value that passes the namespace's schema when the other does not.
	// A deleted side is not judged, so a delete against a write does not decide.
	RuleValidity = "validity"
	// RuleFieldMerge merges two JSON objects field by field against their common base: a field
	// only one side changed takes that side's value. Top-level fields only; a field both sides
	// changed differently, or a side that is not an object (or is deleted), does not decide.
	RuleFieldMerge = "field-merge"
	// RuleLastWrite prefers the later write: by commit timestamp, then by hash. Always decides.
	RuleLastWrite = "last-write"
	// RuleQueue stops the chain: whatever is still undecided is reported and queued for the
	// application or an operator, regardless of the namespace's conflict policy.
	RuleQueue = "queue"
	// RuleProcedure calls one of the namespace's stored procedures (a replicated definition, see
	// server.MetaStore) with the conflicting document: both sides, their common base, who wrote
	// each, and the list of fields that differ. The procedure keeps a side, returns a document it
	// built, forks to keep both, deletes, or defers to the next rule.
	//
	// It is the escape hatch for rules this package cannot express - "a cancelled order stays
	// cancelled", "sum the two counters" - without giving up what makes a chain safe. The
	// procedure runs with no clock, no randomness and no database access, so two nodes merging
	// the same heads get the same answer; the chain pins the source hash it was set against, so
	// a node holding a different revision stops merging rather than merging differently. A
	// procedure that throws, times out or is missing holds the merge; it never falls through,
	// because "it failed here" is not something both nodes can be relied on to agree about.
	RuleProcedure = "procedure"
	// RuleAuthority stops the chain and hands whatever is still undecided to a resolver authority
	// - an application service with its own business rules, or a person - holding the "resolve"
	// permission. Pending says what the namespace holds meanwhile: PendingHold (the default)
	// leaves the conflict unmerged, like RuleQueue; PendingProvisional merges now by last write
	// and marks the merge, so the authority can overrule it later with an ordinary write. Node,
	// when set, is the one node that notifies the authority; every node still records the
	// conflict and closes it when the resolution replicates in.
	RuleAuthority = "authority"
)

// Pending modes of RuleAuthority.
const (
	PendingHold        = "hold"
	PendingProvisional = "provisional"
)

// ResolutionRule is one step of a chain.
type ResolutionRule struct {
	Kind string `json:"kind"`
	// Nodes ranks node ids for RuleSourcePriority, highest first.
	Nodes []string `json:"nodes,omitempty"`
	// Node is RuleAuthority's notifying node; empty means every node notifies.
	Node string `json:"node,omitempty"`
	// Pending is RuleAuthority's mode: PendingHold (default) or PendingProvisional.
	Pending string `json:"pending,omitempty"`
	// Timeout, for RuleAuthority, is how long a conflict waits for the authority (a Go duration,
	// "24h") before its fallback becomes final: a held conflict is settled by last write, a
	// provisional decision simply stands. Empty waits forever.
	Timeout string `json:"timeout,omitempty"`
	// Name is RuleProcedure's stored procedure.
	Name string `json:"name,omitempty"`
	// Procedure, for RuleAuthority, is a stored procedure that settles what the rule queues -
	// the authority itself, rather than a webhook to one. It runs after the merge, on the
	// notifying node only, and its decision is an ordinary commit. No revision is pinned for it:
	// unlike RuleProcedure it decides nothing inside a merge commit, so two nodes running
	// different copies of it cannot diverge - at most the one that notifies settles a conflict
	// the other has not yet seen settled.
	Procedure string `json:"procedure,omitempty"`
	// SourceHash is the source that procedure had when the chain was set (server.MetaStore.
	// SetResolution pins it). It is part of the chain, so it is part of the chain's hash, so a
	// node whose copy of the procedure differs - an older revision, or none yet - does not look
	// like a node that agrees. Without it, two nodes could hold the same chain, run different
	// code and build different merges.
	SourceHash string `json:"sourceHash,omitempty"`
}

// TimeoutDuration is Timeout parsed; zero when unset or invalid (Validate refuses invalid).
func (r *ResolutionRule) TimeoutDuration() time.Duration {
	if r == nil || r.Timeout == "" {
		return 0
	}
	d, err := time.ParseDuration(r.Timeout)
	if err != nil || d <= 0 {
		return 0
	}
	return d
}

// ResolutionChain is a namespace's ordered resolution rules.
type ResolutionChain struct {
	Rules []ResolutionRule `json:"rules"`
	// AllowUnrelated lets the namespace merge a peer's history that shares no commit with its
	// own - another database, or a copy bootstrapped from a snapshot whose source is gone
	// (docs/kdb-distributed-self-healing-research.md, Phase 11). The merge takes the empty tree
	// as the base: a document only one side holds is adopted, one both hold differently is a
	// conflict for the rules. Off, such a sync is refused as unrelated history. Part of the
	// chain, and so of its hash, because two nodes that disagree on it build different graphs.
	AllowUnrelated bool `json:"allowUnrelated,omitempty"`
	// Version selects the merge semantics the chain runs with (see ChainVersionMergeBases). Zero
	// and 1 are the original semantics, and a chain that leaves it out hashes exactly as it did
	// before the field existed, so nodes on older releases keep agreeing with it. It is part of
	// the chain's hash: two nodes running different semantics build different merges, so they
	// must not look like nodes that agree.
	Version int `json:"version,omitempty"`
}

// Chain versions.
const (
	// ChainVersionOriginal is the first semantics: the base handed to the rules is
	// dag.CommonAncestor's single ancestor, field-merge compares against it, and a value
	// field-merge builds is attributed to the merge commit.
	ChainVersionOriginal = 1
	// ChainVersionMergeBases (#130's F1, F2, F4):
	//
	//   - the base is computed from every nearest common ancestor (dag.MergeBases); with several,
	//     a virtual base merged from them recursively under the same chain (git's "recursive"
	//     strategy), the same on every node;
	//   - field-merge decides who changed a field by following the field's value to the write that
	//     set it - through merges, into whichever parent already held it - exactly as the merge
	//     decides who changed a document, and a following last-write settles a field both sides
	//     changed by that field's own last writer, not by a whole-document write time;
	//   - validity binds the node's schema into the advertised chain hash, and a node holding no
	//     schema holds the merge instead of letting the next rule decide.
	//
	// An operator switches a namespace to it once every node runs a release that has it: a node
	// that does not know the version refuses to merge under it (AdvertisedHash, resolve).
	ChainVersionMergeBases = 2
	// MaxChainVersion is the newest chain version this release runs.
	MaxChainVersion = ChainVersionMergeBases
)

// EffectiveVersion is the semantics the chain runs: 1 for a chain that does not say.
func (c *ResolutionChain) EffectiveVersion() int {
	if c == nil || c.Version <= 1 {
		return ChainVersionOriginal
	}
	return c.Version
}

// Supported reports whether this release can run the chain's version.
func (c *ResolutionChain) Supported() bool { return c.EffectiveVersion() <= MaxChainVersion }

// mergeBases reports whether the chain runs ChainVersionMergeBases' semantics.
func (c *ResolutionChain) mergeBases() bool {
	return c != nil && c.EffectiveVersion() >= ChainVersionMergeBases
}

// Normalize writes version 1 as the absent version, so the two spellings of the original
// semantics hash alike - and alike to what releases from before the field hash.
func (c *ResolutionChain) Normalize() {
	if c != nil && c.Version == ChainVersionOriginal {
		c.Version = 0
	}
}

// hasRule reports whether the chain has a rule of kind.
func (c *ResolutionChain) hasRule(kind string) bool {
	if c == nil {
		return false
	}
	for _, r := range c.Rules {
		if r.Kind == kind {
			return true
		}
	}
	return false
}

// ErrUnsupportedChainVersion is a chain whose version this release does not run.
type ErrUnsupportedChainVersion struct{ Version int }

func (e *ErrUnsupportedChainVersion) Error() string {
	return fmt.Sprintf("resolution chain version %d is newer than this node runs (up to %d): upgrade this node; until then it does not merge under the chain", e.Version, MaxChainVersion)
}

// Validate reports a chain that cannot run here: an unknown version or rule, a source-priority
// rule without valid node ids, or a rule after a terminal one.
func (c ResolutionChain) Validate() error {
	if c.Version < 0 {
		return fmt.Errorf("version %d is not a chain version", c.Version)
	}
	if !c.Supported() {
		return &ErrUnsupportedChainVersion{Version: c.Version}
	}
	return c.ValidateRules()
}

// ValidateRules is Validate without the version check: what a node applies a replicated chain
// with, so a chain newer than it runs is still held - and refused at merge time, with a reason -
// rather than dropped in favour of whatever chain it held before.
func (c ResolutionChain) ValidateRules() error {
	for i, r := range c.Rules {
		switch r.Kind {
		case RuleSourcePriority:
			if len(r.Nodes) == 0 {
				return fmt.Errorf("rule %d: %s needs at least one node", i, r.Kind)
			}
			seen := map[codec.UUID]bool{}
			for _, n := range r.Nodes {
				id, err := codec.ParseUUID(n)
				if err != nil {
					return fmt.Errorf("rule %d: %q is not a node id: %v", i, n, err)
				}
				if seen[id] {
					return fmt.Errorf("rule %d: node %s is listed twice", i, n)
				}
				seen[id] = true
			}
		case RuleValidity, RuleFieldMerge:
		case RuleProcedure:
			if r.Name == "" {
				return fmt.Errorf("rule %d: %s needs the name of a stored procedure", i, r.Kind)
			}
		case RuleLastWrite, RuleQueue, RuleAuthority:
			if i != len(c.Rules)-1 {
				return fmt.Errorf("rule %d: %s always ends the chain, so no rule may follow it", i, r.Kind)
			}
		default:
			return fmt.Errorf("rule %d: unknown kind %q", i, r.Kind)
		}
		if r.Kind != RuleSourcePriority && len(r.Nodes) > 0 {
			return fmt.Errorf("rule %d: only %s takes nodes", i, RuleSourcePriority)
		}
		if r.Kind != RuleProcedure && (r.Name != "" || r.SourceHash != "") {
			return fmt.Errorf("rule %d: only %s takes name and sourceHash", i, RuleProcedure)
		}
		if r.Kind != RuleAuthority && r.Procedure != "" {
			return fmt.Errorf("rule %d: only %s takes procedure", i, RuleAuthority)
		}
		if r.Kind == RuleAuthority {
			switch r.Pending {
			case "", PendingHold, PendingProvisional:
			default:
				return fmt.Errorf("rule %d: pending must be %q or %q, not %q", i, PendingHold, PendingProvisional, r.Pending)
			}
			if r.Node != "" {
				if _, err := codec.ParseUUID(r.Node); err != nil {
					return fmt.Errorf("rule %d: %q is not a node id: %v", i, r.Node, err)
				}
			}
			if r.Timeout != "" {
				if d, err := time.ParseDuration(r.Timeout); err != nil || d <= 0 {
					return fmt.Errorf("rule %d: timeout %q is not a positive duration", i, r.Timeout)
				}
			}
		} else if r.Node != "" || r.Pending != "" || r.Timeout != "" {
			return fmt.Errorf("rule %d: only %s takes node, pending and timeout", i, RuleAuthority)
		}
	}
	return nil
}

// Procedures names the stored procedures this chain calls, in order.
func (c *ResolutionChain) Procedures() []ResolutionRule {
	if c == nil {
		return nil
	}
	var out []ResolutionRule
	for _, r := range c.Rules {
		if r.Kind == RuleProcedure {
			out = append(out, r)
		}
	}
	return out
}

// Authority returns the chain's authority rule, or nil when it has none.
func (c *ResolutionChain) Authority() *ResolutionRule {
	if c == nil || len(c.Rules) == 0 {
		return nil
	}
	if last := c.Rules[len(c.Rules)-1]; last.Kind == RuleAuthority {
		return &last
	}
	return nil
}

// AllowsUnrelated reports whether the chain lets unrelated histories merge.
func (c *ResolutionChain) AllowsUnrelated() bool { return c != nil && c.AllowUnrelated }

// Notifies reports whether node is one that tells the authority about this chain's conflicts.
func (r *ResolutionRule) Notifies(node string) bool {
	return r != nil && r.Kind == RuleAuthority && (r.Node == "" || r.Node == node)
}

// Hash identifies the chain's behaviour: two chains with the same hash decide every conflict
// alike. Empty for no chain, so a node without one and a node with an empty one agree.
func (c *ResolutionChain) Hash() string {
	if c == nil || (len(c.Rules) == 0 && !c.AllowUnrelated) {
		return ""
	}
	b, _ := json.Marshal(c)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// conflictSides is what a chain sees of one conflicting document, in canonical order: side 0 is
// the merge's first parent's (the lower head hash), so evaluation does not depend on which node
// is doing it.
type conflictSides struct {
	body [2]*string
	// value is each side's document value beside its body (nil for none). Empty inside a virtual
	// merge base, which settles bodies only.
	value  [2][]byte
	origin [2]codec.Hash
	base   *string
	// heads are the two heads being merged, in the same order. Zero inside a virtual merge base.
	heads [2]codec.Hash
	// fieldOrigin, when set, follows a top-level field's value on one side back to the write that
	// set it (valueIndex.fieldOrigin). Set for a real merge under ChainVersionMergeBases; nil
	// inside a virtual merge base, whose sides are not commits.
	fieldOrigin func(side int, field string) (codec.Hash, error)
	// baseHeld, when set, says why the base could not be built: the document is held.
	baseHeld string
}

// chainOutcome is what a chain made of one document.
type chainOutcome struct {
	winner *string
	// value, when valueSet, is the document value winner carries (Settlement.ValueSet).
	value    []byte
	valueSet bool
	// fork, when set, is the extra document that keeps the side winner displaced.
	fork *ForkDoc
	// decided: winner is the merged value. provisional additionally marks it as the authority's
	// to overrule.
	decided, provisional bool
	// queued: the chain ended in RuleQueue or a holding RuleAuthority; report it.
	queued bool
	// held: a rule could not run at all. Like queued the document is reported, but reason says
	// what went wrong, because unlike a queued conflict this is something to fix rather than
	// something to decide.
	held   bool
	reason string
}

// resolve runs the chain over one document. Neither decided nor queued means the chain ran out.
func (c *ResolutionChain) resolve(d *dag.InMemoryCommitDag, docID codec.UUID, s conflictSides, opts ResolutionOptions) chainOutcome {
	if !c.Supported() {
		return chainOutcome{held: true, reason: (&ErrUnsupportedChainVersion{Version: c.Version}).Error()}
	}
	if s.baseHeld != "" {
		return chainOutcome{held: true, reason: s.baseHeld}
	}
	valid := opts.Valid
	v2 := c.mergeBases()
	for i, r := range c.Rules {
		switch r.Kind {
		case RuleProcedure:
			if opts.Procedure == nil {
				return chainOutcome{held: true, reason: "this node cannot run stored procedures, so it cannot apply rule " + r.Name}
			}
			st, decided, err := opts.Procedure(r.Name, r.SourceHash, ProcedureConflict{
				DocID: docID, Base: s.base,
				Side0: s.body[0], Side1: s.body[1],
				Value0: s.value[0], Value1: s.value[1],
				Origin0: conflictOrigin(d, s.origin[0]), Origin1: conflictOrigin(d, s.origin[1]),
			})
			switch {
			case err != nil:
				// Held, never fallen through. A procedure that failed here may well succeed on
				// the other node - it timed out, or this node holds no copy of it - and two
				// nodes that carried on under different rules would build different merges. The
				// other node may merge; this one fast-forwards to that merge later.
				return chainOutcome{held: true, reason: "procedure " + r.Name + ": " + err.Error()}
			case decided:
				return chainOutcome{winner: st.Body, value: st.Value, valueSet: st.ValueSet, fork: st.Fork, decided: true}
			}
		case RuleSourcePriority:
			if i, ok := sourcePriority(d, r.Nodes, s.origin); ok {
				return chainOutcome{winner: s.body[i], decided: true}
			}
		case RuleValidity:
			if s.body[0] == nil || s.body[1] == nil {
				continue
			}
			if v2 && (opts.SchemaHash == nil || opts.SchemaHash() == "") {
				// Without a schema every value passes, and the next rule would decide what a node
				// holding the schema decides by validity (#130, F4). Hold until it arrives: the
				// schema replicates as a definition, and peers holding it advertise a different
				// chain hash until this node does too.
				return chainOutcome{held: true, reason: "rule validity: this node holds no schema for the namespace yet, so it cannot judge the two values"}
			}
			if valid == nil {
				continue
			}
			v0, v1 := valid(*s.body[0]), valid(*s.body[1])
			if v0 != v1 {
				if v0 {
					return chainOutcome{winner: s.body[0], decided: true}
				}
				return chainOutcome{winner: s.body[1], decided: true}
			}
		case RuleFieldMerge:
			if v2 && s.fieldOrigin != nil {
				nextLastWrite := i+1 < len(c.Rules) && c.Rules[i+1].Kind == RuleLastWrite
				merged, ok, err := fieldMergeByOrigin(d, s, nextLastWrite)
				if err != nil {
					return chainOutcome{held: true, reason: "rule field-merge: " + err.Error()}
				}
				if ok {
					return chainOutcome{winner: &merged, decided: true}
				}
				continue
			}
			if merged, ok := fieldMerge(s.base, s.body[0], s.body[1]); ok {
				return chainOutcome{winner: &merged, decided: true}
			}
		case RuleLastWrite:
			return chainOutcome{winner: lastWrite(d, s), decided: true}
		case RuleAuthority:
			if r.Pending == PendingProvisional {
				return chainOutcome{winner: lastWrite(d, s), decided: true, provisional: true}
			}
			return chainOutcome{queued: true}
		case RuleQueue:
			return chainOutcome{queued: true}
		}
	}
	return chainOutcome{}
}

func lastWrite(d *dag.InMemoryCommitDag, s conflictSides) *string {
	if originLater(d, s.origin[0], s.origin[1]) {
		return s.body[0]
	}
	return s.body[1]
}

// sourcePriority returns the side whose origin was written by the higher-ranked node.
func sourcePriority(d *dag.InMemoryCommitDag, nodes []string, origin [2]codec.Hash) (int, bool) {
	rank := func(o codec.Hash) int {
		c, ok := d.GetCommit(o)
		if !ok {
			return len(nodes)
		}
		for i, n := range nodes {
			if id, err := codec.ParseUUID(n); err == nil && id == c.AuthorNodeID {
				return i
			}
		}
		return len(nodes)
	}
	r0, r1 := rank(origin[0]), rank(origin[1])
	switch {
	case r0 < r1:
		return 0, true
	case r1 < r0:
		return 1, true
	}
	return 0, false
}

// fieldMerge three-way merges two JSON objects' top-level fields against base (absent base: an
// empty object). The result's key order is side 0's, then side 1's additions, so it is the same
// on every node.
func fieldMerge(base, a, b *string) (string, bool) {
	if a == nil || b == nil {
		return "", false
	}
	oa, ok := parseObject(*a)
	if !ok {
		return "", false
	}
	ob, ok := parseObject(*b)
	if !ok {
		return "", false
	}
	obase := kdbjson.ObjectValue{Fields: map[string]kdbjson.Value{}}
	if base != nil {
		if obase, ok = parseObject(*base); !ok {
			return "", false
		}
	}
	text := func(o kdbjson.ObjectValue, k string) (string, bool) {
		v, ok := o.Fields[k]
		if !ok {
			return "", false
		}
		return kdbjson.ToJSONString(v), true
	}
	out := kdbjson.ObjectValue{Fields: map[string]kdbjson.Value{}}
	keys := append(append(append([]string{}, oa.Keys...), ob.Keys...), obase.Keys...)
	for _, k := range keys {
		if _, done := out.Fields[k]; done {
			continue
		}
		ta, inA := text(oa, k)
		tb, inB := text(ob, k)
		tbase, inBase := text(obase, k)
		var from *kdbjson.ObjectValue
		switch {
		case inA == inB && ta == tb:
			from = &oa
		case inA == inBase && ta == tbase:
			from = &ob // only b changed it
		case inB == inBase && tb == tbase:
			from = &oa // only a changed it
		default:
			return "", false // both changed it, differently
		}
		if v, ok := from.Fields[k]; ok {
			out.Keys = append(out.Keys, k)
			out.Fields[k] = v
		} else {
			out.Fields[k] = nil // removed; marks the key as decided without emitting it
		}
	}
	for k, v := range out.Fields {
		if v == nil {
			delete(out.Fields, k)
		}
	}
	return kdbjson.ToJSONString(out), true
}

func parseObject(s string) (kdbjson.ObjectValue, bool) {
	v, err := kdbjson.ParseValue(s)
	if err != nil {
		return kdbjson.ObjectValue{}, false
	}
	o, ok := v.(kdbjson.ObjectValue)
	return o, ok
}
