package sql

import (
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/schema"
)

// Statement is a parsed SQL statement (subset).
type Statement interface {
	isStatement()
}

// StmtSelect is a SELECT. Explain marks `EXPLAIN [ANALYZE] SELECT ...`: the query runs exactly as
// it would without it, and the result is one row describing how it ran (see explainResult) rather
// than the query's rows - so a client sees the plan the executor actually chose, including a
// choice it only makes part way through (an abandoned ordered walk), not a prediction of it.
type StmtSelect struct {
	Query   SelectQuery
	Explain bool
}

func (StmtSelect) isStatement() {}

type StmtInsert struct{ Insert InsertStatement }

func (StmtInsert) isStatement() {}

type StmtCreateTable struct{ DDL CreateTableStatement }

func (StmtCreateTable) isStatement() {}

// StmtUpdate is UPDATE t SET ... [WHERE ...] (kdb-spec-layer16 §5).
type StmtUpdate struct{ Update UpdateStatement }

func (StmtUpdate) isStatement() {}

// StmtDelete is DELETE FROM t [WHERE ...] (kdb-spec-layer16 §5).
type StmtDelete struct{ Delete DeleteStatement }

func (StmtDelete) isStatement() {}

// StmtCreateIndex is CREATE [UNIQUE] INDEX name ON t (fields) [USING kind] [WITH (...)]
// (kdb-spec-layer16 §9.2). Using is the upper-cased kind ("HASH", "BTREE", "FULLTEXT",
// "VECTOR") or "" when absent; With holds the option list with lower-cased keys.
type StmtCreateIndex struct {
	Name   string
	Table  string
	Fields []IndexField
	Using  string
	Unique bool
	With   map[string]string
}

func (StmtCreateIndex) isStatement() {}

// IndexField is one indexed path with its FULLTEXT weight (1 when not given).
type IndexField struct {
	Path   string
	Weight float64
}

// StmtDropIndex is DROP INDEX name ON t.
type StmtDropIndex struct {
	Name  string
	Table string
}

func (StmtDropIndex) isStatement() {}

// StmtBegin is BEGIN [WORK | TRANSACTION] or START TRANSACTION: open an explicit transaction.
// Transaction control is not executed by Engine - it is session state, and the session layer
// (server.KdbSession) acts on it.
type StmtBegin struct{}

func (StmtBegin) isStatement() {}

// StmtCommit is COMMIT [WORK | TRANSACTION] (or END [WORK | TRANSACTION]).
type StmtCommit struct{}

func (StmtCommit) isStatement() {}

// StmtRollback is ROLLBACK [WORK | TRANSACTION] (or ABORT).
type StmtRollback struct{}

func (StmtRollback) isStatement() {}

// StmtSetAutoCommit is SET AUTOCOMMIT [=|TO] ON|OFF (also TRUE|FALSE, 1|0): whether a write
// outside an explicit transaction commits as part of its own statement. Session state like the
// rest of transaction control, so the session layer acts on it, not Engine.
type StmtSetAutoCommit struct {
	On bool
}

func (StmtSetAutoCommit) isStatement() {}

// IsTransactionControl reports whether stmt is BEGIN, COMMIT, ROLLBACK or SET AUTOCOMMIT.
func IsTransactionControl(stmt Statement) bool {
	switch stmt.(type) {
	case StmtBegin, StmtCommit, StmtRollback, StmtSetAutoCommit:
		return true
	}
	return false
}

// TargetTable returns the table a statement reads or writes, and false for a statement that names
// none (a table-less SELECT, transaction control).
func TargetTable(stmt Statement) (TableRef, bool) {
	switch s := stmt.(type) {
	case StmtSelect:
		return s.Query.From, s.Query.HasFrom()
	case StmtInsert:
		return s.Insert.Table, true
	case StmtUpdate:
		return s.Update.Table, true
	case StmtDelete:
		return s.Delete.Table, true
	case StmtCreateTable:
		return s.DDL.Table, true
	case StmtCreateIndex:
		return TableRef{Name: s.Table}, s.Table != ""
	}
	return TableRef{}, false
}

// UpdateStatement is the body of an UPDATE. Assignment targets are dotted JSON paths (the
// reserved target "_doc" replaces the whole document); values are evaluated against the
// pre-update document.
type UpdateStatement struct {
	Table       TableRef
	Assignments []Assignment
	Where       Expr
	// Attachments are the SET list's attachment items (attachments.go).
	Attachments []AttachmentChange
	// Removes are the REMOVE clause's dotted paths: fields taken out of the document, as
	// MongoDB's $unset or DynamoDB's REMOVE take them out - not set to null, which SET x = NULL
	// does. A path that is not there, or that runs through something other than an object, is
	// left as it is.
	Removes []string
	// OrderBy, Limit and Returning are the claim clauses: UPDATE ... [ORDER BY ...] [LIMIT n]
	// [RETURNING ...]. ORDER BY with LIMIT picks which matching documents are updated; RETURNING
	// projects each updated document as it is after the update. A statement carrying any of them
	// is Immediate: the server selects, updates and commits it in one step under its write gate
	// (the MongoDB findOneAndUpdate a work queue needs), instead of buffering it on the session.
	OrderBy   []OrderItem
	Limit     *int
	Returning []Projection
}

// Immediate reports an UPDATE that carries ORDER BY, LIMIT or RETURNING - one the server runs
// as its own atomic, auto-committed statement rather than buffering on the session.
func (u UpdateStatement) Immediate() bool {
	return len(u.OrderBy) > 0 || u.Limit != nil || len(u.Returning) > 0
}

// ImmediateUpdate returns stmt's UPDATE when it is Immediate.
func ImmediateUpdate(stmt Statement) (UpdateStatement, bool) {
	if s, ok := stmt.(StmtUpdate); ok && s.Update.Immediate() {
		return s.Update, true
	}
	return UpdateStatement{}, false
}

// Assignment is one SET target = value pair.
type Assignment struct {
	Path  string
	Value Expr
}

// DeleteStatement is the body of a DELETE.
type DeleteStatement struct {
	Table TableRef
	Where Expr
}

// InsertStatement is INSERT INTO ... VALUES ...
type InsertStatement struct {
	Table   TableRef
	Columns []string
	Rows    [][]Expr
	// Attachments are the WITH ATTACHMENT clauses, applied to every inserted row (attachments.go).
	Attachments []AttachmentSpec
	// OnConflict is the ON CONFLICT clause: what to do when the row would claim a value of a
	// unique constraint another document holds. Returning is the RETURNING clause. A statement
	// carrying either is Immediate (see ImmediateInsert).
	OnConflict *OnConflict
	Returning  []Projection
}

// OnConflict is INSERT's ON CONFLICT (columns) DO NOTHING | DO UPDATE SET ... [REMOVE ...]
// [WHERE ...] - an upsert, as PostgreSQL spells it and as Cassandra's INSERT and UPDATE behave by
// key: the row's values of a declared unique constraint (Columns, in any order) name the document
// it is about. When no document holds them, the row is inserted. When one does, the row is not
// inserted and that document is updated by Update instead, or left as it is when Update is nil
// (DO NOTHING). Update's WHERE, if any, further restricts whether the holder is updated.
type OnConflict struct {
	Columns []string
	Update  *UpdateStatement
}

// Immediate reports an INSERT that carries ON CONFLICT or RETURNING - one the server decides and
// commits as its own statement under its write gate, where the holder of a unique value is known
// exactly, instead of buffering it on the session.
func (i InsertStatement) Immediate() bool {
	return i.OnConflict != nil || len(i.Returning) > 0
}

// ImmediateInsert returns stmt's INSERT when it is Immediate.
func ImmediateInsert(stmt Statement) (InsertStatement, bool) {
	if s, ok := stmt.(StmtInsert); ok && s.Insert.Immediate() {
		return s.Insert, true
	}
	return InsertStatement{}, false
}

// CreateTableStatement is CREATE TABLE ...
type CreateTableStatement struct {
	Table   TableRef
	Columns []ColumnDefinition
	// UniqueConstraints are the table-level UNIQUE (a, b, ...) tuples (kdb-spec-layer16 §9.6).
	UniqueConstraints [][]string
}

// ColumnDefinition is one CREATE TABLE column.
type ColumnDefinition struct {
	Name     string
	Type     schema.FieldType
	Required bool
	Indexed  bool
	Unique   bool
}

// TableRef names a table (catalog binding is external).
type TableRef struct {
	Name  string
	Alias string
}

// SelectQuery is a SELECT statement body.
type SelectQuery struct {
	Distinct    bool
	Projections []Projection
	// From is the zero TableRef for a table-less SELECT (`SELECT 1`), which evaluates its
	// projections once against a single synthetic row. Use HasFrom rather than comparing Name
	// directly.
	From    TableRef
	Where   Expr
	GroupBy []Expr
	OrderBy []OrderItem
	Limit   *int
	Offset  int
}

// HasFrom reports whether the query names a table.
//
// An empty name is unambiguous: readIdentifier never yields one, so a blank From can only come
// from a query that had no FROM clause at all.
func (q SelectQuery) HasFrom() bool { return q.From.Name != "" }

// Projection is SELECT list element.
type Projection interface {
	isProjection()
}

type ProjStar struct{}

func (ProjStar) isProjection() {}

type ProjColumn struct {
	Name  string
	Alias string
}

func (ProjColumn) isProjection() {}

type ProjExpression struct {
	Expr  Expr
	Alias string
}

func (ProjExpression) isProjection() {}

// OrderItem is ORDER BY entry.
type OrderItem struct {
	Expr      Expr
	Ascending bool
}

// Expr is a SQL expression AST node.
type Expr interface {
	isExpr()
}

type ExprLiteral struct{ Cell Cell }

func (ExprLiteral) isExpr() {}

type ExprColumnRef struct{ Name string }

func (ExprColumnRef) isExpr() {}

type ExprParameter struct{ Index int }

func (ExprParameter) isExpr() {}

type ExprBinary struct {
	Op          BinaryOp
	Left, Right Expr
}

func (ExprBinary) isExpr() {}

// ExprArith is `left + right`, `-`, `*` or `/` over numbers: integer when both sides are
// integers (division truncates), floating point otherwise, NULL when either side is not a
// number or a division is by zero. What makes `SET attempts = attempts + 1` work.
type ExprArith struct {
	Op          byte // '+', '-', '*' or '/'
	Left, Right Expr
}

func (ExprArith) isExpr() {}

type ExprUnary struct {
	Op   UnaryOp
	Expr Expr
}

func (ExprUnary) isExpr() {}

type ExprFunctionCall struct {
	Name string
	Args []Expr
}

func (ExprFunctionCall) isExpr() {}

// ExprIn is `expr [NOT] IN (v1, v2, ...)`; the NOT form is ExprUnary{UnaryOpNot, ExprIn}.
type ExprIn struct {
	Expr   Expr
	Values []Expr
}

func (ExprIn) isExpr() {}

// ExprBetween is `expr BETWEEN low AND high` (inclusive); NOT BETWEEN wraps it in UnaryOpNot.
type ExprBetween struct {
	Expr      Expr
	Low, High Expr
}

func (ExprBetween) isExpr() {}

// ExprCase is `CASE WHEN cond THEN result [WHEN ...] [ELSE result] END`: the result of the first
// WHEN whose condition holds, else Else, else NULL when there is no ELSE. The simple form,
// `CASE operand WHEN value THEN result ... END`, is parsed into this one with each condition
// `operand = value`, so it compares the way `=` does everywhere else.
type ExprCase struct {
	Whens []CaseWhen
	Else  Expr // nil: no ELSE, so NULL
}

// CaseWhen is one `WHEN Cond THEN Then` arm of an ExprCase.
type CaseWhen struct {
	Cond Expr
	Then Expr
}

func (ExprCase) isExpr() {}

// ExprMatch is MATCH(index_or_field, query) - a full-text predicate (true for hits) or a score
// projection (BM25, 0 for non-hits). Requires a FULLTEXT index (kdb-spec-layer16 §9.1).
type ExprMatch struct {
	IndexOrField string
	Query        Expr
}

func (ExprMatch) isExpr() {}

// ExprSimilarity is SIMILARITY(field, vector) - the vector-index metric score for a document.
// Vector is a vector literal (ExprLiteral{CellJSON}) or a ParamVector parameter.
type ExprSimilarity struct {
	Field  string
	Vector Expr
}

func (ExprSimilarity) isExpr() {}

// ExprFuse is FUSE(arm1, arm2[, 'rrf' | 'weighted']): rank fusion over MATCH/SIMILARITY arms.
// Mode is "rrf" (default) or "weighted".
type ExprFuse struct {
	Arms []Expr
	Mode string
}

func (ExprFuse) isExpr() {}

// BinaryOp is a binary operator.
type BinaryOp int

const (
	BinaryOpEQ BinaryOp = iota
	BinaryOpNE
	BinaryOpLT
	BinaryOpLE
	BinaryOpGT
	BinaryOpGE
	BinaryOpAnd
	BinaryOpOr
	BinaryOpLike
	BinaryOpILike
)

// UnaryOp is a unary operator.
type UnaryOp int

const (
	UnaryOpNot UnaryOp = iota
	UnaryOpIsNull
)

// Cell is a runtime SQL value.
type Cell interface {
	isCell()
}

type CellNull struct{}

func (CellNull) isCell() {}

type CellString struct{ Value string }

func (CellString) isCell() {}

type CellLong struct{ Value int64 }

func (CellLong) isCell() {}

type CellDouble struct{ Value float64 }

func (CellDouble) isCell() {}

type CellJSON struct{ JSON string }

func (CellJSON) isCell() {}

// CellBool is a boolean value. It is produced by TRUE/FALSE literals and ParamBool parameters
// (so DML writes JSON booleans, not 0/1); a document's boolean field still projects as CellLong
// 0/1 for wire compatibility. Comparisons treat CellBool and CellLong 0/1 as the same type.
type CellBool struct{ Value bool }

func (CellBool) isCell() {}

// Parameter is a bound query parameter.
type Parameter interface {
	isParameter()
}

type ParamString struct{ Value string }

func (ParamString) isParameter() {}

type ParamInt struct{ Value int64 }

func (ParamInt) isParameter() {}

type ParamDouble struct{ Value float64 }

func (ParamDouble) isParameter() {}

type ParamBool struct{ Value bool }

func (ParamBool) isParameter() {}

type ParamNull struct{}

func (ParamNull) isParameter() {}

// ParamVector is the vector parameter type (kdb-spec-layer16 §9.1): a JSON array of numbers on
// the wire, bound as the query vector of SIMILARITY(field, ?).
type ParamVector struct{ Value []float32 }

func (ParamVector) isParameter() {}

// QueryContext carries execution state.
type QueryContext struct {
	NamespaceID string
	Schema      schema.KdbSchema
	AtCommit    *codec.Hash
	Parameters  []Parameter
	MaxRows     int
	// RowBudget caps how many rows a scan may *examine*, as opposed to MaxRows which caps how
	// many it returns - kdb-spec-layer13 Component 48 §5.2, closing §2.8's "no bound on scan
	// work" gap. 0 means unlimited.
	//
	// The distinction is the whole point: a `SELECT ... WHERE <selective predicate>` over a
	// namespace of ten million documents returns almost nothing and so respects any MaxRows
	// comfortably, while still reading every one of those ten million documents into memory to
	// decide that. Bounding the result bounds what the client sees; only bounding the work
	// bounds what the server spends.
	RowBudget int
	// Stats, when non-nil, is filled by the executor with what the query actually cost - rows
	// examined and bytes materialized. This is the measured "actual" that admission control's
	// cost model learns from (kdb-spec-layer13 Component 48 §5.2, P2 "cost is estimated, then
	// measured"): unlike a process-wide allocation counter, it is exact and attributable to
	// this query alone, so it stays meaningful under concurrency.
	Stats *ExecStats
	// Page, when non-nil, makes a SELECT return one page of its result instead of failing when
	// the whole result exceeds MaxRows. See PageRequest.
	Page *PageRequest

	// keyset and scanAfter are set by executePage for a keyset page: rows come in document id
	// order, starting after scanAfter (nil: from the first), and the result records each row's
	// document id.
	keyset    bool
	scanAfter *codec.UUID
	// noIDOrder turns off serving ORDER BY kdb_id as a keyset scan, for the retry after an
	// adapter turned out not to scan in order.
	noIDOrder bool

	// attach is the query's attachment table access, set by ExecuteSelect (attachments.go).
	attach *attachEnv
	// RetainedLimit bounds the bytes a query may hold while it runs (ExecStats.RetainedBytes:
	// the documents it keeps and the rows it builds); past it the query fails with a
	// RetainedLimitError instead of growing until the process runs out of memory. 0: no limit.
	// Requires Stats.
	RetainedLimit int64
}

// PageRequest asks for rows [Offset, Offset+Size) of a SELECT's result, in the order the query
// produces them (its ORDER BY, else the namespace's document order, which is stable at one
// commit). Offset counts from the start of the query's own result, after its OFFSET and within
// its LIMIT. Each page re-runs the query, so the caller pins AtCommit across pages to keep them
// consistent; a query with ORDER BY pays its sort on every page.
//
// Keyset paging. A query with no ORDER BY, DISTINCT, GROUP BY or OFFSET over storage that scans in
// id order (storage.OrderedScanner) is paged by key instead: its rows come in document id order,
// and the next page passes the last delivered row's document back as After and starts right
// after it - paying for the page, not for every row before it. Offset still
// counts the rows returned so far, for the query's LIMIT. The key is a row's document id
// (QueryResult.RowDocIDs). OffsetOnly forces the offset path - for
// a continuation that was issued without a key (by a build before keyset paging, or for a query
// that was not eligible), whose rows were in a different order.
type PageRequest struct {
	Offset     int
	Size       int
	After      *codec.UUID
	OffsetOnly bool
}

// ExecStats records what a query actually cost while it ran. All counters are additive across
// the executor's phases (id resolution, predicate evaluation, materialization, projection).
type ExecStats struct {
	// RowsExamined is how many rows the query looked at - the quantity RowBudget bounds -
	// including rows a predicate then discarded.
	RowsExamined int
	// DocsRead is how many document fetches DocBytesRead spans - DocBytesRead/DocsRead is the
	// query's mean observed document size.
	DocsRead int
	// DocBytesRead is the total document JSON bytes fetched from storage, including transient
	// reads made only to evaluate a predicate.
	DocBytesRead int64
	// RetainedBytes is the executor's peak simultaneously-held materialization: result
	// documents plus projected row cells. This is the number an admission grant should have
	// reserved (before response encoding, which the server accounts for separately).
	RetainedBytes int64
	// IndexBehind reports that an index walk that would have served the query could not, because
	// the index no longer serves the requested commit exactly (commits landed since it was
	// chosen). A caller free to pick a newer commit can retry there (KdbServerRuntime's queue
	// claim does).
	IndexBehind bool
}

// addExamined counts one examined row. Nil-safe so call sites need no guard.
func (s *ExecStats) addExamined(n int) {
	if s != nil {
		s.RowsExamined += n
	}
}

// markIndexBehind records ExecStats.IndexBehind. Nil-safe.
func (s *ExecStats) markIndexBehind() {
	if s != nil {
		s.IndexBehind = true
	}
}

// addDocRead counts one document fetch of n bytes. Nil-safe.
func (s *ExecStats) addDocRead(n int) {
	if s != nil {
		s.DocsRead++
		s.DocBytesRead += int64(n)
	}
}

// addRetained counts n bytes materialized into the result being built. Nil-safe.
func (s *ExecStats) addRetained(n int64) {
	if s != nil {
		s.RetainedBytes += n
	}
}

// QueryResult is a SELECT or DDL result set.
type QueryResult struct {
	Columns       []ResultColumn
	Rows          []QueryRow
	RowsAffected  int
	GeneratedIDs  []string
	AppliedSchema *schema.KdbSchema
	// Plan names the access path the executor chose (kdb-spec-layer16 §9.3): "fullscan",
	// "index:eq(field)", "index:range(field)", "index:in(field)", "fulltext(name)",
	// "vector(field)", "fuse(...)". Tests assert on it to prove an index was used.
	Plan string
	// More is set on a paged SELECT when rows remain after this page.
	More bool
	// RowDocIDs is set on a keyset page (PageRequest): each returned row's document id. The next
	// page starts after the last row the caller actually delivered - which is the last of these,
	// unless the caller ends the page early (the server's reply byte cap does).
	RowDocIDs []codec.UUID
}

// DMLResult is the outcome of INSERT (operations for commit).
type DMLResult struct {
	Operations   []document.Op
	RowsAffected int
	GeneratedIDs []string
	// Columns and Rows are an UPDATE's RETURNING result: one row per updated document, as it is
	// after the update. Empty without RETURNING.
	Columns []ResultColumn
	Rows    []QueryRow
}

// QueryRow is one result row.
type QueryRow struct {
	Values []Cell
}

// ResultColumn describes a column in the result.
type ResultColumn struct {
	Name    string
	SQLType string
	Source  ColumnSource
}

// ColumnSource classifies result column origin.
type ColumnSource int

const (
	ColumnSourceSchemaField ColumnSource = iota
	ColumnSourceKdbID
	ColumnSourceDocJSON
	ColumnSourceExpression
)

// PhysicalPlan is a minimal scan plan.
type PhysicalPlan interface {
	isPhysicalPlan()
}

type PlanFullScan struct{ Label string }

func (PlanFullScan) isPhysicalPlan() {}

// PlanSingleRow produces exactly one synthetic row and reads no storage - the plan for a
// table-less SELECT such as `SELECT 1`.
type PlanSingleRow struct{}

func (PlanSingleRow) isPhysicalPlan() {}

type PlanFilter struct {
	Predicate Expr
	Input     PhysicalPlan
}

func (PlanFilter) isPhysicalPlan() {}

type PlanLimit struct {
	Limit, Offset int
	Input         PhysicalPlan
}

func (PlanLimit) isPhysicalPlan() {}

// PlanIndexLookup resolves ids through the executor's IndexProvider (kdb-spec-layer16 §9.3).
// Kind is "eq", "range", or "in"; the executor falls back to a full scan when the provider
// reports no usable index. Every WHERE conjunct, including the indexed one, is re-checked by the
// residual filter, so a provider that returns a superset is still correct.
type PlanIndexLookup struct {
	Kind          string
	Field         string
	Value         Expr   // eq
	Values        []Expr // in
	Low, High     Expr   // range (nil = unbounded)
	LowInclusive  bool
	HighInclusive bool
	Input         PhysicalPlan // the fallback when the index is unavailable
}

func (PlanIndexLookup) isPhysicalPlan() {}

// PlanSearch resolves ids from a MATCH / SIMILARITY / FUSE expression, in rank order.
type PlanSearch struct {
	Expr  Expr
	Label string
}

func (PlanSearch) isPhysicalPlan() {}
