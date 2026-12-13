package script

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/dop251/goja"
	"github.com/dop251/goja/ast"
	"github.com/dop251/goja/parser"
)

// Stepping through a procedure.
//
// goja has no debugger: nothing to set a breakpoint with, no way to pause a running program and
// look at it. What an operator wants from one, though, is to see which lines ran, in what order,
// and what the variables held at each - and that can be recorded instead of paused for. So
// CallStepped rewrites the procedure's source to report before every statement, runs the
// rewritten source once, and returns the record. Whoever reads it can then walk forward and back
// through the run at leisure, which a live debugger cannot do.
//
// The rewriting adds a call in front of each statement, on the same line, so line numbers are
// those of the source as written. It does not change what the procedure computes: the added call
// only reads. A stepped run is nonetheless for looking at, never for deciding a merge - Call does
// that, with the source untouched.

// Step is one statement about to run.
type Step struct {
	// Line is the statement's line in the source, from 1.
	Line int `json:"line"`
	// Source is that line of the source, trimmed.
	Source string `json:"source"`
	// Changed holds the variables in scope whose value differs from the previous step's, as
	// JSON text cut to stepValueChars. A variable not yet declared, or holding a function, is
	// left out.
	Changed map[string]string `json:"changed,omitempty"`
}

// StepTrace is a stepped run's record.
type StepTrace struct {
	Steps []Step `json:"steps"`
	// Truncated is true when the run made more steps than were asked for; it ran to the end
	// regardless, and only the first ones were kept.
	Truncated bool `json:"truncated"`
}

const (
	// DefaultMaxSteps is how many steps CallStepped keeps when asked for none in particular.
	DefaultMaxSteps = 500
	// MaxSteps is the most it will keep.
	MaxSteps       = 5000
	stepValueChars = 160
	stepMaxNames   = 48
	stepFunction   = "__kdb_step"
)

// CallStepped runs source's main(args) as Call does, recording each statement as it is reached.
// The trace is returned even when the call fails, up to where it failed.
func (r *Runtime) CallStepped(ctx context.Context, source string, mode Mode, host Host, argsJSON string, maxSteps int) (Result, StepTrace, error) {
	// The untouched source first: a source that does not compile is reported as that, not as a
	// failure of the rewriting.
	if _, err := r.program(source); err != nil {
		return Result{}, StepTrace{}, err
	}
	rewritten, names, err := instrument(source)
	if err != nil {
		return Result{}, StepTrace{}, fmt.Errorf("%w: preparing the source for stepping: %v", ErrRuntime, err)
	}
	prog, err := goja.Compile("kdb:procedure/stepped", rewritten, true)
	if err != nil {
		return Result{}, StepTrace{}, fmt.Errorf("%w: the source could not be prepared for stepping: %v", ErrRuntime, err)
	}
	if maxSteps <= 0 {
		maxSteps = DefaultMaxSteps
	}
	if maxSteps > MaxSteps {
		maxSteps = MaxSteps
	}
	lines := strings.Split(source, "\n")
	trace := StepTrace{Steps: []Step{}}
	last := map[string]string{}
	prepare := func(vm *goja.Runtime) error {
		// Taken now, before the procedure's source can replace JSON.
		stringify, ok := goja.AssertFunction(vm.Get("JSON").ToObject(vm).Get("stringify"))
		if !ok {
			return fmt.Errorf("%w: JSON.stringify is unavailable", ErrRuntime)
		}
		// A name that already means something before the source runs is a built-in, not one of
		// the procedure's variables.
		var watch []string
		for _, n := range names {
			if vm.Get(n) == nil {
				watch = append(watch, n)
			}
		}
		return vm.Set(stepFunction, func(c goja.FunctionCall) goja.Value {
			if len(trace.Steps) >= maxSteps {
				trace.Truncated = true
				return goja.Undefined()
			}
			line := int(c.Argument(0).ToInteger())
			step := Step{Line: line}
			if line >= 1 && line <= len(lines) {
				step.Source = strings.TrimSpace(lines[line-1])
			}
			if read, ok := goja.AssertFunction(c.Argument(1)); ok {
				for _, n := range watch {
					v, err := read(goja.Undefined(), vm.ToValue(n))
					if err != nil || v == nil || goja.IsUndefined(v) {
						continue // not declared here, or not yet
					}
					if _, isFn := goja.AssertFunction(v); isFn {
						continue
					}
					text := "null"
					if !goja.IsNull(v) {
						out, err := stringify(goja.Undefined(), v)
						if err != nil || out == nil || goja.IsUndefined(out) {
							continue
						}
						text = out.String()
					}
					if len(text) > stepValueChars {
						text = text[:stepValueChars] + "…"
					}
					if prev, seen := last[n]; seen && prev == text {
						continue
					}
					last[n] = text
					if step.Changed == nil {
						step.Changed = map[string]string{}
					}
					step.Changed[n] = text
				}
			}
			trace.Steps = append(trace.Steps, step)
			return goja.Undefined()
		})
	}
	res, err := r.run(ctx, prog, mode, host, argsJSON, prepare)
	return res, trace, err
}

// instrument returns source with a report in front of every statement, and the names the source
// uses, which are the candidates for variables worth showing.
func instrument(source string) (string, []string, error) {
	program, err := parser.ParseFile(nil, "", source, 0)
	if err != nil {
		return "", nil, err
	}
	w := &stepWalker{source: source, names: map[string]bool{}}
	w.walk(reflect.ValueOf(program))
	sort.Ints(w.at)
	var b strings.Builder
	prev := 0
	for i, off := range w.at {
		if off < prev || off > len(source) || (i > 0 && off == w.at[i-1]) {
			continue
		}
		off = statementStart(source, off, prev)
		b.WriteString(source[prev:off])
		line := 1 + strings.Count(source[:off], "\n")
		// The function handed over reads a variable by name where the statement stands, so the
		// recorder sees the scope the statement is in.
		fmt.Fprintf(&b, "%s(%d,function(n){return eval(n)});", stepFunction, line)
		prev = off
	}
	b.WriteString(source[prev:])
	names := make([]string, 0, len(w.names))
	for n := range w.names {
		names = append(names, n)
	}
	sort.Strings(names)
	if len(names) > stepMaxNames {
		names = names[:stepMaxNames]
	}
	return b.String(), names, nil
}

// statementStart moves off back over any opening parentheses the statement begins with. The
// parser drops parentheses, so a statement like (function () { ... })() is reported as starting
// at "function"; a report inserted there would land inside the parentheses.
func statementStart(source string, off, floor int) int {
	for i := off - 1; i >= floor; i-- {
		switch source[i] {
		case ' ', '\t', '\r', '\n':
			continue
		case '(':
			off = i
			continue
		}
		break
	}
	return off
}

var statementListType = reflect.TypeOf([]ast.Statement(nil))

// stepWalker finds where statements begin and which names are used. It walks the tree by
// reflection rather than by a switch over every node type, so a node type added to the parser is
// still walked into.
type stepWalker struct {
	source string
	at     []int
	names  map[string]bool
}

func (w *stepWalker) walk(v reflect.Value) {
	switch v.Kind() {
	case reflect.Interface, reflect.Ptr:
		if v.IsNil() {
			return
		}
		if id, ok := v.Interface().(*ast.Identifier); ok {
			w.names[id.Name.String()] = true
			return
		}
		w.walk(v.Elem())
	case reflect.Struct:
		if v.Type().PkgPath() != "github.com/dop251/goja/ast" {
			return // positions, the file: not part of the tree
		}
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				w.walk(v.Field(i))
			}
		}
	case reflect.Slice:
		if v.Type() == statementListType {
			w.list(v.Interface().([]ast.Statement))
		}
		for i := 0; i < v.Len(); i++ {
			w.walk(v.Index(i))
		}
	}
}

// list notes where each statement of a statement list begins. Only statements in a list are
// reported: a list is the one place another statement can always be added in front.
func (w *stepWalker) list(statements []ast.Statement) {
	prologue := true
	for _, st := range statements {
		switch s := st.(type) {
		case *ast.ExpressionStatement:
			// "use strict" and its like must stay first to mean anything.
			if _, isString := s.Expression.(*ast.StringLiteral); isString && prologue {
				continue
			}
		case *ast.FunctionDeclaration, *ast.ClassDeclaration, *ast.EmptyStatement:
			// Declarations are in effect before anything runs; nothing happens at their line.
			prologue = false
			continue
		case nil:
			continue
		}
		prologue = false
		off := int(st.Idx0()) - 1
		if s, isIf := st.(*ast.IfStatement); isIf && off < 0 {
			off = w.ifStart(s)
		}
		if off < 0 {
			continue // a statement the parser gives no position for is not reported
		}
		w.at = append(w.at, off)
	}
}

// ifStart finds where an if statement begins. The parser records no position for the keyword, so
// it is found from the condition: back over the parentheses around it, to the "if" before them.
func (w *stepWalker) ifStart(s *ast.IfStatement) int {
	if s.Test == nil {
		return -1
	}
	off := statementStart(w.source, int(s.Test.Idx0())-1, 0)
	for off > 0 && strings.ContainsRune(" \t\r\n", rune(w.source[off-1])) {
		off--
	}
	if off < 2 || w.source[off-2:off] != "if" {
		return -1
	}
	return off - 2
}
