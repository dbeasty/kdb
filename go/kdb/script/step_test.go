package script

import (
	"context"
	"errors"
	"strings"
	"testing"
)

const steppedSource = `// newest wins, unless one side is cancelled
function newer(a, b) {
  return a.timestampMicros >= b.timestampMicros ? "local" : "remote";
}
function main(conflict) {
  var qty = 0;
  for (var i = 0; i < 2; i++) {
    qty += 10;
  }
  if (conflict.local.doc.status === "cancelled") {
    return { take: "remote" };
  }
  let side = newer(conflict.local, conflict.remote);
  return { take: side };
}`

const steppedArgs = `{"local":{"doc":{"status":"open"},"timestampMicros":2},"remote":{"doc":{},"timestampMicros":1}}`

func TestCallSteppedRecordsEachStatementAndItsVariables(t *testing.T) {
	r := New(Limits{})
	res, trace, err := r.CallStepped(context.Background(), steppedSource, ModePure, nil, steppedArgs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Value != `{"take":"local"}` {
		t.Fatalf("returned %s", res.Value)
	}
	// The same answer as an ordinary call: stepping only watches.
	plain, err := r.Call(context.Background(), steppedSource, ModePure, nil, steppedArgs)
	if err != nil || plain.Value != res.Value {
		t.Fatalf("plain call: %v %v", plain.Value, err)
	}
	var lines []int
	for _, s := range trace.Steps {
		lines = append(lines, s.Line)
	}
	want := []int{6, 7, 8, 8, 10, 13, 3, 14}
	if len(lines) != len(want) {
		t.Fatalf("lines %v, want %v", lines, want)
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Fatalf("lines %v, want %v", lines, want)
		}
	}
	if trace.Steps[0].Source != "var qty = 0;" {
		t.Fatalf("first step's source: %q", trace.Steps[0].Source)
	}
	// qty is 0 when the loop is reached, 10 at the second pass of its body, 20 after it.
	if got := trace.Steps[1].Changed["qty"]; got != "0" {
		t.Fatalf("qty at the loop: %q (%+v)", got, trace.Steps[1])
	}
	if got := trace.Steps[3].Changed["qty"]; got != "10" {
		t.Fatalf("qty at the second pass: %q", got)
	}
	if got := trace.Steps[4].Changed["qty"]; got != "20" {
		t.Fatalf("qty after the loop: %q", got)
	}
	// A let is not readable before its declaration has run, and is afterwards.
	if _, early := trace.Steps[5].Changed["side"]; early {
		t.Fatal("side was reported before it was declared")
	}
	if got := trace.Steps[7].Changed["side"]; got != `"local"` {
		t.Fatalf("side at the return: %q", got)
	}
	// Functions are not variables worth showing.
	for _, s := range trace.Steps {
		if _, ok := s.Changed["newer"]; ok {
			t.Fatal("a function was reported as a variable")
		}
	}
}

func TestCallSteppedKeepsTheTraceWhenTheProcedureThrows(t *testing.T) {
	src := "function main(c) {\n  var a = 1;\n  throw new Error('no');\n}"
	_, trace, err := New(Limits{}).CallStepped(context.Background(), src, ModePure, nil, `{}`, 0)
	if !errors.Is(err, ErrRuntime) {
		t.Fatalf("err: %v", err)
	}
	if len(trace.Steps) != 2 || trace.Steps[1].Line != 3 {
		t.Fatalf("trace: %+v", trace.Steps)
	}
}

func TestCallSteppedStopsRecordingAtTheLimit(t *testing.T) {
	src := "function main(c) {\n  var n = 0;\n  for (var i = 0; i < 1000; i++) {\n    n += i;\n  }\n  return { n: n };\n}"
	res, trace, err := New(Limits{}).CallStepped(context.Background(), src, ModePure, nil, `{}`, 10)
	if err != nil || res.Value != `{"n":499500}` {
		t.Fatalf("result %v, %v", res.Value, err)
	}
	if len(trace.Steps) != 10 || !trace.Truncated {
		t.Fatalf("kept %d steps, truncated %v", len(trace.Steps), trace.Truncated)
	}
}

func TestInstrumentHandlesAwkwardSource(t *testing.T) {
	for name, src := range map[string]string{
		"directive":     "'use strict';\nfunction main(c) { return { take: 'local' }; }",
		"parenthesised": "(function () { globalThis.k = 1; })();\nfunction main(c) { (c.x); return { take: 'local' }; }",
		"switch":        "function main(c) {\n  switch (c.k) {\n    case 1: return { take: 'local' };\n    default: return { take: 'remote' };\n  }\n}",
		"arrow":         "const pick = (c) => { return 'local'; };\nfunction main(c) { return { take: [1].map(x => pick(c))[0] }; }",
		"try":           "function main(c) {\n  try { c.none.x; } catch (e) { return { take: 'remote' }; } finally { c.k = 2; }\n}",
		"unbraced":      "function main(c) {\n  if (c.k) return { take: 'local' };\n  else return { take: 'remote' };\n}",
		"template":      "function main(c) {\n  var s = `a${c.k}b`;\n  return { doc: { s: s } };\n}",
		"label":         "function main(c) {\n  outer: for (var i = 0; i < 3; i++) { for (;;) { break outer; } }\n  return { take: 'local' };\n}",
	} {
		t.Run(name, func(t *testing.T) {
			r := New(Limits{})
			plain, err := r.Call(context.Background(), src, ModePure, nil, `{"k":1}`)
			if err != nil {
				t.Fatalf("the source itself fails: %v", err)
			}
			stepped, trace, err := r.CallStepped(context.Background(), src, ModePure, nil, `{"k":1}`, 0)
			if err != nil {
				rewritten, _, _ := instrument(src)
				t.Fatalf("stepped: %v\nrewritten:\n%s", err, rewritten)
			}
			if stepped.Value != plain.Value {
				t.Fatalf("stepping changed the answer: %s, plain %s", stepped.Value, plain.Value)
			}
			if len(trace.Steps) == 0 {
				t.Fatal("no steps recorded")
			}
		})
	}
	// Every kind of statement is reported at its own line.
	kinds := "function main(c) {\n" +
		"  var a = 1;\n" + // 2
		"  let b = 2;\n" + // 3
		"  if ((a) < b) { a = 5; }\n" + // 4, and its body on 4
		"  while (a > 4) { a--; }\n" + // 5, body on 5
		"  do { b++; } while (b < 3);\n" + // 6, body on 6
		"  for (var k in { x: 1 }) { a += 1; }\n" + // 7, body on 7
		"  for (var v of [1]) { a += v; }\n" + // 8, body on 8
		"  switch (a) { default: b = 9; }\n" + // 9, case body on 9
		"  try { throw new Error('x'); } catch (e) { a = 0; }\n" + // 10, throw on 10, catch body on 10
		"  a++;\n" + // 11
		"  return { doc: { a: a, b: b } };\n" + // 12
		"}"
	_, trace, err := New(Limits{}).CallStepped(context.Background(), kinds, ModePure, nil, `{}`, 0)
	if err != nil {
		t.Fatal(err)
	}
	perLine := map[int]int{}
	for _, s := range trace.Steps {
		perLine[s.Line]++
	}
	for line, want := range map[int]int{2: 1, 3: 1, 4: 2, 5: 2, 6: 2, 7: 2, 8: 2, 9: 2, 10: 3, 11: 1, 12: 1} {
		if perLine[line] != want {
			t.Errorf("line %d: %d steps, want %d (%v)", line, perLine[line], want, perLine)
		}
	}
	if _, _, err := New(Limits{}).CallStepped(context.Background(), "function main( {", ModePure, nil, `{}`, 0); !errors.Is(err, ErrCompile) {
		t.Fatalf("a source that does not compile: %v", err)
	}
	if rewritten, _, _ := instrument("'use strict';\nvar a = 1;"); !strings.HasPrefix(rewritten, "'use strict';") {
		t.Fatalf("the directive is no longer first: %s", rewritten)
	}
}
