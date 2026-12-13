package server

import (
	"strings"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/wire"
)

func TestOpStatsSummarisesByKind(t *testing.T) {
	s := NewOpStats()
	none := func() (string, string) { t.Fatal("a fast request was described as slow"); return "", "" }
	for i := 0; i < 98; i++ {
		s.record(OpSelect, 300*time.Microsecond, false, none)
	}
	s.record(OpSelect, 5*time.Millisecond, true, none)
	longSQL := "SELECT " + strings.Repeat("x", 500)
	s.record(OpSelect, 80*time.Millisecond, false, func() (string, string) { return "app/orders", longSQL })
	s.record(OpUpsert, 2*time.Millisecond, false, none)

	snap := s.Snapshot()
	if snap.Total != 101 || len(snap.Kinds) != 2 {
		t.Fatalf("snapshot: %+v", snap)
	}
	sel := snap.Kinds[0]
	if sel.Kind != "select" || sel.Count != 100 || sel.Errors != 1 || sel.MaxMs != 80 {
		t.Fatalf("select: %+v", sel)
	}
	// 98 of 100 took 0.3 ms, which sits in the 256-512 microsecond bucket.
	if sel.P50Ms < 0.256 || sel.P50Ms > 0.512 || sel.P95Ms < 0.256 || sel.P95Ms > 0.512 {
		t.Fatalf("percentiles outside the bucket the samples are in: %+v", sel)
	}
	if sel.P99Ms < 4.096 || sel.P99Ms > 8.192 {
		t.Fatalf("p99: %+v", sel)
	}
	if want := (98*0.3 + 5 + 80) / 100; sel.MeanMs < want-0.001 || sel.MeanMs > want+0.001 {
		t.Fatalf("mean %v, want %v", sel.MeanMs, want)
	}
	if snap.SlowTotal != 1 || len(snap.Slow) != 1 {
		t.Fatalf("slow: %+v", snap.Slow)
	}
	slow := snap.Slow[0]
	if slow.Namespace != "app/orders" || slow.ElapsedMs != 80 || len(slow.Detail) > slowDetailChars+len("…") {
		t.Fatalf("slow entry: %+v", slow)
	}
}

func TestOpStatsKeepsTheNewestSlowRequests(t *testing.T) {
	s := NewOpStats()
	s.SetSlowThreshold(time.Millisecond)
	for i := 0; i < slowRingSize+10; i++ {
		d := time.Duration(i+1) * time.Millisecond
		s.record(OpWrite, d, false, func() (string, string) { return "", "" })
	}
	snap := s.Snapshot()
	if snap.SlowTotal != slowRingSize+10 || len(snap.Slow) != slowRingSize {
		t.Fatalf("kept %d of %d", len(snap.Slow), snap.SlowTotal)
	}
	if snap.Slow[0].ElapsedMs != float64(slowRingSize+10) || snap.Slow[len(snap.Slow)-1].ElapsedMs != 11 {
		t.Fatalf("order: first %v last %v", snap.Slow[0].ElapsedMs, snap.Slow[len(snap.Slow)-1].ElapsedMs)
	}
}

func TestOpKindOf(t *testing.T) {
	for _, c := range []struct {
		msg  wire.Message
		want OpKind
	}{
		{wire.SqlExecMessage{SQL: "  select * from t"}, OpSelect},
		{wire.SqlExecMessage{SQL: "INSERT INTO t VALUES (1)"}, OpWrite},
		{wire.TxCommitMessage{}, OpCommit},
		{wire.UpsertMessage{}, OpUpsert},
		{wire.DocumentGetMessage{}, OpGet},
		{wire.HandshakeMessage{}, OpOther},
	} {
		if got := opKindOf(c.msg); got != c.want {
			t.Errorf("%T: %v, want %v", c.msg, got, c.want)
		}
	}
	errText := "no"
	if !replyFailed(wire.SqlResultMessage{Error: &errText}) || replyFailed(wire.SqlResultMessage{}) {
		t.Fatal("replyFailed misreads a SQL result")
	}
}

func BenchmarkOpStatsRecord(b *testing.B) {
	s := NewOpStats()
	none := func() (string, string) { return "", "" }
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			start := time.Now()
			s.record(OpSelect, time.Since(start)+time.Microsecond, false, none)
		}
	})
}
