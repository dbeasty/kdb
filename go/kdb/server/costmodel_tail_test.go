package server

import (
	"math/rand"
	"testing"
)

// The maintained p95 is the sorted window's p95 after every add, whatever the stream looks
// like: constant, few distinct values (ties with the tail), drifting, and spiky.
func TestReservoirTailMatchesSortedWindow(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	streams := map[string]func(i int) float64{
		"constant": func(int) float64 { return 1024 },
		"ties":     func(int) float64 { return float64(rng.Intn(3)) },
		"uniform":  func(int) float64 { return rng.Float64() * 1e6 },
		"drift":    func(i int) float64 { return float64(i) + rng.Float64()*50 },
		"falling":  func(i int) float64 { return 1e6 - float64(i) },
		"spikes": func(int) float64 {
			if rng.Intn(20) == 0 {
				return 1e9
			}
			return 100
		},
	}
	for name, next := range streams {
		t.Run(name, func(t *testing.T) {
			var r reservoir
			for i := 0; i < 20*reservoirSize; i++ {
				r.add(next(i))
				if got, want := r.p95(), r.quantile(0.95); got != want {
					t.Fatalf("after %d adds: maintained p95 %v, sorted window gives %v", i+1, got, want)
				}
			}
		})
	}
}

// A restored reservoir has no maintained p95 yet and must still answer from its samples.
func TestRestoredReservoirAnswersBeforeItsFirstAdd(t *testing.T) {
	m := NewCostModel()
	for i := 1; i <= 40; i++ {
		m.ObserveDocSize("ns", i*100)
	}
	want := m.EstimatePointRead("ns")
	state, err := m.SnapshotState()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewCostModel()
	restored.RestoreState(state)
	if got := restored.EstimatePointRead("ns"); got != want {
		t.Fatalf("restored estimate %d, want %d", got, want)
	}
}

func BenchmarkPointReadCostModel(b *testing.B) {
	m := NewCostModel()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			est := m.EstimatePointRead("ns")
			m.ObserveDocSize("ns", 1024)
			m.ObservePointReadActual("ns", est, 2048)
		}
	})
}
