package server

import (
	"sync"
	"testing"
	"time"
)

// Frames that arrive one after another run on goroutines that are already there, not one each.
func TestFrameWorkersReuseAGoroutine(t *testing.T) {
	w := newFrameWorkers(64)
	defer w.close()
	const frames = 200
	for i := 0; i < frames; i++ {
		done := make(chan struct{})
		w.run(func() { close(done) })
		<-done
		// A client's next request follows the reply by a round trip; by then the goroutine is
		// back waiting. Without the pause a frame can arrive in the instant between a job's
		// last statement and the goroutine's next receive, which starts a second goroutine -
		// correct, and the reason the bound below is not exactly one.
		time.Sleep(200 * time.Microsecond)
	}
	if got := w.live.Load(); got > 4 {
		t.Fatalf("%d sequential frames left %d goroutines; they are not being reused", frames, got)
	}
}

// Concurrent frames each get a goroutine up to the limit, and all of them run.
func TestFrameWorkersConcurrentUpToLimit(t *testing.T) {
	const limit = 4
	w := newFrameWorkers(limit)
	defer w.close()
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < limit; i++ {
		wg.Add(1)
		w.run(func() { defer wg.Done(); <-release })
	}
	if got := w.live.Load(); got != limit {
		t.Fatalf("%d blocked frames run on %d goroutines", limit, got)
	}
	// One more than the limit waits for a goroutine to come free instead of starting one.
	wg.Add(1)
	extra := make(chan struct{})
	go func() { w.run(func() { defer wg.Done() }); close(extra) }()
	select {
	case <-extra:
		t.Fatal("a frame past the limit was started while every goroutine was busy")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	wg.Wait()
	<-extra
	if got := w.live.Load(); got > limit {
		t.Fatalf("%d goroutines, limit %d", got, limit)
	}
}

// A goroutine that sees no frame for the idle period exits, and the next frame starts a new one.
func TestFrameWorkersExitWhenIdle(t *testing.T) {
	w := newFrameWorkers(8)
	w.idle = 20 * time.Millisecond
	defer w.close()
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		w.run(func() { defer wg.Done(); time.Sleep(5 * time.Millisecond) })
	}
	wg.Wait()
	waitFor(t, "every goroutine to exit", func() bool { return w.live.Load() == 0 })
	done := make(chan struct{})
	w.run(func() { close(done) })
	<-done
}

// Closing lets waiting goroutines go, and a job already running finishes.
func TestFrameWorkersClose(t *testing.T) {
	w := newFrameWorkers(8)
	release, finished := make(chan struct{}), make(chan struct{})
	w.run(func() { <-release; close(finished) })
	idle := make(chan struct{})
	w.run(func() { close(idle) })
	<-idle
	w.close()
	waitFor(t, "the idle goroutine to exit", func() bool { return w.live.Load() == 1 })
	close(release)
	<-finished
	waitFor(t, "every goroutine to exit", func() bool { return w.live.Load() == 0 })
}
