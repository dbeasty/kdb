package server

import (
	"sync/atomic"
	"time"
)

// frameWorkerIdle is how long a connection's request goroutine waits for another frame before
// it exits. Long enough that a client working through a queue keeps its goroutines between
// requests; short enough that a burst does not leave its goroutines behind for the life of an
// idle connection.
const frameWorkerIdle = 10 * time.Second

// frameWorkers runs one connection's frames on goroutines that outlive the frame.
//
// A goroutine starts with a small stack and a request grows it several times on its way down
// through dispatch, the engine and the reply encoder - copying the stack each time. With a
// goroutine per frame every request paid for that growth again: about 15% of server CPU on
// point reads, and some of it while holding a namespace's write gate. A goroutine that takes
// the next frame keeps the stack the last one grew.
//
// Only the connection's reader goroutine calls run and close. There are never more than limit
// goroutines, and one that sees no frame for frameWorkerIdle exits.
type frameWorkers struct {
	jobs  chan func()
	limit int32
	live  atomic.Int32
	idle  time.Duration
}

func newFrameWorkers(limit int) *frameWorkers {
	return &frameWorkers{jobs: make(chan func()), limit: int32(limit), idle: frameWorkerIdle}
}

// run hands job to a waiting goroutine, or starts one when none is waiting and the connection
// is under its limit. At the limit it waits for one to come free.
func (w *frameWorkers) run(job func()) {
	select {
	case w.jobs <- job:
		return
	default:
	}
	if w.live.Load() >= w.limit {
		// Every goroutine is busy, so none is on its way out: an exit only follows an idle
		// wait, and a goroutine that finishes its job finds this send before its timer.
		// Should one exit anyway, the timeout below starts a replacement.
		t := time.NewTimer(w.idle)
		defer t.Stop()
		select {
		case w.jobs <- job:
			return
		case <-t.C:
		}
	}
	w.live.Add(1)
	go w.loop(job)
}

func (w *frameWorkers) loop(job func()) {
	defer w.live.Add(-1)
	job()
	t := time.NewTimer(w.idle)
	defer t.Stop()
	for {
		select {
		case job, ok := <-w.jobs:
			if !ok {
				return
			}
			job()
			t.Reset(w.idle)
		case <-t.C:
			return
		}
	}
}

// close lets the goroutines exit once their current jobs finish. It does not wait for them.
func (w *frameWorkers) close() { close(w.jobs) }
