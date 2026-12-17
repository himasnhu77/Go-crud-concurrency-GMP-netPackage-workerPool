package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// Every submitted job must run exactly once.
func TestPoolRunsAllJobs(t *testing.T) {
	p := New(4, 100)
	p.Start()

	var done atomic.Int32
	for i := 0; i < 20; i++ {
		ok := p.Submit(Job{Name: "count", Run: func(ctx context.Context) error {
			done.Add(1)
			return nil
		}})
		if !ok {
			t.Fatalf("job %d rejected, queue should have room", i)
		}
	}

	p.Stop() // waits for the queue to drain

	if got := done.Load(); got != 20 {
		t.Fatalf("ran %d jobs, want 20", got)
	}
}

// With 3 workers, never more than 3 jobs may run at the same time.
func TestPoolLimitsConcurrency(t *testing.T) {
	const workers = 3
	p := New(workers, 30)
	p.Start()

	var current, peak atomic.Int32
	job := Job{Name: "sleepy", Run: func(ctx context.Context) error {
		n := current.Add(1)
		for { // record the highest value seen
			m := peak.Load()
			if n <= m || peak.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		current.Add(-1)
		return nil
	}}

	for i := 0; i < 30; i++ {
		if !p.Submit(job) {
			t.Fatalf("job %d rejected", i)
		}
	}
	p.Stop()

	if got := peak.Load(); got > workers {
		t.Fatalf("peak concurrency %d exceeds worker count %d", got, workers)
	}
	if got := peak.Load(); got < 2 {
		t.Fatalf("peak concurrency %d: jobs did not run in parallel", got)
	}
	t.Logf("peak concurrency observed: %d (limit %d)", peak.Load(), workers)
}

// When workers are busy and the queue is full, Submit must return false
// instead of blocking.
func TestSubmitBackpressure(t *testing.T) {
	p := New(1, 1) // 1 worker, 1 queue slot
	p.Start()

	started := make(chan struct{})
	release := make(chan struct{})
	blocker := Job{Name: "blocker", Run: func(ctx context.Context) error {
		close(started)
		<-release // hold the only worker
		return nil
	}}
	quick := Job{Name: "quick", Run: func(ctx context.Context) error { return nil }}

	if !p.Submit(blocker) {
		t.Fatal("blocker rejected")
	}
	<-started // the worker is now busy, queue is empty

	if !p.Submit(quick) {
		t.Fatal("first queued job should fit in the buffer")
	}
	if p.Submit(quick) {
		t.Fatal("second queued job should be rejected: worker busy and queue full")
	}

	close(release)
	p.Stop()
}

// Stop must not return until queued jobs have finished.
func TestStopDrainsQueue(t *testing.T) {
	p := New(1, 10)
	p.Start()

	var done atomic.Int32
	for i := 0; i < 5; i++ {
		p.Submit(Job{Name: "slow", Run: func(ctx context.Context) error {
			time.Sleep(10 * time.Millisecond)
			done.Add(1)
			return nil
		}})
	}
	p.Stop()

	if got := done.Load(); got != 5 {
		t.Fatalf("Stop returned with %d/5 jobs finished", got)
	}
}
