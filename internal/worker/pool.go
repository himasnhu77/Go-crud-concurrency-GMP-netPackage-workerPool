// Package worker is a fixed-size worker pool: N goroutines pulling jobs from
// one buffered channel. The buffer is the queue; N is the parallelism limit.
package worker

import (
	"context"
	"log"
	"sync"
	"time"
)

type Job struct {
	Name string
	Run  func(ctx context.Context) error
}

type Pool struct {
	workers int
	jobs    chan Job
	wg      sync.WaitGroup
}

func New(workers, queueSize int) *Pool {
	return &Pool{workers: workers, jobs: make(chan Job, queueSize)}
}

func (p *Pool) Start() {
	for i := 1; i <= p.workers; i++ {
		p.wg.Add(1)
		go p.loop(i)
	}
}

func (p *Pool) loop(id int) {
	defer p.wg.Done()
	// `range` over a channel ends when the channel is closed AND drained,
	// which is exactly what we want for graceful shutdown.
	for j := range p.jobs {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		start := time.Now()
		if err := j.Run(ctx); err != nil {
			log.Printf("worker %d: job %q failed: %v", id, j.Name, err)
		} else {
			log.Printf("worker %d: job %q done in %s", id, j.Name, time.Since(start))
		}
		cancel()
	}
}

// Submit never blocks: if the queue is full it returns false (backpressure).
func (p *Pool) Submit(j Job) bool {
	select {
	case p.jobs <- j:
		return true
	default:
		return false
	}
}

func (p *Pool) QueueLen() int { return len(p.jobs) }

// Stop waits for queued jobs to finish. Call it only AFTER the HTTP server has
// stopped, otherwise a late Submit would panic on the closed channel.
func (p *Pool) Stop() {
	close(p.jobs)
	p.wg.Wait()
}
