// A tiny load generator: fires N create-requests using C concurrent goroutines.
// Run it while watching /debug/stats and the SSE stream.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080/tasks", "target")
	n := flag.Int("n", 500, "total requests")
	c := flag.Int("c", 50, "concurrent goroutines")
	flag.Parse()

	var ok, failed atomic.Int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, *c) // semaphore: caps in-flight goroutines

	start := time.Now()
	for i := 0; i < *n; i++ {
		wg.Add(1)
		sem <- struct{}{} // blocks when c goroutines are already running
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()

			body := fmt.Sprintf(`{"title":"stress task %d"}`, i)
			resp, err := http.Post(*url, "application/json", bytes.NewBufferString(body))
			if err != nil {
				failed.Add(1)
				return
			}
			resp.Body.Close()
			if resp.StatusCode == http.StatusCreated {
				ok.Add(1)
			} else {
				failed.Add(1)
			}
		}(i)
	}
	wg.Wait()

	d := time.Since(start)
	fmt.Printf("done: %d ok, %d failed in %s (%.0f req/s)\n",
		ok.Load(), failed.Load(), d, float64(*n)/d.Seconds())
}
