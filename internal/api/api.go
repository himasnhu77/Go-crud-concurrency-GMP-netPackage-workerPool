package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/pprof"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"taskhub/internal/hub"
	"taskhub/internal/store"
	"taskhub/internal/worker"
)

type API struct {
	store    *store.Store
	hub      *hub.Hub
	pool     *worker.Pool
	requests atomic.Int64 // lock-free counter shared by all handler goroutines
}

func New(s *store.Store, h *hub.Hub, p *worker.Pool) *API {
	return &API{store: s, hub: h, pool: p}
}

func (a *API) Routes() http.Handler {
	mux := http.NewServeMux()

	// Go 1.22+ method + path-parameter patterns.
	mux.HandleFunc("POST /tasks", a.create)
	mux.HandleFunc("GET /tasks", a.list)
	mux.HandleFunc("GET /tasks/{id}", a.get)
	mux.HandleFunc("PUT /tasks/{id}", a.update)
	mux.HandleFunc("DELETE /tasks/{id}", a.delete)

	mux.HandleFunc("GET /events", a.events)
	mux.HandleFunc("GET /debug/stats", a.stats)

	// pprof: try /debug/pprof/goroutine?debug=2 while clients are connected.
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return a.middleware(mux)
}

func (a *API) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.requests.Add(1)
		start := time.Now()
		next.ServeHTTP(w, r)
		if r.URL.Path != "/events" {
			log.Printf("%s %s (%s)", r.Method, r.URL.Path, time.Since(start))
		}
	})
}

// ---- helpers ---------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func pathID(r *http.Request) (int64, error) {
	return strconv.ParseInt(r.PathValue("id"), 10, 64)
}

func (a *API) fail(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "task not found")
		return
	}
	log.Printf("internal error: %v", err)
	writeErr(w, http.StatusInternalServerError, "internal error")
}

type taskInput struct {
	Title string `json:"title"`
	Done  bool   `json:"done"`
}

// ---- CRUD ------------------------------------------------------------------

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	var in taskInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Title == "" {
		writeErr(w, http.StatusBadRequest, `body must be {"title": "..."}`)
		return
	}

	// r.Context() is cancelled if the client disconnects, which also cancels
	// the in-flight DB query. Context propagation in action.
	t, err := a.store.Create(r.Context(), in.Title)
	if err != nil {
		a.fail(w, err)
		return
	}

	a.hub.Publish(hub.Event{Type: "created", Task: t})

	// Hand slow side-work to the worker pool so the response isn't delayed.
	ok := a.pool.Submit(worker.Job{
		Name: fmt.Sprintf("notify task %d", t.ID),
		Run: func(ctx context.Context) error {
			select {
			case <-time.After(500 * time.Millisecond): // pretend: send email
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if !ok {
		log.Printf("worker queue full, dropped notify job for task %d", t.ID)
	}

	writeJSON(w, http.StatusCreated, t)
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	tasks, err := a.store.List(r.Context())
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid id")
		return
	}
	t, err := a.store.Get(r.Context(), id)
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (a *API) update(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid id")
		return
	}
	var in taskInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Title == "" {
		writeErr(w, http.StatusBadRequest, `body must be {"title": "...", "done": bool}`)
		return
	}
	t, err := a.store.Update(r.Context(), id, in.Title, in.Done)
	if err != nil {
		a.fail(w, err)
		return
	}
	a.hub.Publish(hub.Event{Type: "updated", Task: t})
	writeJSON(w, http.StatusOK, t)
}

func (a *API) delete(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid id")
		return
	}
	if err := a.store.Delete(r.Context(), id); err != nil {
		a.fail(w, err)
		return
	}
	a.hub.Publish(hub.Event{Type: "deleted", Task: map[string]int64{"id": id}})
	w.WriteHeader(http.StatusNoContent)
}

// ---- real time (Server-Sent Events) ----------------------------------------

func (a *API) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := a.hub.Subscribe()
	defer a.hub.Unsubscribe(ch)

	fmt.Fprint(w, ": connected\n\n")
	flusher.Flush()

	// This handler's goroutine just parks here (cheap!) until there's a
	// message, the client leaves, or the hub shuts down.
	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", msg)
			flusher.Flush()
		}
	}
}

// ---- introspection ---------------------------------------------------------

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	ps := a.store.PoolStats()
	writeJSON(w, http.StatusOK, map[string]any{
		"goroutines":       runtime.NumGoroutine(),
		"gomaxprocs":       runtime.GOMAXPROCS(0),
		"num_cpu":          runtime.NumCPU(),
		"requests_total":   a.requests.Load(),
		"worker_queue_len": a.pool.QueueLen(),
		"db_pool": map[string]any{
			"max_conns":      ps.MaxConns(),
			"acquired_conns": ps.AcquiredConns(),
			"idle_conns":     ps.IdleConns(),
		},
	})
}
