# taskhub — a Go concurrency learning project

CRUD over Postgres + real-time events (SSE) + background workers.

## Run

```bash
docker compose up -d          # Postgres on :5432
go mod tidy                   # downloads pgx, writes go.sum
go run ./cmd/server
```

## Try it

```bash
# terminal 2: watch the live stream
curl -N http://localhost:8080/events

# terminal 3: CRUD
curl -X POST localhost:8080/tasks -d '{"title":"learn goroutines"}'
curl localhost:8080/tasks
curl localhost:8080/tasks/1
curl -X PUT localhost:8080/tasks/1 -d '{"title":"learn goroutines","done":true}'
curl -X DELETE localhost:8080/tasks/1

# load + introspection
go run ./cmd/stress -n 1000 -c 100
curl localhost:8080/debug/stats
```

## Where is the concurrency?

| Place | Idea |
|---|---|
| `net/http` server | one goroutine per request, started for you |
| `hub.Run` | one goroutine owns the client map; others use channels (no mutex) |
| `worker.Pool` | N goroutines + buffered channel = bounded parallelism + queue |
| `pgxpool` | shared pool = limit on concurrent DB work |
| `events` handler | a parked goroutine per SSE client; cheap while blocked |
| `main` | `signal.NotifyContext` + `Shutdown` + `Stop` = graceful shutdown |
| `cmd/stress` | WaitGroup + semaphore channel + atomic counters |

## Experiments

1. **Watch the scheduler:** `GODEBUG=schedtrace=1000 go run ./cmd/server`
2. **Trace it:** `curl -o trace.out 'localhost:8080/debug/pprof/trace?seconds=5'` while running the stress tool, then `go tool trace trace.out`
3. **Goroutine dump:** `curl 'localhost:8080/debug/pprof/goroutine?debug=2'` with a few `/events` clients connected
4. **Change parallelism:** set `GOMAXPROCS=1` vs `GOMAXPROCS=8` and rerun the stress tool
5. **Backpressure:** shrink the worker queue to 2 in `main.go` and watch "queue full" logs
6. **Race detector:** add a package-level `map[int64]Task` cache in `api`, write to it from handlers with no lock, run `go run -race ./cmd/server` + stress. Fix with `sync.RWMutex`, then try a channel-owned version like the hub.
7. **Break the hub on purpose:** make `Publish` write to the clients map directly from handlers, then run with `-race`.

---

# Architecture (what is happening under the hood)

## 1. Who runs where: the goroutine map

Every box below is a goroutine. Arrows are channels or calls between them.

```
                         ┌───────────────────────────────┐
                         │  main goroutine               │
                         │  blocked on <-ctx.Done()      │
                         └──────┬───────────┬────────────┘
                    go func()   │           │  go h.Run(ctx)
                                ▼           ▼
        ┌────────────────────────────┐   ┌──────────────────────────────┐
        │ http.Server accept loop    │   │ HUB goroutine                │
        │ ListenAndServe()           │   │ owns: map[chan []byte]struct │
        └──────────────┬─────────────┘   │ loop: select { register,     │
                       │ go c.serve()    │   unregister, broadcast,     │
                       │ (per conn)      │   ctx.Done }                 │
                       ▼                 └──────▲───────────┬───────────┘
        ┌────────────────────────────┐          │           │ per-client
        │ request goroutines (N)     │──Publish─┘           │ buffered chan
        │ POST/GET/PUT/DELETE        │                      ▼
        │  - call store (pgxpool)    │          ┌──────────────────────────┐
        │  - hub.Publish(...)        │          │ SSE handler goroutines   │
        │  - pool.Submit(job)        │          │ (1 per /events client)   │
        └──────┬─────────────┬───────┘          │ parked in select until   │
               │             │                  │ msg / disconnect         │
               │ Submit      │ Query/Exec       └──────────────────────────┘
               ▼             ▼
   ┌─────────────────┐   ┌─────────────────────────────┐
   │ jobs chan (64)  │   │ pgxpool: up to max_conns    │
   └───┬───┬───┬───┬─┘   │ TCP connections to Postgres │
       ▼   ▼   ▼   ▼     └─────────────────────────────┘
     worker goroutines (4)
```

Only the HUB goroutine ever touches the clients map. Everyone else reaches it by sending on a channel. That is the whole trick behind "no mutex needed".

## 2. Life of a `POST /tasks` request

```
 client        request goroutine          Postgres      HUB goroutine     worker      SSE clients
   │  POST /tasks     │                       │               │              │             │
   ├─────────────────►│                       │               │              │             │
   │                  │ INSERT ... RETURNING  │               │              │             │
   │                  ├──────────────────────►│               │              │             │
   │                  │◄──────────────────────┤ row           │              │             │
   │                  │                                       │              │             │
   │                  │ hub.Publish(created)  ── h.broadcast ─►              │             │
   │                  │ (returns immediately; chan is buffered)│              │             │
   │                  │                                       │ for each client:           │
   │                  │                                       ├── c <- msg ─────────────────►
   │                  │                                       │  (non-blocking; drop if full)
   │                  │                                                      │             │
   │                  │ pool.Submit(notify job) ── jobs chan ────────────────►│             │
   │                  │ (non-blocking; false if full)                         │ sleep 500ms │
   │ 201 Created      │                                                       │ "send email"│
   │◄─────────────────┤                                                       │ log done    │
```

The client gets its response without waiting for the broadcast or the notify job. The slow work happens in other goroutines.

## 3. Worker pool under the hood

### What the pool is

```
   Submit(job)                       jobs  (buffered channel, cap 64)
 (request goroutines)             ┌───┬───┬───┬───┬───┬───┬───┬───┐
         │                        │ J │ J │ J │   │   │   │   │   │
         └──── send ─────────────►└─▲─┴───┴───┴─▲─┴───┴───┴───┴───┘
                                    │ recvx      │ sendx
                                    │            │   (circular buffer)
                 ┌──────────────────┼────────────┘
                 ▼                  ▼
          ┌───────────┐      ┌───────────┐   ┌───────────┐   ┌───────────┐
          │ worker 1  │      │ worker 2  │   │ worker 3  │   │ worker 4  │
          │ for j :=  │      │ ...       │   │ ...       │   │ ...       │
          │ range jobs│      │           │   │           │   │           │
          └───────────┘      └───────────┘   └───────────┘   └───────────┘
```

Two numbers control behavior:
- **4 workers** is the maximum number of jobs running at the same time.
- **64 buffer slots** is how many jobs can wait. Beyond that, `Submit` returns `false` (backpressure) instead of blocking the HTTP request.

### What a channel really is (runtime `hchan`)

```
 hchan
 ┌──────────────────────────────────────────────┐
 │ lock       (mutex, held only for microseconds)│
 │ buf        ring buffer of 64 Job slots        │
 │ qcount     how many items are in buf          │
 │ sendx/recvx  ring buffer write/read positions │
 │ recvq      queue of goroutines WAITING to     │
 │            receive  (idle workers live here)  │
 │ sendq      queue of goroutines WAITING to     │
 │            send     (only when buf is full)   │
 │ closed     flag                               │
 └──────────────────────────────────────────────┘
```

So a channel is a lock plus a ring buffer plus two wait-queues of goroutines. The "no mutex" style isn't free of locks; the lock is inside the channel runtime, and it is held only for a few instructions.

### Send/receive rules (runtime logic)

```
 SEND  p.jobs <- job
   ├─ is a worker waiting in recvq?  ──► YES: copy job DIRECTLY to that worker's
   │                                          stack, mark it runnable (goready).
   │                                          It lands in this P's `runnext` slot
   │                                          and usually runs next. Buffer unused.
   ├─ is there free space in buf?    ──► YES: copy into buf[sendx], qcount++
   └─ otherwise                      ──► park this goroutine in sendq
                                          (we avoid this using select+default)

 RECEIVE  j := <-p.jobs   (inside `for j := range p.jobs`)
   ├─ is buf non-empty?              ──► YES: take buf[recvx], qcount--
   │                                          (and if a sender was parked, move its
   │                                           item into buf and wake it)
   ├─ is the channel closed?         ──► return zero value; `range` loop ends
   └─ otherwise                      ──► park this worker in recvq
                                          (the goroutine sleeps; no CPU used)
```

### Non-blocking Submit

```go
select {
case p.jobs <- j:   // succeeds if a worker is waiting OR buffer has space
    return true
default:            // otherwise run this immediately instead of parking
    return false
}
```

### How idle workers cost nothing

```
 worker goroutine states over time

   running j1 ──► finishes ──► tries <-jobs ──► empty
                                                  │
                                                  ▼
                                      PARKED in recvq  (state: waiting)
                                      - not on any run queue
                                      - the OS thread (M) is already running
                                        some other goroutine
                                                  │
        Submit() arrives: sees worker in recvq ───┘
        direct handoff + goready  ──►  RUNNABLE  ──►  scheduled on a P  ──►  running
```

### Where the Go scheduler (GMP) fits in

```
   P0 (local runq)         P1 (local runq)        P2          P3
   [G worker][G req]       [G req][G SSE]         [ ]         [G hub]
        │                       │                  │            │
        M0 (OS thread)          M1 (OS thread)     M2           M3
        └───────────────────────┴──────────────────┴────────────┘
                    GOMAXPROCS = number of Ps = parallelism limit

   Idle P2 steals half of P0's queue when its own is empty (work stealing).
   A goroutine blocked in a channel op or network read is parked; its M moves on.
   A goroutine blocked in a real syscall keeps its M; the P is handed to another M.
```

## 4. Pub/Sub hub under the hood

### Structure

```
   PUBLISHERS (many goroutines)                    HUB (exactly one goroutine)
 ┌──────────────────────────┐                  ┌─────────────────────────────────┐
 │ request goroutine A      │                  │ clients = map[chan []byte]{}    │
 │ request goroutine B      │── h.broadcast ──►│                                 │
 │ request goroutine C      │  (chan, cap 64)  │ for {                           │
 └──────────────────────────┘                  │   select {                      │
                                               │   case c := <-register:   add   │
 ┌──────────────────────────┐                  │   case c := <-unregister: del   │
 │ SSE handler (subscribe)  │── h.register ───►│          + close(c)             │
 │ SSE handler (unsubscribe)│── h.unregister ─►│   case m := <-broadcast:        │
 └──────────────────────────┘                  │          fan out to every c     │
                                               │   case <-ctx.Done(): close all  │
                                               │   }                             │
                                               │ }                               │
                                               └───────┬───────────┬─────────────┘
                                                       │           │
                                          c1 (cap 16)  ▼           ▼  c2 (cap 16)
                                                ┌───────────┐ ┌───────────┐
                                                │ SSE hdlr 1│ │ SSE hdlr 2│ ... 
                                                │ writes to │ │ writes to │
                                                │ HTTP conn │ │ HTTP conn │
                                                └───────────┘ └───────────┘
```

### Fan-out with slow-client protection

```
 broadcast msg arrives
     │
     ▼
 for each client channel c:
     select {
     case c <- msg:   delivered into that client's buffer (cap 16)
     default:         buffer full => this client is too slow => DROP the message
     }                (one stuck browser must never block the hub, because the hub
                       is the single bottleneck for ALL clients)
```

### What `select` does at runtime

```
 select { case <-register, case <-unregister, case <-broadcast, case <-ctx.Done() }

  1. Lock all 4 channels (in a fixed address order to avoid deadlock).
  2. Look through the cases in RANDOM order (so no case starves).
     If one is ready, run it. Done.
  3. If none is ready: enqueue THIS goroutine on all 4 channels' wait queues
     and park it.
  4. Whichever channel fires first wakes the hub; the hub dequeues itself
     from the other 3.
```

So the hub sleeps for free when idle. It only uses CPU when there is something to do.

### Why the hub needs no mutex

```
   Without the hub goroutine:             With the hub goroutine:

   G1 ─┐                                  G1 ──► chan ─┐
   G2 ─┼──► map[...]  ◄── DATA RACE       G2 ──► chan ─┼──► [HUB] ──► map[...]
   G3 ─┘     (needs sync.RWMutex)         G3 ──► chan ─┘    only one goroutine
                                                            touches the map
```

This is Go's "do not communicate by sharing memory; share memory by communicating" idea.

### Subscribe/Unsubscribe lifecycle and shutdown

```
 GET /events
    │
    ├─ ch := hub.Subscribe()        ── register <- ch ──► hub adds it to the map
    ├─ loop: select { <-r.Context().Done()   client closed the tab/connection
    │                 msg, ok := <-ch        message, or ok==false if hub closed ch }
    └─ defer hub.Unsubscribe(ch)    ── unregister <- ch ─► hub deletes + closes it

 Shutdown: ctx cancelled ─► hub closes every client chan ─► every SSE handler sees
 ok==false and returns ─► http.Server.Shutdown can finish.

 `done` channel: closed when Run exits, so Subscribe/Unsubscribe/Publish never block
 forever if called after the hub stopped.
```

## 5. Concurrency and maps: three ways to protect shared state

Go's built-in `map` is NOT safe for concurrent writes (the runtime will even crash with `fatal error: concurrent map writes`). Three options:

```
 A) Channel-owned (used by the hub)        B) sync.RWMutex
 ┌───────────────────────────────┐         ┌──────────────────────────────────┐
 │ one goroutine owns the map    │         │ var mu sync.RWMutex              │
 │ others send requests via chan │         │ mu.RLock()  ... read   ... RUnlock│
 │ + serial, easy to reason about│         │ mu.Lock()   ... write  ... Unlock │
 │ + natural fit for events      │         │ + simple, fast for read-heavy    │
 │ - extra goroutine + channel   │         │ - easy to forget a lock          │
 │   hop per operation           │         │ - lock contention under writes   │
 └───────────────────────────────┘         └──────────────────────────────────┘

 C) sync.Map
 ┌───────────────────────────────────────────────────────────────┐
 │ Load / Store / Delete / Range, safe without extra locking     │
 │ + good for: write-once/read-many keys, or disjoint key sets   │
 │ - no type safety (any), slower for general mixed workloads    │
 └───────────────────────────────────────────────────────────────┘

 Rule of thumb:
   state that processes EVENTS (hub, sessions)  -> A
   a plain shared cache or lookup table          -> B
   keys written once then read by many (e.g. caches that never evict) -> C
 Always verify with: go run -race ./cmd/server
```

Counters are different. For a single number (like `requests_total`), use `atomic.Int64`. It is lock-free, implemented with a single CPU instruction.

## 6. How "notify" works

### A) The notify job in this project (in-process)

```
 POST /tasks
    │
    ├─► INSERT row
    ├─► hub.Publish(created)     ──► live update to browsers  (sync, fast)
    └─► pool.Submit(notify job)  ──► email/Slack-style side effect (async, slow)

 Why split them?
   Publish  = cheap, in-memory, should reach users in milliseconds
   Notify   = slow/unreliable I/O, so it is queued and retried/limited by the pool
```

Limitation: the queue lives in memory. If the process crashes, queued jobs are lost. A production system would persist jobs (an outbox table, Redis, a queue service).

### B) Multi-instance real time with Postgres LISTEN/NOTIFY (next step; not implemented yet)

Today the hub only knows about changes made through **its own** server process. With two server instances, a client connected to instance 1 would miss a task created through instance 2. Postgres can be the shared message bus:

```
                    ┌──────────────────────── Postgres ────────────────────────┐
                    │  tasks table      NOTIFY task_events, '{"type":...}'     │
                    └──────▲─────────────────────────┬─────────────┬───────────┘
                           │ INSERT + NOTIFY         │ LISTEN      │ LISTEN
                           │ (same transaction)      │ task_events │ task_events
                    ┌──────┴───────┐          ┌──────▼──────┐ ┌────▼────────┐
   POST /tasks ────►│ instance 1   │          │ instance 1  │ │ instance 2  │
                    │ request gor. │          │ listener G  │ │ listener G  │
                    └──────────────┘          └──────┬──────┘ └─────┬───────┘
                                                     │ hub.Publish  │ hub.Publish
                                                     ▼              ▼
                                              HUB → its SSE clients   HUB → its SSE clients
```

How it works:
1. Handlers stop calling `hub.Publish` directly. They run `SELECT pg_notify('task_events', $json)` (or a trigger does it) after the write.
2. Each instance runs **one listener goroutine** holding a dedicated connection that executed `LISTEN task_events`. It sits in `conn.WaitForNotification(ctx)`, which blocks cheaply on the socket.
3. When Postgres delivers a notification, the listener calls `hub.Publish(...)`. Now every instance's hub gets every event, including events from other instances.
4. Notes: the payload is limited to about 8000 bytes (send the ID and re-fetch if big); notifications are not persisted, so a listener that is disconnected misses events; and the listener needs its own connection, not one borrowed from the pool for a short query.

## 7. Graceful shutdown sequence

```
 Ctrl+C ──► signal.NotifyContext cancels ctx
              │
              ├─► hub.Run sees ctx.Done  ──► closes all client chans ──► SSE handlers return
              │
 main wakes up from <-ctx.Done()
              │
              ├─ 1. srv.Shutdown(10s)   stop accepting; wait for in-flight requests
              │                         (SSE handlers already returned thanks to the hub)
              ├─ 2. pool.Stop()         close(jobs) → workers finish queued jobs → wg.Wait()
              └─ 3. deferred st.Close() close DB pool

 Order matters: Submit() only happens inside request handlers, so the HTTP server
 must be fully stopped BEFORE closing the jobs channel (send on closed chan = panic).
```
# Go-crud-concurrency-GMP-netPackage-workerPool
