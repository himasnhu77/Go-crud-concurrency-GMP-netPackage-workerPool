package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"taskhub/internal/api"
	"taskhub/internal/hub"
	"taskhub/internal/store"
	"taskhub/internal/worker"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	// Load .env from the current directory. Real environment variables
	// already set in the shell take priority over values in the file.
	if err := godotenv.Load(); err != nil {
		log.Printf("no .env loaded: %v (using environment/defaults)", err)
	}

	// ctx is cancelled on Ctrl+C / SIGTERM. Everything long-lived listens to it.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := env("DATABASE_URL", "postgres://taskhub:taskhub@localhost:5432/taskhub?sslmode=disable")
	st, err := store.New(ctx, dsn)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	defer st.Close()

	h := hub.New()
	go h.Run(ctx) // <-- the `go` keyword: a new goroutine owning the clients map

	pool := worker.New(4, 64)
	pool.Start() // spawns 4 worker goroutines

	srv := &http.Server{
		Addr:              env("ADDR", ":8080"),
		Handler:           api.New(st, h, pool).Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		// No WriteTimeout: it would kill long-lived SSE streams.
	}

	go func() {
		log.Printf("listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Printf("server error: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")

	// 1) stop accepting requests and let in-flight ones finish
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	// 2) no more Submit() calls can happen, so it's safe to drain the workers
	pool.Stop()
	log.Println("bye")
}
