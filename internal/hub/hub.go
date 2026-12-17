// Package hub is a publish/subscribe broadcaster built on the
// "share memory by communicating" idea: ONE goroutine (Run) owns the map of
// clients. Nobody else touches it, so there is no mutex and no data race.
// Everyone else talks to that goroutine through channels.
package hub

import (
	"context"
	"encoding/json"
)

type Event struct {
	Type string `json:"type"` // created | updated | deleted
	Task any    `json:"task"`
}

type Hub struct {
	register   chan chan []byte
	unregister chan chan []byte
	broadcast  chan []byte
	done       chan struct{} // closed when Run exits
}

func New() *Hub {
	return &Hub{
		register:   make(chan chan []byte),
		unregister: make(chan chan []byte),
		broadcast:  make(chan []byte, 64), // buffer so publishers rarely block
		done:       make(chan struct{}),
	}
}

// Run must be started with `go h.Run(ctx)`. It is the only goroutine that
// reads or writes the clients map.
func (h *Hub) Run(ctx context.Context) {
	defer close(h.done)
	clients := make(map[chan []byte]struct{})

	for {
		select {
		case c := <-h.register:
			clients[c] = struct{}{}

		case c := <-h.unregister:
			if _, ok := clients[c]; ok {
				delete(clients, c)
				close(c)
			}

		case msg := <-h.broadcast:
			for c := range clients {
				select {
				case c <- msg:
				default:
					// Slow client with a full buffer: drop the message rather
					// than let one bad consumer stall everybody else.
				}
			}

		case <-ctx.Done():
			for c := range clients {
				close(c) // tells every SSE handler to return
			}
			return
		}
	}
}

// Subscribe returns a channel that receives every published message.
func (h *Hub) Subscribe() chan []byte {
	c := make(chan []byte, 16)
	select {
	case h.register <- c:
	case <-h.done:
		close(c)
	}
	return c
}

func (h *Hub) Unsubscribe(c chan []byte) {
	select {
	case h.unregister <- c:
	case <-h.done:
	}
}

func (h *Hub) Publish(e Event) {
	data, err := json.Marshal(e)
	if err != nil {
		return
	}
	select {
	case h.broadcast <- data:
	case <-h.done:
	}
}
