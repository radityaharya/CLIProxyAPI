package telemetry

import (
	"encoding/json"
	"sync"
	"time"
)

// LiveEvent is a single event broadcast over GET /v8/management/events (SSE).
type LiveEvent struct {
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Data      any       `json:"data"`
}

// SSEHub fans out operational events to connected Management Center SSE clients.
type SSEHub struct {
	mu      sync.RWMutex
	clients map[chan []byte]struct{}
}

// NewSSEHub constructs an empty SSE hub.
func NewSSEHub() *SSEHub {
	return &SSEHub{clients: make(map[chan []byte]struct{})}
}

var defaultSSEHub = NewSSEHub()

// DefaultSSEHub returns the process-wide SSE event hub.
func DefaultSSEHub() *SSEHub {
	return defaultSSEHub
}

// Subscribe registers a new client channel and returns a cleanup unsubscribe function.
func (h *SSEHub) Subscribe() (<-chan []byte, func()) {
	ch := make(chan []byte, 64)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		if _, ok := h.clients[ch]; ok {
			delete(h.clients, ch)
			close(ch)
		}
		h.mu.Unlock()
	}
}

// Publish serializes and non-blockingly broadcasts an event to all subscribers.
func (h *SSEHub) Publish(eventType string, data any) {
	if h == nil {
		return
	}
	h.mu.RLock()
	if len(h.clients) == 0 {
		h.mu.RUnlock()
		return
	}
	h.mu.RUnlock()

	payload, err := json.Marshal(LiveEvent{
		Type:      eventType,
		Timestamp: time.Now().UTC(),
		Data:      data,
	})
	if err != nil {
		return
	}

	h.mu.RLock()
	for ch := range h.clients {
		select {
		case ch <- payload:
		default:
		}
	}
	h.mu.RUnlock()
}
