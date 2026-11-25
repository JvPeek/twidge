package logbus

import (
	"sync"
	"time"
)

// LogEntry represents a structured log line published to <base_topic>/logs and buffered for history.
type LogEntry struct {
	Timestamp string `json:"ts"`
	Level     string `json:"level"`
	Category  string `json:"category"`
	Message   string `json:"message"`
	Details   any    `json:"details,omitempty"`
}

// RingBuffer stores the most recent N items in memory in thread-safe FIFO order.
type RingBuffer[T any] struct {
	mu    sync.RWMutex
	max   int
	items []T
}

// NewRingBuffer creates a bounded history buffer.
func NewRingBuffer[T any](max int) *RingBuffer[T] {
	if max <= 0 {
		max = 200
	}
	return &RingBuffer[T]{
		max:   max,
		items: make([]T, 0, max),
	}
}

// Add appends an item, evicting the oldest if at capacity.
func (r *RingBuffer[T]) Add(item T) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.items) >= r.max {
		copy(r.items, r.items[1:])
		r.items[len(r.items)-1] = item
		return
	}
	r.items = append(r.items, item)
}

// Recent returns up to limit most recent items (all if limit <= 0).
func (r *RingBuffer[T]) Recent(limit int) []T {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := len(r.items)
	if limit <= 0 || limit > n {
		limit = n
	}
	start := n - limit
	out := make([]T, limit)
	copy(out, r.items[start:])
	return out
}

// NewLogEntry constructs a timestamped LogEntry.
func NewLogEntry(level, category, message string, details any) LogEntry {
	return LogEntry{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Level:     level,
		Category:  category,
		Message:   message,
		Details:   details,
	}
}
