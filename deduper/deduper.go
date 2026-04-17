package deduper

import (
	"context"
	"sync"
)

type Deduper interface {
	AddIfNotExists(ctx context.Context, key string) bool
}

type deduper struct {
	mu   sync.Mutex
	seen map[string]bool
}

func New() Deduper {
	return &deduper{
		seen: make(map[string]bool),
	}
}

func (d *deduper) AddIfNotExists(_ context.Context, key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.seen[key] {
		return false
	}

	d.seen[key] = true

	return true
}
