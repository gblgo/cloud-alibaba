// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"log/slog"
	"sync"
)

// The naming and config SDKs have synchronous calls without a context.
// Limit work per SDK client, including calls abandoned by a canceled caller.
// The last outstanding operation owns deferred SDK cleanup.
type sdkCalls struct {
	once    sync.Once
	slots   chan struct{}
	mu      sync.Mutex
	active  int
	closed  bool
	cleanup func()
}

func (g *sdkCalls) finish(closeClient func()) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	if g.active != 0 {
		g.cleanup = closeClient
		g.mu.Unlock()
		return
	}
	g.mu.Unlock()
	closeClient()
}

func (g *sdkCalls) release() {
	<-g.slots
	g.mu.Lock()
	g.active--
	var cleanup func()
	if g.active == 0 {
		cleanup, g.cleanup = g.cleanup, nil
	}
	g.mu.Unlock()
	if cleanup != nil {
		// The last caller may be a detached worker. The original Close
		// has already returned, so report cleanup failures here.
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				slog.Error("nacos: deferred SDK cleanup panicked")
			}
		}()
		cleanup()
		completed = true
	}
}

func sdkCall[T any](ctx context.Context, g *sdkCalls, fn func() (T, error)) (T, error) {
	var zero T
	g.once.Do(func() { g.slots = make(chan struct{}, 64) })
	select {
	case g.slots <- struct{}{}:
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	g.mu.Lock()
	if g.closed || ctx.Err() != nil {
		g.mu.Unlock()
		<-g.slots
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return zero, errUnavailable
	}
	g.active++
	g.mu.Unlock()
	if ctx.Done() == nil {
		defer g.release()
		return fn()
	}

	type result struct {
		value     T
		err       error
		completed bool
		failure   any
	}
	done := make(chan result, 1)
	go func() {
		defer g.release()
		var r result
		defer func() { r.failure = recover(); done <- r }()
		r.value, r.err = fn()
		r.completed = true
	}()
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-done:
		if !r.completed {
			panic(r.failure)
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return r.value, r.err
	}
}
