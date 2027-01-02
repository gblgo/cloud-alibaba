// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package sentinel

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	cb "github.com/alibaba/sentinel-golang/core/circuitbreaker"
	"github.com/gblgo/gbl/boot"
)

type probeListener struct{ half, closed atomic.Bool }

func (p *probeListener) OnTransformToClosed(_ cb.State, r cb.Rule) {
	if r.Resource == "client:reviewprobe" {
		p.closed.Store(true)
	}
}

func (p *probeListener) OnTransformToOpen(_ cb.State, _ cb.Rule, _ any) {}
func (p *probeListener) OnTransformToHalfOpen(_ cb.State, r cb.Rule) {
	if r.Resource == "client:reviewprobe" {
		p.half.Store(true)
	}
}

func TestAbandonedProbe(t *testing.T) {
	if err := initialize(); err != nil {
		t.Fatal(err)
	}
	p := new(probeListener)
	cb.RegisterStateChangeListeners(p)
	defer cb.ClearStateChangeListeners()
	next, err := compile(options{Outbound: []breaker{{Service: "reviewprobe", Errors: 1, Window: time.Second, Open: 100 * time.Millisecond}}})
	if err != nil {
		t.Fatal(err)
	}
	var g guard
	if err = g.replace(next); err != nil {
		t.Fatal(err)
	}
	defer g.replace(rules{})
	call := func(n, status int, err error) bool {
		x := &boot.HTTP{Client: true, Service: "reviewprobe", Attempts: n, Status: status, Err: err}
		if done := g.observe(x); done != nil {
			done()
		}
		return x.Blocked
	}
	if call(1, 503, nil) || !call(0, 0, nil) {
		t.Fatal("failed to open breaker")
	}
	time.Sleep(160 * time.Millisecond)
	if call(0, 0, errors.New("local validation")) || !p.half.Load() {
		t.Fatal("half-open probe not admitted")
	}
	if p.closed.Load() {
		t.Error("circuit closed after a probe with zero HTTP attempts")
	}
	if call(1, 0, context.Canceled) || p.closed.Load() {
		t.Fatal("canceled probe restored traffic")
	}
	probe := &boot.HTTP{Client: true, Service: "reviewprobe", Attempts: 1, Status: 200}
	done := g.observe(probe)
	if done == nil || !call(1, 200, nil) {
		t.Fatal("expected a single in-flight probe")
	}
	done()
	if !p.closed.Load() {
		t.Fatal("real success did not restore traffic")
	}
}
