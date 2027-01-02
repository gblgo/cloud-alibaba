// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package sentinel applies route flow control and service circuit breakers
// to GBL HTTP exchanges. Import for registration and enable cloud.sentinel.
package sentinel

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	api "github.com/alibaba/sentinel-golang/api"
	"github.com/alibaba/sentinel-golang/core/base"
	cb "github.com/alibaba/sentinel-golang/core/circuitbreaker"
	"github.com/alibaba/sentinel-golang/core/config"
	"github.com/alibaba/sentinel-golang/core/flow"
	"github.com/gblgo/gbl/boot"
)

func init() { boot.Register("cloud.sentinel", configure) }

type limit struct {
	Method, Route string
	QPS           uint32
}
type breaker struct {
	Service      string
	Errors       uint32
	Window, Open time.Duration
}
type options struct {
	Inbound  []limit
	Outbound []breaker
}
type rules struct {
	limits   map[string]*flow.Rule
	breakers map[string]*cb.Rule
}

func parse(cfg boot.Config) (rules, error) {
	var o options
	if err := cfg.Bind("", &o); err != nil {
		return rules{}, err
	}
	return compile(o)
}
func compile(o options) (rules, error) {
	r := rules{limits: map[string]*flow.Rule{}, breakers: map[string]*cb.Rule{}}
	for _, v := range o.Inbound {
		switch v.Method {
		case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
		default:
			return rules{}, errors.New("invalid inbound method")
		}
		name := v.Method + " " + v.Route
		if v.QPS == 0 || !strings.HasPrefix(v.Route, "/") || strings.ContainsAny(v.Route, "?# \r\n\t") || r.limits[name] != nil {
			return rules{}, fmt.Errorf("invalid or duplicate inbound limit %q", name)
		}
		f := &flow.Rule{Resource: name, Threshold: float64(v.QPS), StatIntervalInMs: 1000, ControlBehavior: flow.Reject}
		if err := flow.IsValidRule(f); err != nil {
			return rules{}, err
		}
		r.limits[name] = f
	}
	for _, v := range o.Outbound {
		if v.Service == "" || strings.ContainsAny(v.Service, " \t\r\n/") || v.Errors == 0 || !milliseconds(v.Window) || !milliseconds(v.Open) || r.breakers[v.Service] != nil {
			return rules{}, fmt.Errorf("invalid or duplicate outbound breaker %q", v.Service)
		}
		// In Sentinel Go v1.0.4 a positive ProbeNum admits additional
		// callers during HalfOpen. Zero reserves the sole probe for the
		// entry that atomically changed Open to HalfOpen.
		b := &cb.Rule{Resource: "client:" + v.Service, Strategy: cb.ErrorCount, Threshold: float64(v.Errors), MinRequestAmount: uint64(v.Errors), StatIntervalMs: uint32(v.Window.Milliseconds()), RetryTimeoutMs: uint32(v.Open.Milliseconds()), ProbeNum: 0}
		if v.Window%(10*time.Millisecond) == 0 {
			b.StatSlidingWindowBucketCount = 10
		}
		if err := cb.IsValidRule(b); err != nil {
			return rules{}, err
		}
		r.breakers[v.Service] = b
	}
	return r, nil
}

func milliseconds(d time.Duration) bool {
	return d >= time.Millisecond && d%time.Millisecond == 0 && d.Milliseconds() <= 1<<32-1
}

var initialize = sync.OnceValue(func() error {
	c := config.NewDefaultConfig()
	c.Sentinel.Log.Logger = clientLogger{}
	c.Sentinel.Log.Metric.FlushIntervalSec = 0
	c.Sentinel.Stat.System = config.SystemStatConfig{}
	c.Sentinel.UseCacheTime = false
	return api.InitWithConfig(c)
})

type guard struct {
	mu     sync.RWMutex
	active rules
}

// Only touch the resources owned by this component. The SDK keeps state for
// unchanged rules, including open circuits during unrelated config updates.
func install[T any](old, next map[string]*T, resource func(*T) string, load func(string, []*T) (bool, error)) error {
	for _, v := range next {
		if _, err := load(resource(v), []*T{v}); err != nil {
			return err
		}
	}
	for key, v := range old {
		if next[key] == nil {
			if _, err := load(resource(v), nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func apply(old, next rules) error {
	if err := install(old.limits, next.limits, func(r *flow.Rule) string { return r.Resource }, flow.LoadRulesOfResource); err != nil {
		return err
	}
	return install(old.breakers, next.breakers, func(r *cb.Rule) string { return r.Resource }, cb.LoadRulesOfResource)
}

func (g *guard) replace(next rules) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := apply(g.active, next); err != nil {
		// A later rule can fail after the SDK has accepted earlier changes.
		// Reverse the diff to remove new resources as well as restore old ones.
		return errors.Join(err, apply(next, g.active))
	}
	g.active = next
	return nil
}

// Only the circuit breaker owns client entries. Abandoned probes must skip
// OnCompleted. A dedicated chain avoids leaving the default concurrency
// counters incremented when Sentinel skips completion for a blocked entry.
var outbound = func() *base.SlotChain {
	chain := base.NewSlotChain()
	chain.AddRuleCheckSlot(cb.DefaultSlot)
	chain.AddStatSlot(cb.DefaultMetricStatSlot)
	return chain
}()

func (g *guard) enter(x *boot.HTTP) (*base.SentinelEntry, *base.BlockError) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if x.Client {
		if b := g.active.breakers[x.Service]; b != nil {
			return api.Entry(b.Resource, api.WithTrafficType(base.Outbound), api.WithSlotChain(outbound))
		}
	} else if len(g.active.limits) != 0 {
		if l := g.active.limits[x.Method+" "+x.Route]; l != nil {
			return api.Entry(l.Resource, api.WithTrafficType(base.Inbound), api.WithResourceType(base.ResTypeWeb))
		}
	}
	return nil, nil
}

var errDownstream = errors.New("downstream failure")

func (g *guard) observe(x *boot.HTTP) func() {
	if x.Blocked {
		return nil
	}
	entry, blocked := g.enter(x)
	if blocked != nil {
		x.Blocked = true
		return nil
	}
	if entry == nil {
		return nil
	}
	return func() {
		defer entry.Exit()
		if !x.Client {
			return
		}
		if x.Attempts == 0 || x.Blocked || errors.Is(x.Err, context.Canceled) {
			// Sentinel's half-open exit handler restores Open for a blocked
			// probe. No downstream success or failure is recorded.
			entry.Context().RuleCheckResult.ResetToBlocked(base.BlockTypeCircuitBreaking)
			return
		}
		if x.Panicked || x.Status >= 500 || (x.Err != nil && (x.Status < 300 || errors.Is(x.Err, context.DeadlineExceeded))) {
			api.TraceError(entry, errDownstream)
		}
	}
}

func configure(cfg boot.Config) (boot.Component, error) {
	initial, err := parse(cfg)
	if err != nil {
		return boot.Component{}, err
	}
	g := new(guard)
	return boot.Component{
		Start: func(context.Context) error {
			if err := initialize(); err != nil {
				return err
			}
			return g.replace(initial)
		},
		HTTP: g.observe,
		Reload: func(cfg boot.Config) (func() error, error) {
			next, err := parse(cfg)
			if err != nil {
				return nil, err
			}
			return func() error { return g.replace(next) }, nil
		},
		Close: func(context.Context) error { return g.replace(rules{}) },
	}, nil
}
