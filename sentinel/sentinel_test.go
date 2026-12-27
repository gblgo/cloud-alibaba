// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package sentinel

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	cb "github.com/alibaba/sentinel-golang/core/circuitbreaker"
	"github.com/alibaba/sentinel-golang/core/flow"
	"github.com/gblgo/gbl/boot"
)

var runID atomic.Uint64

func TestRulesAndRecovery(t *testing.T) {
	if err := initialize(); err != nil {
		t.Fatal(err)
	}
	g := new(guard)
	defer g.replace(rules{})
	// The SDK retains its rolling statistics after a rule is removed.
	// Keep repeated test runs independent without clearing other resources.
	route := "/items-" + strconv.FormatUint(runID.Add(1), 10) + "/{id}"
	o := options{Inbound: []limit{{"GET", route, 1}}, Outbound: []breaker{{"user", 2, 10 * time.Second, 250 * time.Millisecond}}}
	update := func() {
		r, err := compile(o)
		if err != nil {
			t.Fatal(err)
		}
		if err = g.replace(r); err != nil {
			t.Fatal(err)
		}
	}
	update()
	allowed := func(client bool, err error, status int) bool {
		x := &boot.HTTP{Client: client, Service: "user", Method: "GET", Route: route, Context: t.Context()}
		done := g.observe(x)
		x.Err = err
		x.Attempts = 1
		x.Status = status
		if done != nil {
			done()
		}
		return !x.Blocked
	}
	if !allowed(false, nil, 200) || allowed(false, nil, 200) {
		t.Fatal("expected 1 QPS")
	}
	o.Inbound[0].QPS = 100
	update()
	if !allowed(false, nil, 200) {
		t.Fatal("new rule inactive")
	}
	failure := errors.New("failed")
	for _, v := range []struct {
		err  error
		code int
	}{{context.Canceled, 0}, {failure, 422}, {context.DeadlineExceeded, 0}, {failure, 503}} {
		if !allowed(true, v.err, v.code) {
			t.Fatal("early trip")
		}
	}
	update()
	if allowed(true, nil, 200) {
		t.Fatal("open breaker allowed a call")
	}
	time.Sleep(310 * time.Millisecond)
	if !allowed(true, nil, 200) || !allowed(true, nil, 200) {
		t.Fatal("half-open recovery failed")
	}
	o.Outbound[0].Open = -1
	if _, err := compile(o); err == nil {
		t.Fatal("bad cooldown")
	}
	o = options{}
	update()
	if len(flow.GetRulesOfResource("GET "+route)) != 0 || len(cb.GetRulesOfResource("client:user")) != 0 {
		t.Fatal("SDK rules retained after removal")
	}
	if !allowed(false, nil, 200) || !allowed(true, nil, 200) {
		t.Fatal("rules not removed")
	}
}
