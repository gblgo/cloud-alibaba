// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type stalledHealth struct {
	naming
	entered, release, closed chan struct{}
}

func (s *stalledHealth) ServerHealthy() bool {
	close(s.entered)
	<-s.release
	return true
}

func (s *stalledHealth) CloseClient() { close(s.closed) }

type recoveringHealth struct {
	naming
	calls int
}

func (s *recoveringHealth) ServerHealthy() bool {
	s.calls++
	if s.calls == 1 {
		panic("probe failure")
	}
	return true
}

func TestHealthMonitorRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &adapter{sdk: new(recoveringHealth)}
		a.monitor()
		defer a.stopMonitor()
		synctest.Wait()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if a.offline.Load() == nil {
			t.Fatal("panicking SDK reported healthy")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if a.offline.Load() != nil {
			t.Fatal("monitor did not recover")
		}
	})
}

func TestHealthProbeCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &stalledHealth{entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
		a := &adapter{sdk: s}
		c := a.component(nil, "", options{}, false)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- c.Check(ctx) }()
		<-s.entered
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("got %v", err)
			}
		default:
			t.Error("health probe ignored cancellation")
		}
		if err := c.Close(t.Context()); err != nil {
			t.Error(err)
		}
		select {
		case <-s.closed:
			t.Error("SDK closed before in-flight probe returned")
		default:
		}
		close(s.release)
		synctest.Wait()
		select {
		case <-s.closed:
		default:
			t.Error("missing SDK close")
		}
	})
}

func TestMonitorStopsDuringBlockedProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &stalledHealth{entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
		a := &adapter{sdk: s}
		c := a.component(nil, "", options{}, false)
		a.monitor()
		<-s.entered
		done := make(chan error, 1)
		go func() { done <- c.Close(t.Context()) }()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("monitor blocked shutdown")
		}
		select {
		case <-s.closed:
			t.Error("SDK closed early")
		default:
		}
		close(s.release)
		synctest.Wait()
		select {
		case <-s.closed:
		default:
			t.Error("SDK not released")
		}
	})
}
