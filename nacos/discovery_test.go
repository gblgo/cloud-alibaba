// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gblgo/cloud/loadbalance"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type fakeNaming struct {
	reg     vo.RegisterInstanceParam
	unreg   []vo.DeregisterInstanceParam
	reject  bool
	closed  bool
	mu      sync.Mutex
	hosts   []model.Instance
	picks   int
	fail    any
	sub     *vo.SubscribeParam
	offline atomic.Bool
	removed atomic.Int32
}

func (f *fakeNaming) RegisterInstance(p vo.RegisterInstanceParam) (bool, error) {
	f.reg = p
	return !f.reject, nil
}

func (f *fakeNaming) DeregisterInstance(p vo.DeregisterInstanceParam) (bool, error) {
	f.unreg = append(f.unreg, p)
	return true, nil
}

func (f *fakeNaming) ServerHealthy() bool { return !f.offline.Load() }
func (f *fakeNaming) CloseClient()        { f.closed = true }

func (f *fakeNaming) SelectOneHealthyInstance(p vo.SelectOneHealthInstanceParam) (*model.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sub == nil || f.sub.ServiceName != p.ServiceName || f.sub.GroupName != p.GroupName {
		return nil, errors.New("unexpected service or group")
	}
	f.picks++
	if f.fail != nil {
		panic(f.fail)
	}
	if len(f.hosts) == 0 {
		return nil, errors.New("instance list is empty!")
	}
	// The SDK's decision must be used verbatim, even after a previous pick.
	return &f.hosts[len(f.hosts)-1], nil
}

func (f *fakeNaming) Subscribe(p *vo.SubscribeParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sub = p
	if f.offline.Load() {
		return errUnavailable
	}
	return nil
}

func (f *fakeNaming) Unsubscribe(p *vo.SubscribeParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sub != p {
		return errors.New("different callback removed")
	}
	f.sub = nil
	f.removed.Add(1)
	return nil
}

func TestReadyAndStopping(t *testing.T) {
	for _, reject := range []bool{false, true} {
		f := &fakeNaming{reject: reject}
		a := &adapter{group: "DEMO", cluster: "west", sdk: f}
		opts := options{Register: true, Weight: 2, Scheme: "https", Metadata: map[string]string{"version": "one"}}
		c := a.component("", "users", opts)
		if f.reg.Port != 0 {
			t.Fatal("registered before Ready")
		}
		err := c.Ready(t.Context(), &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 39150})
		if (err != nil) != reject {
			t.Fatalf("Ready: %v", err)
		}
		r := f.reg
		if r.ServiceName != "users" || r.GroupName != "DEMO" || r.ClusterName != "west" || r.Port != 39150 || r.Ip != "127.0.0.1" || !r.Enable || !r.Healthy || !r.Ephemeral || r.Weight != 2 || r.Metadata["scheme"] != "https" || opts.Metadata["scheme"] != "" {
			t.Fatalf("unexpected registration: %+v", r)
		}
		for range 2 {
			if err := c.Stopping(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if len(f.unreg) != 1 || f.unreg[0].Port != r.Port || f.unreg[0].Cluster != r.ClusterName || f.unreg[0].GroupName != r.GroupName || !f.unreg[0].Ephemeral {
			t.Fatalf("unexpected deregistration: %+v", f.unreg)
		}
		if err := c.Close(t.Context()); err != nil || !f.closed {
			t.Fatal("SDK not closed")
		}
		if c := a.component("", "", options{}); c.Ready != nil || c.Stopping != nil {
			t.Fatal("consumer only registration")
		}
	}
}

func TestSDKSelectionAndClose(t *testing.T) {
	host := model.Instance{Ip: "127.0.0.1", Port: 9801, Weight: 3, Enable: true, Healthy: true, Metadata: map[string]string{"version": "v1", "secure": "true"}}
	f := &fakeNaming{hosts: []model.Instance{host}}
	a := &adapter{group: "DEMO", sdk: f}
	ctx := t.Context()
	p, err := a.open(ctx, "users", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if f.sub.GroupName != "DEMO" || f.sub.ServiceName != "users" {
		t.Fatalf("wrong subscription: %+v", f.sub)
	}
	got, err := p.Pick(ctx)
	if err != nil || got.Port != 9801 || got.Weight != 3 || got.Scheme != "https" || got.Version != "v1" {
		t.Fatalf("got %v %v", got, err)
	}
	got.Metadata["version"] = "changed"
	if host.Metadata["version"] != "v1" {
		t.Fatal("leaked SDK metadata")
	}
	second := host
	second.Port = 9802
	f.hosts = []model.Instance{host, second}
	for range 3 {
		if got, err := p.Pick(ctx); err != nil || got.Port != 9802 {
			t.Fatalf("ignored SDK selection: %v %v", got, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Pick(canceled); !errors.Is(err, context.Canceled) || f.picks != 4 {
		t.Fatalf("cancellation: %v picks=%d", err, f.picks)
	}
	var group sync.WaitGroup
	for range 5 {
		group.Go(func() {
			if err := p.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if _, err := p.Pick(ctx); !errors.Is(err, loadbalance.ErrClosed) || f.removed.Load() != 1 {
		t.Fatalf("close: %v", err)
	}
}

func TestOutageAndRecovery(t *testing.T) {
	ctx := t.Context()
	host := model.Instance{Ip: "127.0.0.1", Port: 9801, Weight: 1, Enable: true, Healthy: true}
	f := &fakeNaming{hosts: []model.Instance{host}}
	a := &adapter{group: "DEMO", sdk: f}
	f.offline.Store(true)
	if _, err := a.open(ctx, "users", 0); !errors.Is(err, errUnavailable) || f.removed.Load() != 1 {
		t.Fatal("failed subscription retained")
	}
	f.offline.Store(false)
	p, err := a.open(ctx, "users", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	a.recordHealth(false)
	if got, err := p.Pick(ctx); err != nil || got.Port != 9801 {
		t.Fatalf("grace period: %v %v", got, err)
	}
	f.hosts = nil
	if _, err := p.Pick(ctx); !errors.Is(err, loadbalance.ErrNoInstances) {
		t.Fatalf("empty cache: %v", err)
	}
	expired := time.Now().Add(-2 * time.Minute)
	a.offline.Store(&expired)
	a.recordHealth(false)
	if _, err := p.Pick(ctx); !errors.Is(err, errUnavailable) || f.picks != 2 {
		t.Fatalf("expired: %v picks=%d", err, f.picks)
	}
	host.Port = 9802
	f.hosts = []model.Instance{host}
	a.recordHealth(true)
	if got, err := p.Pick(ctx); err != nil || got.Port != 9802 {
		t.Fatalf("recovery: %v %v", got, err)
	}
}

func TestSDKInvalidResults(t *testing.T) {
	ctx := t.Context()
	f := &fakeNaming{}
	a := &adapter{group: "DEMO", sdk: f}
	p, err := a.open(ctx, "users", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	a.recordHealth(false)
	if _, err := p.Pick(ctx); !errors.Is(err, errUnavailable) || f.picks != 0 {
		t.Fatalf("zero max-stale: %v", err)
	}
	a.recordHealth(true)
	for _, change := range []func(*model.Instance){
		func(h *model.Instance) { h.Healthy = false }, func(h *model.Instance) { h.Enable = false }, func(h *model.Instance) { h.Weight = 0 },
		func(h *model.Instance) { h.Port = 65536 }, func(h *model.Instance) { h.Ip = "bad/path" }, func(h *model.Instance) { h.Metadata = map[string]string{"scheme": "file"} },
	} {
		h := model.Instance{Ip: "127.0.0.1", Port: 9801, Weight: 1, Enable: true, Healthy: true}
		change(&h)
		f.hosts = []model.Instance{h}
		if _, err := p.Pick(ctx); err == nil {
			t.Fatalf("accepted %+v", h)
		}
	}
	f.fail = "invalid argument to Intn"
	if _, err := p.Pick(ctx); !errors.Is(err, loadbalance.ErrNoInstances) {
		t.Fatalf("invalid weights: %v", err)
	}
	f.fail = "unrelated"
	defer func() {
		if recover() != "unrelated" {
			t.Fatal("swallowed unrelated SDK panic")
		}
	}()
	_, _ = p.Pick(ctx)
}
