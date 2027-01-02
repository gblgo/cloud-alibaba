// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/gblgo/cloud/client"
	"github.com/gblgo/cloud/loadbalance"
	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/cloud/registry"
	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

var errUnavailable = errors.New("nacos: naming connection unavailable")

type naming interface {
	RegisterInstance(vo.RegisterInstanceParam) (bool, error)
	DeregisterInstance(vo.DeregisterInstanceParam) (bool, error)
	SelectOneHealthyInstance(vo.SelectOneHealthInstanceParam) (*model.Instance, error)
	Subscribe(*vo.SubscribeParam) error
	Unsubscribe(*vo.SubscribeParam) error
	ServerHealthy() bool
	CloseClient()
}

type adapter struct {
	calls          sdkCalls
	group, cluster string
	sdk            naming
	offline        atomic.Pointer[time.Time]
	stopMonitor    func()
}

var _ registry.Registry = (*adapter)(nil)

func validateName(name string) error {
	if name == "" || strings.Contains(name, "@@") || strings.ContainsAny(name, "/\\") || strings.IndexFunc(name, unicode.IsSpace) >= 0 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return errors.New("nacos: expected a service name without group, path or whitespace")
	}
	return nil
}

func (a *adapter) Register(ctx context.Context, item metadata.Instance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := item.Validate(); err != nil {
		return err
	}
	if err := validateName(item.Name); err != nil {
		return err
	}
	data := maps.Clone(item.Metadata)
	if data == nil {
		data = make(map[string]string)
	}
	if item.Scheme != "" {
		data["scheme"] = item.Scheme
	}
	if item.Version != "" {
		data["version"] = item.Version
	}
	weight := item.Weight
	if weight == 0 {
		weight = 1
	}
	// Preserve fractional registrations used by other Nacos consumers,
	// but surface the Go SDK's lossy selection policy at publication time.
	if weight != math.Trunc(weight) {
		sdklog.Logger("nacos").Warnf("Service %s has fractional weight %g. The Go SDK truncates it to %g", item.Name, weight, math.Trunc(weight))
	}
	ok, err := a.sdk.RegisterInstance(vo.RegisterInstanceParam{
		ServiceName: item.Name, GroupName: a.group, ClusterName: a.cluster,
		Ip: item.Address, Port: uint64(item.Port), Weight: weight, Metadata: data,
		Healthy: !item.Unhealthy, Enable: true, Ephemeral: true,
	})
	if err != nil {
		return fmt.Errorf("nacos: register %q: %w", item.Name, err)
	}
	if !ok {
		return fmt.Errorf("nacos: registration of %q rejected", item.Name)
	}
	return ctx.Err()
}

func (a *adapter) Deregister(ctx context.Context, item metadata.Instance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := item.Validate(); err != nil {
		return err
	}
	if err := validateName(item.Name); err != nil {
		return err
	}
	ok, err := a.sdk.DeregisterInstance(vo.DeregisterInstanceParam{
		ServiceName: item.Name, GroupName: a.group, Cluster: a.cluster,
		Ip: item.Address, Port: uint64(item.Port), Ephemeral: true,
	})
	if err != nil {
		return fmt.Errorf("nacos: deregister %q: %w", item.Name, err)
	}
	if !ok {
		return fmt.Errorf("nacos: deregistration of %q rejected", item.Name)
	}
	return ctx.Err()
}

// ServerHealthy may block on HTTP. Keep the SDK alive until it actually
// returns, even if the probe caller or monitor has already stopped.
func (a *adapter) checkHealth(ctx context.Context) error {
	healthy, err := sdkCall(ctx, &a.calls, func() (healthy bool, err error) {
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				err = errors.New("nacos: SDK health check panicked")
			}
		}()
		healthy = a.sdk.ServerHealthy()
		completed = true
		return healthy, nil
	})
	if err != nil {
		return err
	}
	if !healthy {
		return errUnavailable
	}
	return nil
}

// Subscribe does not report connection loss. Probe once per SDK, off the
// request path, since ServerHealthy can fall back to an HTTP call.
func (a *adapter) monitor() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	a.stopMonitor = func() { cancel(); <-done }
	go func() {
		defer close(done)
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				err := a.checkHealth(ctx)
				if ctx.Err() != nil {
					return
				}
				a.recordHealth(err == nil)
			}
		}
	}()
}

func (a *adapter) recordHealth(healthy bool) {
	if healthy {
		a.offline.Store(nil)
	} else if a.offline.Load() == nil {
		now := time.Now()
		a.offline.Store(&now)
	}
}

// Keep only the subscription handle. Nacos owns all endpoints and updates.
type picker struct {
	a        *adapter
	sub      vo.SubscribeParam
	maxStale time.Duration
	closed   atomic.Bool
}

func (a *adapter) open(ctx context.Context, name string, maxStale time.Duration) (client.Picker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateName(name); err != nil {
		return nil, err
	}
	p := &picker{a: a, maxStale: maxStale}
	p.sub = vo.SubscribeParam{
		GroupName: a.group, ServiceName: name,
		// Prime the SDK cache once. We never need a copy of the pushed list.
		SubscribeCallback: func([]model.Instance, error) {},
	}
	err := a.sdk.Subscribe(&p.sub)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		// The SDK installs the callback before attempting the remote subscribe.
		return nil, errors.Join(err, p.Close())
	}
	return p, nil
}

func (p *picker) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	return p.a.sdk.Unsubscribe(&p.sub)
}

// Pick delegates caching and weighted selection to the SDK. The offline
// deadline limits how long a cached result can be trusted after disconnect.
func (p *picker) Pick(ctx context.Context) (metadata.Instance, error) {
	if err := ctx.Err(); err != nil {
		return metadata.Instance{}, err
	}
	if p.closed.Load() {
		return metadata.Instance{}, loadbalance.ErrClosed
	}
	if since := p.a.offline.Load(); since != nil && time.Since(*since) >= p.maxStale {
		return metadata.Instance{}, errUnavailable
	}
	h, err := sdkCall(ctx, &p.a.calls, p.selectOne)
	if ctx.Err() != nil {
		return metadata.Instance{}, ctx.Err()
	}
	if err != nil {
		return metadata.Instance{}, fmt.Errorf("nacos: select %q: %w", p.sub.ServiceName, err)
	}
	if p.closed.Load() {
		return metadata.Instance{}, loadbalance.ErrClosed
	}
	if h == nil || !h.Enable || !h.Healthy || h.Weight <= 0 || h.Port > 65535 {
		return metadata.Instance{}, loadbalance.ErrNoInstances
	}
	item := metadata.Instance{
		Id: h.InstanceId, Name: p.sub.ServiceName, Address: h.Ip, Port: int(h.Port), Weight: h.Weight,
		Scheme: h.Metadata["scheme"], Version: h.Metadata["version"], Metadata: maps.Clone(h.Metadata),
	}
	if item.Scheme == "" && h.Metadata["secure"] == "true" {
		item.Scheme = "https"
	}
	if item.Scheme != "" && item.Scheme != "http" && item.Scheme != "https" {
		return metadata.Instance{}, fmt.Errorf("nacos: unsupported scheme %q", item.Scheme)
	}
	if err := item.Validate(); err != nil {
		return metadata.Instance{}, fmt.Errorf("nacos: invalid instance: %w", err)
	}
	return item, nil
}

func (p *picker) selectOne() (host *model.Instance, err error) {
	// nacos-sdk-go v2.3.6 truncates fractional weights. If every eligible
	// weight is below one, its chooser calls rand.Intn(0), even in workers.
	completed := false
	defer func() {
		if !completed {
			v := recover()
			if v != "invalid argument to Intn" {
				panic(v)
			}
			err = fmt.Errorf("%w: Nacos requires a positive integer weight total", loadbalance.ErrNoInstances)
		}
	}()
	host, err = p.a.sdk.SelectOneHealthyInstance(vo.SelectOneHealthInstanceParam{
		GroupName: p.sub.GroupName, ServiceName: p.sub.ServiceName,
	})
	completed = true
	// v2.3.6 exposes no typed errors for these two cases.
	if err != nil && (err.Error() == "instance list is empty!" || err.Error() == "healthy instance list is empty!") {
		return nil, loadbalance.ErrNoInstances
	}
	return host, err
}
