// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"testing"

	"github.com/gblgo/cloud/loadbalance"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type registrationStub struct {
	naming
	scheme string
	weight float64
}

func (s *registrationStub) RegisterInstance(p vo.RegisterInstanceParam) (bool, error) {
	s.scheme = p.Metadata["scheme"]
	s.weight = p.Weight
	return true, nil
}

func (s *registrationStub) SelectOneHealthyInstance(vo.SelectOneHealthInstanceParam) (*model.Instance, error) {
	if s.weight < 1 {
		panic("invalid argument to Intn")
	}
	return nil, errors.New("healthy instance list is empty!")
}

func TestFractionalRegistrationAndEmptySelection(t *testing.T) {
	for _, weight := range []float64{0.5, 1, 1.5} {
		sdk := new(registrationStub)
		a := &adapter{sdk: sdk}
		c := a.component(nil, "users", options{IP: "127.0.0.1", Register: true, Scheme: "http", Weight: weight}, false)
		if err := c.Ready(t.Context(), &net.TCPAddr{Port: 9800}); err != nil || sdk.weight != weight {
			t.Fatal("changed advertised weight", sdk.weight, err)
		}
		p := picker{a: a}
		if _, err := p.Pick(t.Context()); !errors.Is(err, loadbalance.ErrNoInstances) {
			t.Fatal("expected no selectable instances", err)
		}
	}
}

func TestRegistrationScheme(t *testing.T) {
	for _, tc := range []struct {
		tls, auto bool
		cfg, want string
	}{
		{true, true, "http", "https"}, {false, true, "https", "http"}, {true, false, "http", "http"}, {false, false, "https", "https"},
	} {
		sdk := new(registrationStub)
		a := &adapter{sdk: sdk}
		c := a.component(nil, "users", options{IP: "127.0.0.1", Register: true, Scheme: tc.cfg, Weight: 1}, tc.auto)
		srv := new(http.Server)
		if tc.tls {
			srv.TLSConfig = &tls.Config{Certificates: []tls.Certificate{{}}}
		}
		ctx := context.WithValue(t.Context(), http.ServerContextKey, srv)
		if err := c.Ready(ctx, &net.TCPAddr{Port: 9800}); err != nil || sdk.scheme != tc.want {
			t.Fatalf("%+v got %q err %v", tc, sdk.scheme, err)
		}
	}
}
