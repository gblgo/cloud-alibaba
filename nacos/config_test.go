// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type configStub struct {
	listener  vo.ConfigParam
	fail      bool
	reads     int
	cancelled bool
	closed    bool
}

func (s *configStub) ListenConfig(p vo.ConfigParam) error {
	s.listener = p
	if s.fail {
		return errors.New("listen failed")
	}
	return nil
}
func (s *configStub) GetConfig(p vo.ConfigParam) (string, error) {
	s.reads++
	if p.DataId != s.listener.DataId || p.Group != s.listener.Group {
		return "", errors.New("wrong key")
	}
	return "gbl: {business: {count: 42}}", nil
}
func (s *configStub) CancelListenConfig(p vo.ConfigParam) error {
	s.cancelled = p.DataId == s.listener.DataId && p.Group == s.listener.Group
	return nil
}
func (s *configStub) CloseClient() { s.closed = s.cancelled }

func TestConfigListener(t *testing.T) {
	key := vo.ConfigParam{DataId: "test.yaml", Group: "demo"}
	failed := &configStub{fail: true}
	if _, err := listen(failed, key); err == nil || !failed.closed {
		t.Fatal("failed listener leaked")
	}
	sdk := &configStub{}
	s, err := listen(sdk, key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Load(ctx); !errors.Is(err, context.Canceled) || sdk.reads != 0 {
		t.Fatal("canceled fetch reached SDK")
	}
	var tasks sync.WaitGroup
	for range 100 {
		tasks.Go(func() { sdk.listener.OnChange("", "demo", "test.yaml", "old notification") })
	}
	tasks.Wait()
	if len(s.Changes()) != 1 {
		t.Fatal("callbacks not coalesced")
	}
	doc, err := s.Load(t.Context())
	if err != nil || string(doc) != "gbl: {business: {count: 42}}" {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil || !sdk.closed {
		t.Fatal("listener not removed before SDK shutdown")
	}
	sdk.listener.OnChange("", "demo", "test.yaml", "late callback")
}
