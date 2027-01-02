// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"testing"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type blockedSDK struct {
	naming
	entered, release chan struct{}
}

func (s *blockedSDK) SelectOneHealthyInstance(vo.SelectOneHealthInstanceParam) (*model.Instance, error) {
	close(s.entered)
	<-s.release
	return nil, nil
}

func TestPickCancel(t *testing.T) {
	s := &blockedSDK{entered: make(chan struct{}), release: make(chan struct{})}
	p := &picker{a: &adapter{sdk: s}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := p.Pick(ctx); done <- err }()
	<-s.entered
	cancel()
	select {
	case <-time.After(150 * time.Millisecond):
		close(s.release)
		t.Errorf("Pick still blocked 150ms after cancellation, returned %v after SDK release", <-done)
	case err := <-done:
		close(s.release)
		if err != context.Canceled {
			t.Fatal(err)
		}
	}
}

func TestLateSDKCleanup(t *testing.T) {
	var g sdkCalls
	ctx, cancel := context.WithCancel(context.Background())
	entered, release, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { <-entered; cancel() }()
	_, err := sdkCall(ctx, &g, func() (int, error) { close(entered); <-release; return 1, nil })
	if err != context.Canceled {
		t.Fatal(err)
	}
	g.finish(func() { close(closed) })
	select {
	case <-closed:
		t.Fatal("closed active SDK")
	default:
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("cleanup missing")
	}
}

func TestWorkerNilPanicIsNotSuccess(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	completed := false
	defer func() {
		_ = recover()
		if completed {
			t.Error("SDK panic returned as success")
		}
	}()
	_, _ = sdkCall(t.Context(), new(sdkCalls), func() (int, error) { panic(nil) })
	completed = true
}
