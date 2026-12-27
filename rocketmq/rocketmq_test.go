// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package rocketmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type mockSender struct {
	sent   atomic.Int32
	closed atomic.Int32
	sendFn func(context.Context, string, string, []byte) error
}

func (p *mockSender) send(ctx context.Context, topic, key string, body []byte) error {
	p.sent.Add(1)
	return p.sendFn(ctx, topic, key, body)
}
func (p *mockSender) close() error { p.closed.Add(1); return nil }

type mockReceiver struct {
	closed    atomic.Int32
	receiveFn func(context.Context) (*delivery, error)
}

func (c *mockReceiver) close() error { c.closed.Add(1); return nil }
func (c *mockReceiver) receive(ctx context.Context, _ time.Duration) (*delivery, error) {
	return c.receiveFn(ctx)
}

func config() options {
	o := defaults()
	o.Endpoint = "127.0.0.1:8081"
	o.Topics = []string{"Orders"}
	return o
}

func TestValidation(t *testing.T) {
	for _, change := range []func(*options){
		func(o *options) { o.Endpoint = "127.0.0.1" },
		func(o *options) { o.Topics = nil },
		func(o *options) { o.Topics = []string{"a/b"} },
		func(o *options) { o.Topics = []string{"a", "a"} },
		func(o *options) { o.Group = "unused" },
		func(o *options) { o.AccessKey = "missing-secret" },
		func(o *options) { o.Workers = 0 },
		func(o *options) { o.Timeout = 0 },
	} {
		o := config()
		change(&o)
		if err := o.validate(nil); err == nil {
			t.Fatalf("accepted %+v", o)
		}
	}
	o := config()
	handlers := map[string]handler{"Orders": nil}
	if o.validate(handlers) == nil {
		t.Fatal("missing group")
	}
	o.Group = "stock"
	o.InvisibleDuration = o.HandlerTimeout + o.Timeout
	if o.validate(handlers) == nil {
		t.Fatal("unsafe ACK budget")
	}
}

func TestSendAndDrain(t *testing.T) {
	if err := Send("Orders", "42", 42); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	p := &mockSender{sendFn: func(ctx context.Context, topic, key string, body []byte) error {
		if topic != "Orders" || key != "42" || string(body) != "{\"id\":42}" {
			t.Error("bad message")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("missing deadline")
		}
		close(entered)
		<-release
		return nil
	}}
	c, err := component(config(), nil, func(options, []string) (producer, consumer, error) { return p, nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := Send("Unknown", "42", 42); !errors.Is(err, ErrTopic) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := SendContext(ctx, "Orders", "42", 42); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := Send("Orders", "42", make(chan int)); err == nil {
		t.Error("invalid JSON")
	}
	result := make(chan error, 1)
	go func() { result <- Send("Orders", "42", map[string]int{"id": 42}) }()
	<-entered
	if err := c.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if p.closed.Load() != 0 {
		t.Fatal("closed in-flight send")
	}
	if err := Send("Orders", "42", 42); !errors.Is(err, ErrUnavailable) {
		t.Fatal("send during shutdown")
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if p.closed.Load() != 1 || p.sent.Load() != 1 {
		t.Fatal("unexpected send or cleanup count")
	}
}

func TestStartupRollback(t *testing.T) {
	p := new(mockSender)
	sentinel := errors.New("consumer failed")
	c, _ := component(config(), nil, func(options, []string) (producer, consumer, error) { return p, nil, sentinel })
	if err := c.Start(t.Context()); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if active.Load() != nil {
		t.Fatal("published failed component")
	}
	if err := c.Close(t.Context()); err != nil || p.closed.Load() != 1 {
		t.Fatal("producer leaked", err)
	}

	entered, ready := make(chan struct{}), make(chan struct{})
	c, _ = component(config(), nil, func(options, []string) (producer, consumer, error) { close(entered); <-ready; return p, nil, nil })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()
	<-entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	close(ready)
	_ = c.Close(t.Context())
	for until := time.Now().Add(2 * time.Second); p.closed.Load() != 2 && time.Now().Before(until); {
		time.Sleep(time.Millisecond)
	}
	if p.closed.Load() != 2 || active.Load() != nil {
		t.Fatal("late client leaked")
	}
}

func TestAckPolicy(t *testing.T) {
	defer func() { subscriptions.handlers = nil }()
	SubscribeContext("Orders", func(ctx context.Context, id int) error {
		m, ok := FromContext(ctx)
		if !ok || m.ID != "msg" || m.Attempt != 2 {
			t.Error("missing metadata")
		}
		switch id {
		case 1:
			return errors.New("retry")
		case 2:
			panic("handler panic")
		case 3:
			<-ctx.Done()
		}
		return nil
	})
	Subscribe("Simple", func(v string) error {
		if v != "ok" {
			t.Error(v)
		}
		return nil
	})
	s := service{opts: config(), handlers: subscriptions.handlers}
	s.opts.HandlerTimeout = 20 * time.Millisecond
	acked := 0
	d := delivery{Metadata: Metadata{Topic: "Orders", ID: "msg", Attempt: 2}, ack: func(ctx context.Context) error { acked++; return ctx.Err() }}
	for _, input := range []string{"invalid", "1", "2", "3"} {
		d.body = []byte(input)
		if err := s.process(t.Context(), &d); err == nil || acked != 0 {
			t.Error("acknowledged failure", input)
		}
	}
	d.body = []byte("4")
	if err := s.process(t.Context(), &d); err != nil || acked != 1 {
		t.Fatal("acknowledge success", err)
	}
	d.Topic = "Simple"
	d.body = []byte(`"ok"`)
	if err := s.process(t.Context(), &d); err != nil || acked != 2 {
		t.Fatal("simple consumer", err)
	}
	d.ack = func(context.Context) error { return errors.New("lost ACK") }
	if s.process(t.Context(), &d) == nil {
		t.Fatal("lost ACK error ignored")
	}
}

func TestConsumerHealthAndCanceledDrain(t *testing.T) {
	o := config()
	o.Group = "stock"
	o.Topics = nil
	o.Workers = 1
	var polls, acks atomic.Int32
	allow := make(chan struct{})
	inHandler := make(chan struct{})
	canceled := make(chan struct{})
	r := &mockReceiver{receiveFn: func(ctx context.Context) (*delivery, error) {
		if polls.Add(1) == 1 {
			return nil, errors.New("temporary broker outage")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-allow:
			return &delivery{Metadata: Metadata{Topic: "Orders"}, ack: func(context.Context) error { acks.Add(1); return nil }}, nil
		}
	}}
	handlers := map[string]handler{"Orders": func(ctx context.Context, _ []byte) error {
		close(inHandler)
		<-ctx.Done()
		close(canceled)
		return nil
	}}
	c, err := component(o, handlers, func(options, []string) (producer, consumer, error) { return nil, r, nil })
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	if err = c.Ready(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(2 * time.Second)
	for c.Check(t.Context()) == nil {
		if time.Now().After(until) {
			t.Fatal("failed poll did not affect readiness")
		}
		time.Sleep(time.Millisecond)
	}
	close(allow)
	select {
	case <-inHandler:
	case <-time.After(2 * time.Second):
		t.Fatal("polling did not recover")
	}
	if err := c.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Stopping(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("handler cancellation missing")
	}
	if err = c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if polls.Load() != 2 || acks.Load() != 0 || r.closed.Load() != 1 {
		t.Fatal("unexpected delivery or cleanup count")
	}
}

func TestDrainConsumer(t *testing.T) {
	started, resume := make(chan struct{}), make(chan struct{})
	var attempts, acks atomic.Int32
	m := &delivery{Metadata: Metadata{Topic: "Orders"}, ack: func(ctx context.Context) error { acks.Add(1); return ctx.Err() }}
	receiver := &mockReceiver{receiveFn: func(ctx context.Context) (*delivery, error) {
		if attempts.Add(1) == 1 {
			return m, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	handlers := map[string]handler{"Orders": func(ctx context.Context, _ []byte) error {
		close(started)
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	o := config()
	o.Group = "stock"
	o.Topics = nil
	c, err := component(o, handlers, func(options, []string) (producer, consumer, error) { return nil, receiver, nil })
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 0 {
		t.Fatal("polled before Ready")
	}
	if err = c.Ready(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	<-started
	stop := make(chan error, 1)
	go func() { stop <- c.Stopping(t.Context()) }()
	select {
	case <-stop:
		t.Fatal("did not drain")
	case <-time.After(15 * time.Millisecond):
	}
	close(resume)
	if err = <-stop; err != nil {
		t.Fatal(err)
	}
	if err = c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if acks.Load() != 1 || receiver.closed.Load() != 1 {
		t.Fatal("missing ACK or close")
	}
}
