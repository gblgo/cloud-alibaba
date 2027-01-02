// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"testing"
	"time"

	"seata.apache.org/seata-go/v2/pkg/discovery"
	"seata.apache.org/seata-go/v2/pkg/protocol/message"
)

func TestRegistrationRequiresConfirmation(t *testing.T) {
	for _, ok := range []bool{true, false} {
		err := registerConfirmed("resource", func(req any) (any, error) {
			if req.(message.RegisterRMRequest).ResourceIds != "resource" {
				t.Fatal(req)
			}
			var ack message.RegisterRMResponse
			ack.Identified = ok
			return ack, nil
		})
		if (err == nil) != ok {
			t.Fatalf("identified=%t err=%v", ok, err)
		}
	}
	if registerConfirmed("resource", func(any) (any, error) { return nil, nil }) == nil {
		t.Fatal("missing reply accepted")
	}
}

func TestLeaderRegistrationRetriesOnlyCurrentElection(t *testing.T) {
	var s service
	defer s.stopRegistration()
	node := &discovery.ServiceInstance{Addr: "leader"}
	attempts := 0
	s.election.Lock()
	s.registerLeader(node, func() bool {
		attempts++
		return attempts > 1
	}, 5*time.Millisecond)
	marked := s.registeredWith(node)
	s.election.Unlock()
	if marked {
		t.Fatal("unconfirmed registration marked ready")
	}
	deadline := time.Now().Add(2 * time.Second)
	for !s.registeredWith(node) {
		if time.Now().After(deadline) {
			t.Fatal("registration did not recover")
		}
		time.Sleep(time.Millisecond)
	}
	s.election.Lock()
	s.registered.Store(nil)
	s.registerLeader(node, func() bool { return false }, time.Hour)
	s.election.Unlock()
	s.onLeaderChange(discovery.RegistryChangeEvent{})
	s.election.Lock()
	defer s.election.Unlock()
	if s.retry != nil || s.registeredWith(node) || attempts != 2 {
		t.Fatal("stale retry survived leader loss")
	}
}
