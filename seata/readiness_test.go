// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/gblgo/gbl/requestscope"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/core"
)

type pendingSubscription struct{}

func (pendingSubscription) Unsubscribe() {}

func TestUnconfirmedLeaderRejectsNewWork(t *testing.T) {
	s := &service{subscription: pendingSubscription{}}
	s.opts.Timeout = time.Second
	s.engine = new(core.ProcessCtrlStateMachineEngine)
	if !active.CompareAndSwap(nil, s) {
		t.Fatal("unexpected active service")
	}
	defer active.CompareAndSwap(s, nil)
	ctx := bind(context.Background(), "example:42")
	requestscope.Snapshot{}.RunRequest(func() context.Context { return ctx }, func() {
		fail := func() error { t.Fatal("unexpected transaction"); return nil }
		for name, err := range map[string]error{
			"global": Global("demo", fail),
			"branch": Branch(func(*sql.Tx) error { return fail() }),
			"tcc":    Try("demo", struct{}{}),
		} {
			if !errors.Is(err, ErrUnavailable) {
				t.Errorf("%s admitted without confirmation: %v", name, err)
			}
		}
		_, err := runSaga("start", "demo", func(context.Context, *core.ProcessCtrlStateMachineEngine) (SagaInstance, error) {
			return nil, fail()
		})
		if !errors.Is(err, ErrUnavailable) {
			t.Errorf("Saga admitted without confirmation: %v", err)
		}
	})
}
