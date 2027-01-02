// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/gblgo/gbl/requestscope"
	"seata.apache.org/seata-go/v2/pkg/client"
	"seata.apache.org/seata-go/v2/pkg/protocol/message"
	"seata.apache.org/seata-go/v2/pkg/remoting/getty"
	"seata.apache.org/seata-go/v2/pkg/tm"
	seatalog "seata.apache.org/seata-go/v2/pkg/util/log"
)

// The official SDK initializes process-global managers and flags once.
var initialized atomic.Bool

func initSDK(path string) (err error) {
	if !initialized.CompareAndSwap(false, true) {
		return errors.New("seata: SDK already initialized, restart to change configuration")
	}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = errors.New("seata: SDK initialization failed, check the SDK configuration")
		}
	}()
	// The SDK resets its logger while initializing the RM.
	logger := clientLogger{sdklog.Logger("seata")}
	seatalog.SetLogger(logger)
	defer seatalog.SetLogger(logger)
	// Seata Go 2.2.0 checks both singleton pointers outside sync.Once.
	// Initialize their configuration-independent state before InitPath can
	// start concurrent session callbacks and resource registration.
	getty.GetGettyClientHandlerInstance()
	getty.GetGettyRemotingClient()
	client.InitPath(path)
	completed = true
	return nil
}

func withGlobal(parent context.Context, name string, timeout time.Duration, run func() error) error {
	if err := parent.Err(); err != nil {
		return err
	}
	// Give the SDK its own role/status storage. A nested REQUIRED call must
	// not change the outer launcher's role. Keep rollback usable on disconnect.
	incoming := tm.GetXID(parent)
	manager := bind(context.WithoutCancel(parent), incoming)
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	cfg := &tm.GtxConfig{Name: name, Timeout: timeout, Propagation: tm.Required}
	err := tm.WithGlobalTx(manager, cfg, func(current context.Context) error {
		if !tm.IsGlobalTx(current) {
			return ErrMissingXId
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		business := bind(ctx, tm.GetXID(current))
		var result error
		requestscope.Capture().RunRequest(func() context.Context { return business }, func() { result = run() })
		if result != nil {
			return result
		}
		return ctx.Err()
	})
	if incoming != "" || !tm.IsGlobalTx(manager) {
		return err
	}
	// The SDK can report a rollback status with a nil commit error on timeout.
	status := *tm.GetTxStatus(manager)
	if err == nil && (status == message.GlobalStatusCommitted || status == message.GlobalStatusAsyncCommitting) {
		return nil
	}
	if err != nil && status == message.GlobalStatusRollbacked {
		return err
	}
	return errors.Join(fmt.Errorf("%w (status %d)", ErrOutcome, status), err)
}
