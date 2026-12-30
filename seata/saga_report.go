// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/gblgo/gbl/boot/sdklog"
	"seata.apache.org/seata-go/v2/pkg/protocol/message"
	"seata.apache.org/seata-go/v2/pkg/remoting/getty"
	"seata.apache.org/seata-go/v2/pkg/rm"
	sagarm "seata.apache.org/seata-go/v2/pkg/saga/rm"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/config"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/store/db"
	sagatm "seata.apache.org/seata-go/v2/pkg/saga/tm"
	"seata.apache.org/seata-go/v2/pkg/tm"
	gettytm "seata.apache.org/seata-go/v2/pkg/tm/transaction/getty"
)

// Seata Go v2.2.0 provides the report codec and transport, but its default
// TM GlobalReport method is a stub. Keep the SDK's template for all other RPCs.
type reportingTemplate struct {
	sagatm.DefaultSagaTransactionalTemplate
}

type reportKey struct{}
type reportState struct {
	attempted    atomic.Bool
	acknowledged atomic.Bool
}

func (s *service) configureReports(cfg *config.DefaultStateMachineConfig) error {
	store, persistent := cfg.StateLogStore().(*db.StateLogStore)
	if !persistent {
		return nil
	}
	app, group := rm.GetRmAppAndGroup()
	_, registered := sagarm.GetSagaResourceManager().GetCachedResources().Load(app + "#" + group)
	// Without a TC template the SDK dereferences a nil reporter on failed tasks.
	if !registered || !cfg.IsSagaBranchRegisterEnable() {
		return errors.New("seata: persistent Saga requires tc_enabled and saga_branch_register_enable")
	}
	if _, ok := tm.GetGlobalTransactionManager().(*gettytm.GettyGlobalTransactionManager); !ok {
		return errors.New("seata: persistent Saga reporting requires transport.protocol: seata")
	}
	store.SetSagaTransactionalTemplate(&reportingTemplate{})
	s.persistent = true
	return nil
}

// ReportTransaction delegates encoding, routing and response handling to the
// official client. An application-level success requires a TC acknowledgement.
func (*reportingTemplate) ReportTransaction(ctx context.Context, tx *tm.GlobalTransaction) error {
	if tx == nil || tx.Xid == "" {
		return ErrMissingXId
	}
	state, _ := ctx.Value(reportKey{}).(*reportState)
	if state != nil {
		state.attempted.Store(true)
	}
	response, err := getty.GetGettyRemotingClient().SendSyncRequest(message.GlobalReportRequest{
		AbstractGlobalEndRequest: message.AbstractGlobalEndRequest{Xid: tx.Xid},
		GlobalStatus:             tx.TxStatus,
	})
	if err != nil {
		return err
	}
	reply, ok := response.(message.GlobalReportResponse)
	if !ok || reply.ResultCode != message.ResultCodeSuccess {
		return ErrOutcome
	}
	if state != nil {
		state.acknowledged.Store(true)
	}
	sdklog.Logger("seata").Infof("Saga report acknowledged by TC (status=%d)", tx.TxStatus)
	return nil
}
