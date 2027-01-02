// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/gblgo/gbl/requestscope"
	"seata.apache.org/seata-go/v2/pkg/rm/tcc"
	"seata.apache.org/seata-go/v2/pkg/tm"
)

// BusinessActionContext is the native context reconstructed by Seata for phase two.
type BusinessActionContext = tm.BusinessActionContext

// CurrentAction returns the branch context supplied to Prepare by Seata.
func CurrentAction(ctx context.Context) *BusinessActionContext {
	return tm.GetBusinessActionContext(ctx)
}

// TCCAction implements the SDK callbacks. Commit and Rollback can be retried
// on another process and must tolerate duplicate and empty reservations.
type TCCAction interface {
	Prepare(context.Context, any) (bool, error)
	Commit(context.Context, *BusinessActionContext) (bool, error)
	Rollback(context.Context, *BusinessActionContext) (bool, error)
}

type namedAction struct {
	TCCAction
	name string
}

func (a namedAction) GetActionName() string { return a.name }

// The native RM checks only the error for phase two. Never acknowledge a
// negative business vote as a successful commit or rollback.
func (a namedAction) Commit(ctx context.Context, b *BusinessActionContext) (bool, error) {
	ok, err := a.TCCAction.Commit(ctx, b)
	return a.vote("commit", ok, err)
}

func (a namedAction) Rollback(ctx context.Context, b *BusinessActionContext) (bool, error) {
	ok, err := a.TCCAction.Rollback(ctx, b)
	return a.vote("rollback", ok, err)
}

func (a namedAction) vote(phase string, ok bool, err error) (bool, error) {
	if !ok && err == nil {
		err = fmt.Errorf("seata: TCC %s rejected %s", a.name, phase)
	}
	if err != nil {
		sdklog.Logger("seata").Warnf("TCC %s failed for %s", phase, a.name)
	}
	return ok, err
}

var actions = map[string]namedAction{}

type tccActions map[string]*tcc.TCCServiceProxy

// RegisterTCC declares a singleton before Boot starts. The CLI generates this
// call for @TCC declarations. SDK proxy creation waits for RM initialization.
func RegisterTCC(name string, action TCCAction) {
	if initialized.Load() || strings.TrimSpace(name) == "" || strings.ContainsAny(name, ",;\r\n") ||
		!reflect.Indirect(reflect.ValueOf(action)).IsValid() || actions[name].TCCAction != nil {
		panic("seata: invalid, duplicate or late TCC registration")
	}
	actions[name] = namedAction{action, name}
}

func (s *service) startActions() error {
	s.tccActions = make(tccActions, len(actions))
	for name, action := range actions {
		proxy, err := tcc.NewTCCServiceProxy(action)
		if err != nil {
			return fmt.Errorf("seata: register TCC action %s: %w", name, err)
		}
		s.tccActions[name] = proxy
		sdklog.Logger("seata").Infof("Registered TCC action %s", name)
	}
	return nil
}

// Try invokes the native Prepare proxy in the current global transaction.
// Only exported fields tagged with tccParam are included in phase-two data.
func Try(name string, params any) error {
	s := active.Load()
	if !s.readyForWork() {
		return ErrUnavailable
	}
	ctx := requestscope.Context()
	if !tm.IsGlobalTx(ctx) {
		return ErrMissingXId
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	proxy := s.tccActions[name]
	if proxy == nil {
		return fmt.Errorf("seata: unknown TCC action %q", name)
	}
	if reflect.Indirect(reflect.ValueOf(params)).Kind() != reflect.Struct {
		return errors.New("seata: TCC requires a struct or a non-nil pointer to a struct")
	}
	// A separate SDK context keeps the branch metadata out of sibling calls.
	result, err := proxy.Prepare(bind(ctx, tm.GetXID(ctx)), params)
	_, err = actions[name].vote("prepare", result == true, err)
	return err
}
