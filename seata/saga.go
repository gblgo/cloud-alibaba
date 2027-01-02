// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"

	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/gblgo/gbl/requestscope"
	sagarm "seata.apache.org/seata-go/v2/pkg/saga/rm"
	"seata.apache.org/seata-go/v2/pkg/saga/runtime"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/config"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/core"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/invoker"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
)

// SagaInstance exposes the native instance, including its compensation status.
type SagaInstance = statelang.StateMachineInstance

var sagaServices = map[string]any{}

type sagaRuntime struct {
	engine     *core.ProcessCtrlStateMachineEngine
	persistent bool
}

// RegisterSagaService binds a Go receiver to ServiceType "local" in trusted
// Seata state machine definitions. Register services before Boot starts.
func RegisterSagaService(name string, receiver any) {
	if initialized.Load() || strings.TrimSpace(name) == "" || !reflect.Indirect(reflect.ValueOf(receiver)).IsValid() || sagaServices[name] != nil {
		panic("seata: invalid, duplicate or late Saga service")
	}
	sagaServices[name] = receiver
}

func (s *service) startSaga() error {
	if s.opts.Mode != "saga" {
		return nil
	}
	// WithConfigPath only logs decoding errors. Fail startup instead of
	// silently falling back to an in-memory store on a bad configuration.
	var loadErr error
	cfg, err := config.NewDefaultStateMachineConfig(func(c *config.DefaultStateMachineConfig) {
		if s.opts.SagaConfig != "" {
			loadErr = c.LoadConfig(s.opts.SagaConfig)
		}
	}, config.WithStateMachineResources(s.opts.SagaResources))
	if loadErr != nil {
		return errors.New("seata: cannot load saga-config")
	}
	if err != nil {
		return errors.New("seata: cannot initialize Saga, check the SDK store and state machine definitions")
	}
	if err := s.configureReports(cfg); err != nil {
		return err
	}
	local, err := cfg.GetServiceInvoker("local")
	if err != nil {
		return err
	}
	services, ok := local.(*invoker.LocalServiceInvoker)
	if !ok {
		return errors.New("seata: local Saga invoker unavailable")
	}
	for name, receiver := range sagaServices {
		services.RegisterService(name, receiver)
	}
	s.engine = &core.ProcessCtrlStateMachineEngine{StateMachineConfig: cfg}
	runtime.SetEngine(s.engine)
	sagarm.SetStateMachineEngine(s.engine)
	sdklog.Logger("seata").Infof("Started Saga with %d local service(s)", len(sagaServices))
	return nil
}

func (s *service) closeSaga() {
	if s.engine != nil {
		runtime.SetEngine(nil)
	}
}

type sagaOperation func(context.Context, *core.ProcessCtrlStateMachineEngine) (SagaInstance, error)

// StartSaga runs a synchronous workflow. An empty tenant selects the SDK
// default. The caller supplies the business key and checks the returned error.
func StartSaga(name, tenant, businessKey string, params map[string]any) (SagaInstance, error) {
	if strings.TrimSpace(businessKey) == "" {
		return nil, errors.New("seata: Saga business key required")
	}
	return runSaga("start", name, func(ctx context.Context, e *core.ProcessCtrlStateMachineEngine) (SagaInstance, error) {
		cfg := e.GetStateMachineConfig()
		if tenant == "" {
			tenant = cfg.GetDefaultTenantId()
		}
		// Validate persistence before the first task can make a business change.
		if _, noop := cfg.StateLogStore().(*config.NoopStateLogStore); !noop {
			def, err := cfg.StateMachineRepository().GetLastVersionStateMachine(name, tenant)
			if err != nil {
				return nil, err
			}
			if def == nil || !def.IsPersist() {
				return nil, errors.New("seata: persistent Saga requires a definition with Persist set to true")
			}
		}
		// The SDK inserts the business key and removes parent metadata in place.
		return e.StartWithBusinessKey(ctx, name, tenant, businessKey, maps.Clone(params))
	})
}

// CompensateSaga asks the native engine to compensate a persisted instance.
func CompensateSaga(instanceId string, params map[string]any) (SagaInstance, error) {
	return runSaga("compensate", instanceId, func(ctx context.Context, e *core.ProcessCtrlStateMachineEngine) (SagaInstance, error) {
		return e.Compensate(ctx, instanceId, params)
	})
}

// ForwardSaga resumes an eligible persisted instance through the native engine.
func ForwardSaga(instanceId string, params map[string]any) (SagaInstance, error) {
	return runSaga("forward", instanceId, func(ctx context.Context, e *core.ProcessCtrlStateMachineEngine) (SagaInstance, error) {
		return e.Forward(ctx, instanceId, params)
	})
}

func runSaga(op, key string, run sagaOperation) (SagaInstance, error) {
	s := active.Load()
	if s == nil || s.engine == nil || (op == "start" && !s.readyForWork()) {
		return nil, ErrUnavailable
	}
	if strings.TrimSpace(key) == "" {
		return nil, errors.New("seata: missing Saga definition or instance identifier")
	}
	ctx, cancel := context.WithTimeout(requestscope.Context(), s.opts.Timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The SDK logs report failures and can still return a successful instance.
	var report reportState
	if s.persistent {
		ctx = context.WithValue(ctx, reportKey{}, &report)
	}
	instance, err := run(ctx, s.engine)
	if s.persistent && instance != nil && !report.acknowledged.Load() && (op == "start" || report.attempted.Load()) {
		err = errors.Join(ErrOutcome, err)
	}
	if err == nil && instance == nil {
		err = ErrOutcome
	}
	if err == nil {
		status := instance.Status()
		if op == "compensate" {
			status = instance.CompensationStatus()
		}
		if status != statelang.SU || (op != "compensate" && instance.CompensationStatus() != "") {
			err = fmt.Errorf("seata: Saga %s returned status %s, compensation %s", op, instance.Status(), instance.CompensationStatus())
		}
	}
	if instance != nil {
		sdklog.Logger("seata").Infof("Saga %s instance=%s status=%s compensation=%s", op, instance.ID(), instance.Status(), instance.CompensationStatus())
	}
	if err != nil {
		sdklog.Logger("seata").Warnf("Saga %s did not complete successfully", op)
	}
	return instance, err
}
