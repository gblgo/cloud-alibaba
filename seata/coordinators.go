// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"errors"
	"time"

	"github.com/gblgo/gbl/boot/sdklog"
	"seata.apache.org/seata-go/v2/pkg/discovery"
	"seata.apache.org/seata-go/v2/pkg/protocol/branch"
	"seata.apache.org/seata-go/v2/pkg/protocol/message"
	remote "seata.apache.org/seata-go/v2/pkg/remoting/config"
	"seata.apache.org/seata-go/v2/pkg/remoting/getty"
	"seata.apache.org/seata-go/v2/pkg/rm"
)

// Use the SDK's own group mapping and metadata subscription. GBL must not
// open TC connections, choose a leader or replay business operations.
func (s *service) configureRegistry(ctx context.Context) error {
	switch registry := discovery.GetRegistry().(type) {
	case *discovery.FileRegistryService:
		nodes, err := registry.Lookup(remote.GetSeataConfig().TxServiceGroup)
		if err != nil || len(nodes) == 0 {
			return errors.New("seata: check tx-service-group, vgroup-mapping and grouplist")
		}
		// In Seata Go 2.2.0 a phase-two response can leave through a different
		// static session. Do not expose an unsafe multi-TC configuration for branch participants.
		if len(nodes) > 1 && s.opts.hasResources() {
			return errors.New("seata: static multi-TC resource management is unsafe with Seata Go v2.2.0, use the native Raft registry or a single TC")
		}
		sdklog.Logger("seata").Infof("Using Seata file registry with %d coordinator(s)", len(nodes))
	case *discovery.RaftRegistryService:
		s.raft = registry
		group := remote.GetSeataConfig().TxServiceGroup
		nodes, err := registry.Lookup(group)
		if err != nil || len(nodes) != 1 || nodes[0] == nil {
			return errors.New("seata: expected a single Raft leader, check group mapping, metadata endpoints and NamingServer authentication")
		}
		s.registered.Store(nodes[0])
		if s.opts.hasResources() {
			s.subscription, err = registry.Subscribe(group, s.onLeaderChange)
			if err != nil {
				return errors.New("seata: failed to subscribe to Raft coordinator updates")
			}
		}
		sdklog.Logger("seata").Info("Using Seata Raft discovery and SDK-managed leader updates")
	}
	return ctx.Err()
}

// Check only what the registry can establish. A metadata snapshot cannot
// certify an in-flight transaction's outcome or the availability of a quorum.
func (s *service) checkRegistry(ctx context.Context) error {
	if err := ctx.Err(); err != nil || s.raft == nil {
		return err
	}
	nodes, err := s.raft.Lookup(remote.GetSeataConfig().TxServiceGroup)
	if err != nil || len(nodes) != 1 || nodes[0] == nil {
		return errors.New("seata: no unique Raft coordinator available")
	}
	if s.subscription != nil && !s.registeredWith(nodes[0]) {
		return errors.New("seata: branch resources not registered with the current coordinator")
	}
	return ctx.Err()
}

// Seata Go 2.2.0 RegisterResource logs negative acknowledgments but still
// returns nil. Use the same SDK transport and require an affirmative response.
func registerConfirmed(id string, send func(any) (any, error)) error {
	cfg := rm.GetRmConfig()
	resp, err := send(message.RegisterRMRequest{AbstractIdentifyRequest: message.AbstractIdentifyRequest{
		Version: "1.5.2", ApplicationId: cfg.ApplicationID, TransactionServiceGroup: cfg.TxServiceGroup,
	}, ResourceIds: id})
	if err != nil {
		return err
	}
	ack, ok := resp.(message.RegisterRMResponse)
	if !ok || !ack.Identified {
		return errors.New("seata: resource registration not confirmed")
	}
	return nil
}

func (s *service) registeredWith(node *discovery.ServiceInstance) bool {
	current := s.registered.Load()
	return current != nil && current.Addr == node.Addr && current.Port == node.Port
}

// A subscribed resource manager is unavailable between leader loss and
// positive registration. File mode and TM-only services have no subscription.
func (s *service) readyForWork() bool {
	return s != nil && (s.subscription == nil || s.registered.Load() != nil)
}

// Seata Go v2.2.0 refreshes the transport on election but registers branch
// resources only on creation. Reuse the SDK's resource cache and RM
// API on a changed leader. The SDK serializes events for this subscription.
func (s *service) onLeaderChange(event discovery.RegistryChangeEvent) {
	s.election.Lock()
	defer s.election.Unlock()
	if s.stopped {
		return
	}
	s.cancelRetry()
	if len(event.Instances) != 1 || event.Instances[0] == nil {
		s.registered.Store(nil)
		return
	}
	node := event.Instances[0]
	if s.registeredWith(node) {
		return
	}
	s.registered.Store(nil)
	s.registerLeader(node, registerResources, time.Second)
}

// Called under election. A rejected acknowledgment may precede a working
// transport to the new leader. Retry only resource registration, never a
// transaction. A newer election or shutdown invalidates the pending timer.
func (s *service) registerLeader(node *discovery.ServiceInstance, register func() bool, delay time.Duration) {
	if register() {
		s.registered.Store(node)
		sdklog.Logger("seata").Info("Branch resources registered after a Raft leader change")
		return
	}
	var pending *time.Timer
	pending = time.AfterFunc(delay, func() {
		s.election.Lock()
		defer s.election.Unlock()
		if s.retry != pending {
			return
		}
		s.retry = nil
		s.registerLeader(node, register, min(2*delay, 30*time.Second))
	})
	s.retry = pending
}

func (s *service) cancelRetry() {
	if s.retry != nil {
		s.retry.Stop()
		s.retry = nil
	}
}

func (s *service) stopRegistration() {
	s.election.Lock()
	defer s.election.Unlock()
	s.stopped = true
	s.cancelRetry()
}

func registerResources() (confirmed bool) {
	// SDK resource callbacks also run on the retry goroutine. An incomplete
	// cache or transport panic cannot establish readiness.
	defer func() {
		if recover() != nil {
			confirmed = false
			sdklog.Logger("seata").Errorf("Resource registration panicked after Raft election")
		}
	}()
	for _, kind := range []branch.BranchType{branch.BranchTypeAT, branch.BranchTypeXA, branch.BranchTypeTCC, branch.BranchTypeSAGA} {
		manager := rm.GetRmCacheInstance().GetResourceManager(kind)
		ok := true
		manager.GetCachedResources().Range(func(_, value any) bool {
			resource, valid := value.(rm.Resource)
			ok = valid && registerConfirmed(resource.GetResourceId(), getty.GetGettyRemotingClient().SendSyncRequest) == nil
			return ok
		})
		if !ok {
			sdklog.Logger("seata").Errorf("Branch registration failed after Raft election (type=%v)", kind)
			return false
		}
	}
	return true
}
