// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"errors"

	"github.com/gblgo/gbl/boot/sdklog"
	"seata.apache.org/seata-go/v2/pkg/discovery"
	"seata.apache.org/seata-go/v2/pkg/protocol/branch"
	remote "seata.apache.org/seata-go/v2/pkg/remoting/config"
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

func (s *service) registeredWith(node *discovery.ServiceInstance) bool {
	current := s.registered.Load()
	return current != nil && current.Addr == node.Addr && current.Port == node.Port
}

// Seata Go v2.2.0 refreshes the transport on election but registers branch
// resources only on creation. Reuse the SDK's resource cache and RM
// API on a changed leader. The SDK serializes events for this subscription.
func (s *service) onLeaderChange(event discovery.RegistryChangeEvent) {
	if len(event.Instances) != 1 || event.Instances[0] == nil {
		s.registered.Store(nil)
		return
	}
	node := event.Instances[0]
	if s.registeredWith(node) {
		return
	}
	s.registered.Store(nil)
	for _, kind := range []branch.BranchType{branch.BranchTypeAT, branch.BranchTypeXA, branch.BranchTypeTCC, branch.BranchTypeSAGA} {
		manager := rm.GetRmCacheInstance().GetResourceManager(kind)
		ok := true
		manager.GetCachedResources().Range(func(_, value any) bool {
			resource, valid := value.(rm.Resource)
			ok = valid && rm.GetRMRemotingInstance().RegisterResource(resource) == nil
			return ok
		})
		if !ok {
			sdklog.Logger("seata").Errorf("Branch registration failed after Raft election (type=%v)", kind)
			return
		}
	}
	s.registered.Store(node)
	sdklog.Logger("seata").Info("Branch resources registered after a Raft leader change")
}
