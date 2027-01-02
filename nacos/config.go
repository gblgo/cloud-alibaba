// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/gbl/boot"
	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/nacos_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/common/http_agent"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type connection struct {
	servers []constant.ServerConfig
	client  constant.ClientConfig
}

func connectionSettings(cfg boot.Config) (connection, error) {
	c := connection{client: constant.ClientConfig{
		TimeoutMs: 5000, NotLoadCacheAtStart: true, UpdateCacheWhenEmpty: true,
		DisableUseSnapShot: true, LogLevel: "warn",
	}}
	var address string
	var addresses []string
	for _, field := range []struct {
		key string
		dst any
	}{
		{"server-addr", &address}, {"server-addrs", &addresses}, {"namespace", &c.client.NamespaceId},
		{"username", &c.client.Username}, {"password", &c.client.Password},
	} {
		if err := cfg.Bind("cloud.nacos."+field.key, field.dst); err != nil {
			return connection{}, err
		}
	}
	if address != "" {
		if addresses != nil {
			return connection{}, errors.New("nacos: use either server-addr or server-addrs")
		}
		addresses = []string{address}
	}
	if len(addresses) == 0 {
		return connection{}, errors.New("nacos: server-addr or a nonempty server-addrs list is required")
	}
	// Both clients must receive the same complete seed list. Each server has
	// its own gRPC port derived from its HTTP port.
	seen := make(map[string]bool)
	for i, addr := range addresses {
		host, port, err := net.SplitHostPort(addr)
		p, parseErr := strconv.ParseUint(port, 10, 16)
		item := metadata.Instance{Name: "nacos", Address: host, Port: int(p)}
		if err != nil || parseErr != nil || p+constant.RpcPortOffset > 65535 || item.Validate() != nil {
			return connection{}, fmt.Errorf("nacos: server %d requires host:port with a valid gRPC port (port + 1000)", i+1)
		}
		key := net.JoinHostPort(strings.ToLower(host), strconv.FormatUint(p, 10))
		if seen[key] {
			return connection{}, fmt.Errorf("nacos: duplicate server at position %d", i+1)
		}
		seen[key] = true
		c.servers = append(c.servers, constant.ServerConfig{IpAddr: host, Port: p, GrpcPort: p + constant.RpcPortOffset})
	}
	return c, nil
}

func (c connection) base() (*nacos_client.NacosClient, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	installLogger()
	c.client.CacheDir = filepath.Join(dir, "gbl", "nacos", "cache")
	base := &nacos_client.NacosClient{}
	if err := base.SetClientConfig(c.client); err != nil {
		return nil, err
	}
	if err := base.SetServerConfig(c.servers); err != nil {
		return nil, err
	}
	if err := base.SetHttpAgent(&http_agent.HttpAgent{TlsConfig: c.client.TLSCfg}); err != nil {
		return nil, err
	}
	sdklog.Logger("nacos").Infof("Configured %d Nacos server(s)", len(c.servers))
	return base, nil
}

type configSDK interface {
	GetConfig(vo.ConfigParam) (string, error)
	ListenConfig(vo.ConfigParam) error
	CancelListenConfig(vo.ConfigParam) error
	CloseClient()
}

type source struct {
	calls   sdkCalls
	sdk     configSDK
	param   vo.ConfigParam
	updates chan struct{}
}

func openConfig(ctx context.Context, cfg boot.Config) (boot.Source, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := connectionSettings(cfg)
	if err != nil {
		return nil, err
	}
	opts := struct {
		DataId string `yaml:"data-id"`
		Group  string
	}{Group: constant.DEFAULT_GROUP}
	if err := cfg.Bind("", &opts); err != nil {
		return nil, err
	}
	for _, key := range []string{opts.DataId, opts.Group} {
		if strings.TrimSpace(key) == "" || strings.ContainsAny(key, "/\\\n\r") || key == "." || key == ".." {
			return nil, errors.New("gbl.cloud.nacos.config requires a valid data-id and group")
		}
	}
	base, err := conn.base()
	if err != nil {
		return nil, err
	}
	sdk, err := config_client.NewConfigClient(base)
	if err != nil {
		return nil, err
	}
	return listen(sdk, vo.ConfigParam{DataId: opts.DataId, Group: opts.Group})
}

// Subscribe first so no update is lost between the initial fetch and setup.
// Notifications only invalidate the snapshot. Re-read the latest full YAML
// on one Boot goroutine, even if callbacks arrive out of order.
func listen(sdk configSDK, param vo.ConfigParam) (*source, error) {
	s := &source{sdk: sdk, updates: make(chan struct{}, 1)}
	param.OnChange = func(_, _, _, _ string) {
		select {
		case s.updates <- struct{}{}:
		default:
		}
	}
	s.param = param
	if err := sdk.ListenConfig(param); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

// Changes coalesces notifications while Boot is already fetching a snapshot.
func (s *source) Changes() <-chan struct{} { return s.updates }

// Load rejects empty documents so a deletion cannot silently reset live settings.
func (s *source) Load(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := sdkCall(ctx, &s.calls, func() (string, error) {
		return s.sdk.GetConfig(vo.ConfigParam{DataId: s.param.DataId, Group: s.param.Group})
	})
	if err != nil {
		return nil, fmt.Errorf("nacos: fetch %s in %s: %w", s.param.DataId, s.param.Group, err)
	}
	if strings.TrimSpace(data) == "" {
		return nil, fmt.Errorf("nacos: missing or empty %s in %s", s.param.DataId, s.param.Group)
	}
	return []byte(data), ctx.Err()
}

// Close releases the SDK client even if removing the listener fails.
func (s *source) Close() error {
	defer s.calls.finish(s.sdk.CloseClient)
	return s.sdk.CancelListenConfig(s.param)
}
