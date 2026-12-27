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
	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/nacos_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/common/http_agent"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type connection struct {
	address string
	server  constant.ServerConfig
	client  constant.ClientConfig
}

func connectionSettings(cfg boot.Config) (connection, error) {
	c := connection{client: constant.ClientConfig{
		TimeoutMs: 5000, NotLoadCacheAtStart: true, UpdateCacheWhenEmpty: true,
		DisableUseSnapShot: true, LogLevel: "warn",
	}}
	for _, field := range []struct {
		key string
		dst *string
	}{
		{"server-addr", &c.address}, {"namespace", &c.client.NamespaceId},
		{"username", &c.client.Username}, {"password", &c.client.Password},
	} {
		if err := cfg.Bind("cloud.nacos."+field.key, field.dst); err != nil {
			return connection{}, err
		}
	}
	host, port, err := net.SplitHostPort(c.address)
	p, parseErr := strconv.ParseUint(port, 10, 16)
	if err != nil || parseErr != nil || p == 0 || p+constant.RpcPortOffset > 65535 {
		return connection{}, errors.New("gbl.cloud.nacos.server-addr requires host:port with a valid gRPC port (port + 1000)")
	}
	if err := (metadata.Instance{Name: "nacos", Address: host, Port: int(p)}).Validate(); err != nil {
		return connection{}, fmt.Errorf("gbl.cloud.nacos.server-addr: %w", err)
	}
	c.server = constant.ServerConfig{IpAddr: host, Port: p, GrpcPort: p + constant.RpcPortOffset}
	return c, nil
}

func (c connection) base() (*nacos_client.NacosClient, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	c.client.LogDir = filepath.Join(dir, "gbl", "nacos", "logs")
	c.client.CacheDir = filepath.Join(dir, "gbl", "nacos", "cache")
	base := &nacos_client.NacosClient{}
	if err := base.SetClientConfig(c.client); err != nil {
		return nil, err
	}
	if err := base.SetServerConfig([]constant.ServerConfig{c.server}); err != nil {
		return nil, err
	}
	if err := base.SetHttpAgent(&http_agent.HttpAgent{TlsConfig: c.client.TLSCfg}); err != nil {
		return nil, err
	}
	return base, nil
}

type configSDK interface {
	GetConfig(vo.ConfigParam) (string, error)
	ListenConfig(vo.ConfigParam) error
	CancelListenConfig(vo.ConfigParam) error
	CloseClient()
}

type source struct {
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
		DataID string `yaml:"data-id"`
		Group  string
	}{Group: constant.DEFAULT_GROUP}
	if err := cfg.Bind("", &opts); err != nil {
		return nil, err
	}
	for _, key := range []string{opts.DataID, opts.Group} {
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
	return listen(sdk, vo.ConfigParam{DataId: opts.DataID, Group: opts.Group})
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
	data, err := s.sdk.GetConfig(vo.ConfigParam{DataId: s.param.DataId, Group: s.param.Group})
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
	defer s.sdk.CloseClient()
	return s.sdk.CancelListenConfig(s.param)
}
