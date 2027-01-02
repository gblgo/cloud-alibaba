// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package nacos registers Nacos naming with GBL Boot. Import it for its
// side effects and enable gbl.cloud.nacos.discovery in application.yaml.
package nacos

import (
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/gblgo/cloud/client"
	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/gbl/boot"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
)

func init() {
	boot.RegisterSource("cloud.nacos.config", openConfig)
	client.RegisterPicker("cloud.nacos.discovery", configure)
}

type options struct {
	Group    string
	Cluster  string
	Register bool
	IP       string
	Weight   float64
	Scheme   string
	Metadata map[string]string
}

func configure(cfg boot.Config) (client.OpenPicker, boot.Component, error) {
	var name, cert string
	conn, err := connectionSettings(cfg)
	if err != nil {
		return nil, boot.Component{}, err
	}
	opts := options{Register: true, Group: constant.DEFAULT_GROUP, Cluster: "DEFAULT", Weight: 1}
	for _, field := range []struct {
		key string
		dst any
	}{
		{"", &opts}, {"application.name", &name}, {"server.cert-file", &cert},
	} {
		if err := cfg.Bind(field.key, field.dst); err != nil {
			return nil, boot.Component{}, err
		}
	}
	if strings.TrimSpace(opts.Group) == "" || strings.Contains(opts.Group, "@@") {
		return nil, boot.Component{}, errors.New("invalid Nacos group")
	}
	inferScheme := opts.Scheme == ""
	if inferScheme {
		opts.Scheme = "http"
		if cert != "" {
			opts.Scheme = "https"
		}
	}
	if opts.Register {
		if strings.TrimSpace(name) == "" {
			return nil, boot.Component{}, errors.New("gbl.application.name is required for Nacos registration")
		}
		if err := validateName(name); err != nil {
			return nil, boot.Component{}, err
		}
		if opts.IP != "" {
			ip, err := netip.ParseAddr(opts.IP)
			if err != nil || ip.IsUnspecified() || ip.Zone() != "" {
				return nil, boot.Component{}, errors.New("gbl.cloud.nacos.discovery.ip must be a specific IP address")
			}
		}
		if math.IsInf(opts.Weight, 0) || math.IsNaN(opts.Weight) || opts.Weight <= 0 || (opts.Scheme != "http" && opts.Scheme != "https") || strings.TrimSpace(opts.Cluster) == "" {
			return nil, boot.Component{}, errors.New("nacos: registration requires a positive weight, http or https scheme and cluster")
		}
	}
	a := &adapter{group: opts.Group, cluster: opts.Cluster}
	c := a.component(conn.servers, name, opts, inferScheme)
	c.Start = func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		base, err := conn.base()
		if err != nil {
			return err
		}
		sdk, err := naming_client.NewNamingClient(base)
		if err != nil {
			return err
		}
		a.sdk = sdk
		a.monitor()
		return ctx.Err()
	}
	return a.open, c, nil
}

// localIP asks the OS which interface reaches a seed without sending packets.
// An unresolvable first seed must not prevent registration via a later one.
func localIP(ctx context.Context, servers []constant.ServerConfig) (string, error) {
	d := net.Dialer{Timeout: 3 * time.Second}
	for _, server := range servers {
		addr := net.JoinHostPort(server.IpAddr, strconv.FormatUint(server.Port, 10))
		conn, err := d.DialContext(ctx, "udp", addr)
		if err == nil {
			ip := conn.LocalAddr().(*net.UDPAddr).IP.String()
			_ = conn.Close()
			return ip, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
	}
	return "", errors.New("nacos: cannot select a local interface, set gbl.cloud.nacos.discovery.ip")
}

func (a *adapter) component(servers []constant.ServerConfig, name string, opts options, inferScheme bool) boot.Component {
	var published *metadata.Instance
	c := boot.Component{
		Check: a.checkHealth,
		Close: func(context.Context) error {
			if a.stopMonitor != nil {
				a.stopMonitor()
			}
			if a.sdk != nil {
				a.calls.finish(a.sdk.CloseClient)
			}
			return nil
		},
	}
	if !opts.Register {
		return c
	}
	c.Ready = func(ctx context.Context, addr net.Addr) error {
		tcp, ok := addr.(*net.TCPAddr)
		if !ok {
			return errors.New("nacos: registration needs a TCP listener")
		}
		ip := opts.IP
		if ip == "" {
			ip = tcp.IP.String()
			if len(tcp.IP) == 0 || tcp.IP.IsUnspecified() {
				var err error
				ip, err = localIP(ctx, servers)
				if err != nil {
					return err
				}
			}
		}
		scheme := opts.Scheme
		if srv, _ := ctx.Value(http.ServerContextKey).(*http.Server); inferScheme && srv != nil {
			scheme = "http"
			if srv.TLSConfig != nil && len(srv.TLSConfig.Certificates) > 0 {
				scheme = "https"
			}
		}
		item := metadata.Instance{Name: name, Address: ip, Port: tcp.Port, Weight: opts.Weight, Scheme: scheme, Metadata: opts.Metadata}
		// A failed RPC can have registered the endpoint before losing its reply.
		published = &item
		return a.Register(ctx, item)
	}
	c.Stopping = func(ctx context.Context) error {
		if published == nil {
			return nil
		}
		item := *published
		published = nil
		return a.Deregister(ctx, item)
	}
	return c
}
