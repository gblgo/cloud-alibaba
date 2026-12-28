// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package seata binds the Apache Seata Go SDK to GBL Boot and HTTP clients.
// The Seata server coordinates transactions. The SDK manages branch resources,
// global locks, undo logs and the second phase of MySQL AT transactions.
package seata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gblgo/contrib/database"
	"github.com/gblgo/gbl/boot"
	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/gblgo/gbl/requestscope"
	"github.com/go-sql-driver/mysql"
	"seata.apache.org/seata-go/v2/pkg/constant"
	"seata.apache.org/seata-go/v2/pkg/tm"
)

// Header is the Seata SDK's HTTP header for the global transaction identifier.
const Header = constant.XidKey

var (
	ErrUnavailable  = errors.New("seata: component is not running")
	ErrMissingXId   = errors.New("seata: a global transaction is required")
	ErrNoDataSource = errors.New("seata: enable the mysql datasource or configure mysql-dsn for AT branches")
	ErrOutcome      = errors.New("seata: transaction outcome not confirmed")
	active          atomic.Pointer[service]
)

type options struct {
	Config       string
	Timeout      time.Duration
	MySQLDSN     string `yaml:"mysql-dsn"`
	Participants []string
	AcceptXId    bool `yaml:"accept-xid"`
	shared       bool
}

type service struct {
	opts options
	db   *sql.DB
}

func init() { boot.Register("cloud.seata", configure) }

func configure(cfg boot.Config) (boot.Component, error) {
	if err := mysql.SetLogger(sdklog.Logger("mysql")); err != nil {
		return boot.Component{}, err
	}
	o := options{Timeout: 30 * time.Second}
	if err := cfg.Bind("", &o); err != nil {
		return boot.Component{}, err
	}
	if err := cfg.Bind("datasource.enabled", &o.shared); err != nil {
		return boot.Component{}, err
	}
	return component(o)
}

func component(o options) (boot.Component, error) {
	if o.shared && o.MySQLDSN != "" {
		return boot.Component{}, errors.New("seata: use only gbl.datasource.dsn for the shared AT pool, remove cloud.seata.mysql-dsn")
	}
	if strings.TrimSpace(o.Config) == "" || o.Timeout < time.Second || o.Timeout > time.Duration(1<<31-1)*time.Millisecond {
		return boot.Component{}, errors.New("seata: config and a timeout of 1s to 2147483647ms are required")
	}
	for _, name := range o.Participants {
		if strings.TrimSpace(name) == "" {
			return boot.Component{}, errors.New("seata: empty participant service name")
		}
	}
	s := &service{opts: o}
	return boot.Component{
		RequestContext: true,
		HTTP:           s.propagate,
		Start:          s.start,
		Check: func(ctx context.Context) error {
			if active.Load() != s {
				return ErrUnavailable
			}
			if s.db != nil {
				return s.db.PingContext(ctx)
			}
			return ctx.Err()
		},
		Close: func(context.Context) error {
			active.CompareAndSwap(s, nil)
			if s.db != nil {
				return s.db.Close()
			}
			return nil
		},
	}, nil
}

func (s *service) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if info, err := os.Stat(s.opts.Config); err != nil {
		return err
	} else if !info.Mode().IsRegular() || info.Size() == 0 {
		return errors.New("seata: expected a nonempty SDK config file")
	}
	if err := initSDK(s.opts.Config); err != nil {
		return err
	}
	if s.opts.MySQLDSN != "" {
		db, err := openAT(s.opts.MySQLDSN)
		if err != nil {
			return fmt.Errorf("seata: open MySQL AT driver: %w", err)
		}
		s.db = db
		if err = db.PingContext(ctx); err != nil {
			return fmt.Errorf("seata: MySQL ping: %w", err)
		}
	}
	if !active.CompareAndSwap(nil, s) {
		return errors.New("seata: already active")
	}
	return nil
}

// Only explicitly trusted participant services should accept inbound XIDs.
// The public entry point ignores inbound transaction identifiers by default.
func (s *service) propagate(x *boot.HTTP) func() {
	if x.Client {
		if slices.Contains(s.opts.Participants, x.Service) {
			if id := tm.GetXID(x.Context); id != "" {
				x.Header.Set(Header, id)
			}
		}
	} else if s.opts.AcceptXId {
		if ids := x.Header.Values(Header); len(ids) == 1 && len(ids[0]) > 0 && len(ids[0]) <= 128 && !strings.ContainsAny(ids[0], " \t\r\n,") {
			x.Context = bind(x.Context, ids[0])
		}
	}
	return nil
}

func bind(ctx context.Context, id string) context.Context {
	ctx = tm.InitSeataContext(ctx)
	tm.SetXID(ctx, id)
	return ctx
}

// XId returns the current Seata transaction identifier, or "" outside a transaction.
func XId() string { return tm.GetXID(requestscope.Context()) }

// Global starts or joins a Seata REQUIRED transaction on the current request.
// Return all business and downstream failures to the SDK to request rollback.
func Global(name string, fn func() error) error {
	return global(name, 0, fn)
}

// GlobalTransactional is the annotation boundary. Preserve the original
// panic (including GBL aborts) after the SDK has handled rollback. Global
// retains its callback API's existing panic-to-error behavior.
func GlobalTransactional(name string, timeout time.Duration, fn func() error) error {
	if fn == nil {
		return errors.New("seata: callback required")
	}
	var failure any
	err := global(name, timeout, func() (result error) {
		defer func() {
			if v := recover(); v != nil {
				failure = v
				result = errors.New("seata: business callback panicked")
			}
		}()
		return fn()
	})
	if failure != nil {
		panic(failure)
	}
	return err
}

func global(name string, timeout time.Duration, fn func() error) error {
	s := active.Load()
	if s == nil {
		return ErrUnavailable
	}
	if strings.TrimSpace(name) == "" || fn == nil {
		return errors.New("seata: name and callback required")
	}
	if timeout == 0 {
		timeout = s.opts.Timeout
	}
	if timeout < time.Second || timeout > time.Duration(1<<31-1)*time.Millisecond {
		return errors.New("seata: timeout must be between 1s and 2147483647ms")
	}
	ctx := requestscope.Context()
	if ctx.Value(database.LocalTxKey{}) != nil && !tm.IsGlobalTx(ctx) {
		return errors.New("seata: start @GlobalTransactional before @Transactional")
	}
	return withGlobal(ctx, name, timeout, fn)
}

// DB exposes the SDK's shared MySQL AT driver. Leave closing it to Boot.
func DB() (*sql.DB, error) {
	s := active.Load()
	if s == nil {
		return nil, ErrUnavailable
	}
	if s.opts.shared {
		return database.DB()
	}
	if s.db == nil {
		return nil, ErrNoDataSource
	}
	return s.db, nil
}

// Branch commits one local AT transaction. Seata Server decides the global
// outcome. A missing XID must never fall through to a standalone local commit.
func Branch(fn func(*sql.Tx) error) error {
	ctx := requestscope.Context()
	if !tm.IsGlobalTx(ctx) {
		return ErrMissingXId
	}
	if ctx.Value(database.LocalTxKey{}) != nil {
		return errors.New("seata: cannot open a second AT branch inside a local transaction")
	}
	db, err := DB()
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return tx.Commit()
}
