// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/gblgo/contrib/database"
	drivers "seata.apache.org/seata-go/v2/pkg/datasource/sql"
)

// Keep dialect selection in GORM and driver selection in the official SDK.
// TCC and Saga own their local writes and must never open an AT pool implicitly.
func sqlDriver(mode, driver string) (string, error) {
	switch strings.ToLower(mode) {
	case "at":
		switch driver {
		case "mysql":
			return drivers.SeataATMySQLDriver, nil
		case "pgx":
			return drivers.SeataATPostgresDriver, nil
		}
	case "xa":
		switch driver {
		case "mysql":
			return drivers.SeataXAMySQLDriver, nil
		case "pgx":
			return drivers.SeataXAPostgresDriver, nil
		}
	case "tcc", "saga":
		return driver, nil
	default:
		return "", errors.New("seata: mode must be at, xa, tcc or saga")
	}
	return "", fmt.Errorf("seata: %s requires a mysql or pgx datasource", mode)
}

func (o options) sqlMode() bool { return o.Mode == "at" || o.Mode == "xa" }

func (o options) hasResources() bool {
	return o.shared && o.sqlMode() || o.MySQLDSN != "" || o.PostgresDSN != "" || len(actions) > 0 || o.Mode == "saga"
}

func (o options) validateMode() error {
	if !o.sqlMode() && o.Mode != "tcc" && o.Mode != "saga" {
		return errors.New("seata: mode must be at, xa, tcc or saga")
	}
	if o.MySQLDSN != "" || o.PostgresDSN != "" {
		if !o.sqlMode() || o.shared || o.MySQLDSN != "" && o.PostgresDSN != "" {
			return errors.New("seata: use one standalone DSN only for AT/XA without gbl.datasource")
		}
	}
	if o.Mode == "saga" {
		if len(o.SagaResources) == 0 {
			return errors.New("seata: saga-resources must list state machine JSON files")
		}
		for _, resource := range o.SagaResources {
			if strings.TrimSpace(resource) == "" {
				return errors.New("seata: empty Saga resource path")
			}
		}
		if o.AcceptXId || len(actions) != 0 {
			return errors.New("seata: Saga workflows cannot accept inbound XIDs or TCC actions")
		}
	} else if len(o.SagaResources) != 0 || o.SagaConfig != "" || len(sagaServices) != 0 {
		return errors.New("seata: Saga definitions and services require saga mode")
	}
	return nil
}

// Standalone pools are owned here. Shared pools are opened and closed by Boot.
func (s *service) openStandalone(ctx context.Context) error {
	dialect, dsn := "mysql", s.opts.MySQLDSN
	if s.opts.PostgresDSN != "" {
		dialect, dsn = "pgx", s.opts.PostgresDSN
	}
	if dsn == "" {
		return nil
	}
	driver, err := sqlDriver(s.opts.Mode, dialect)
	if err != nil {
		return err
	}
	s.db, err = sql.Open(driver, dsn)
	if err == nil && s.opts.Mode == "xa" {
		database.ConfigureSeataXAPool(s.db)
	}
	if err != nil || s.db.PingContext(ctx) != nil {
		return fmt.Errorf("seata: cannot open %s pool, check credentials and connectivity", driver)
	}
	return nil
}
