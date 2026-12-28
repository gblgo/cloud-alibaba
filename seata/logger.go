// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"fmt"
	"os"

	"github.com/gblgo/gbl/boot/sdklog"
)

// clientLogger preserves Seata control flow for panic and fatal diagnostics.
type clientLogger struct{ sdklog.Logger }

// Panic logs the message before propagating the SDK panic.
func (l clientLogger) Panic(args ...any) {
	msg := fmt.Sprint(args...)
	l.Error(msg)
	panic(msg)
}

// Panicf formats the panic message once for both logging and recovery.
func (l clientLogger) Panicf(format string, args ...any) { l.Panic(fmt.Sprintf(format, args...)) }

// Fatal preserves the SDK contract to exit after reporting a fatal error.
func (l clientLogger) Fatal(args ...any) { l.Error(args...); os.Exit(1) }

// Fatalf formats the diagnostic before terminating the process.
func (l clientLogger) Fatalf(format string, args ...any) { l.Fatal(fmt.Sprintf(format, args...)) }
