// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package nacos

import (
	"strings"
	"sync"

	"github.com/gblgo/gbl/boot/sdklog"
	"github.com/nacos-group/nacos-sdk-go/v2/common/logger"
)

// Both clients share one SDK hook. The configuration client can start
// while the application logger is still buffering its startup messages.
var installLogger = sync.OnceFunc(func() {
	logger.SetLogger(clientLogger{sdklog.Logger("nacos")})
})

// clientLogger keeps both Nacos clients on the same application logger.
type clientLogger struct{ sdklog.Logger }

// Close leaves ownership of the shared logger with GBL when a client disconnects.
func (clientLogger) Close() error { return nil }

// Infof omits remote YAML contents from configuration notifications.
func (l clientLogger) Infof(format string, v ...any) {
	if strings.Contains(format, "[data-received]") {
		l.Info("configuration received")
		return
	}
	l.Logger.Infof(format, v...)
}

// Debugf excludes KMS setup messages that contain client credentials.
func (l clientLogger) Debugf(format string, v ...any) {
	if !strings.Contains(format, "clientKeyContent") {
		l.Logger.Debugf(format, v...)
	}
}
