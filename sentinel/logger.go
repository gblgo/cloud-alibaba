// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package sentinel

import "github.com/gblgo/gbl"

// clientLogger forwards Sentinel diagnostics while leaving level filtering to the application.
type clientLogger struct{}

// DebugEnabled allows the logger to decide whether to emit debug records.
func (clientLogger) DebugEnabled() bool { return true }

// InfoEnabled keeps information events available across log level changes.
func (clientLogger) InfoEnabled() bool { return true }

// WarnEnabled defers warning filtering to the selected logger.
func (clientLogger) WarnEnabled() bool { return true }

// ErrorEnabled allows errors to reach the selected logger.
func (clientLogger) ErrorEnabled() bool { return true }

// Debug carries the SDK level alongside the structured fields.
func (clientLogger) Debug(msg string, kv ...any) {
	gbl.Info(msg, append([]any{"component", "sentinel", "sdkLevel", "debug"}, kv...)...)
}

// Info skips the full SDK configuration when Sentinel reports startup settings.
func (clientLogger) Info(msg string, kv ...any) {
	if len(kv) > 0 && kv[0] == "globalConfig" {
		kv = nil
	}
	gbl.Info(msg, append([]any{"component", "sentinel"}, kv...)...)
}

// Warn preserves warning fields and identify Sentinel as their source.
func (clientLogger) Warn(msg string, kv ...any) {
	gbl.Warn(msg, append([]any{"component", "sentinel"}, kv...)...)
}

// Error attaches the original error alongside Sentinel diagnostic fields.
func (clientLogger) Error(err error, msg string, kv ...any) {
	gbl.Error(msg, append([]any{"component", "sentinel", "error", err}, kv...)...)
}
