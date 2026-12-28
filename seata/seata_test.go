// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package seata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gblgo/contrib/database"
	"github.com/gblgo/gbl/boot"
	"github.com/gblgo/gbl/requestscope"
	"seata.apache.org/seata-go/v2/pkg/protocol/message"
	"seata.apache.org/seata-go/v2/pkg/tm"
)

func TestComponentValidationAndShutdown(t *testing.T) {
	for _, o := range []options{{Timeout: time.Second}, {Config: "x"}, {Config: "x", Timeout: time.Second, Participants: []string{" "}}, {Config: "x", Timeout: time.Second, shared: true, MySQLDSN: "other"}} {
		if _, err := component(o); err == nil {
			t.Fatalf("accepted invalid options: %+v", o)
		}
	}
	c, err := component(options{Config: filepath.Join(t.TempDir(), "missing.yaml"), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !c.RequestContext || c.Start(t.Context()) == nil || initialized.Load() {
		t.Fatal("bad config reached SDK")
	}
	if err = c.Check(t.Context()); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err = c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = Global("test", func() error { t.Fatal("unexpected invocation"); return nil }); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if _, err = DB(); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err = Branch(func(*sql.Tx) error { t.Fatal("unscoped branch executed"); return nil }); !errors.Is(err, ErrMissingXId) {
		t.Fatal(err)
	}
}

func TestHTTPPropagation(t *testing.T) {
	s := service{opts: options{Participants: []string{"stock"}}}
	x := &boot.HTTP{Context: t.Context(), Header: make(http.Header)}
	x.Header.Set(Header, "untrusted")
	s.propagate(x)
	if tm.GetXID(x.Context) != "" {
		t.Fatal("public request accepted an external XID")
	}
	s.opts.AcceptXId = true
	for _, bad := range [][]string{{"a", "b"}, {"a,b"}, {"bad xid"}, {""}} {
		x.Header[http.CanonicalHeaderKey(Header)] = bad
		s.propagate(x)
		if tm.GetXID(x.Context) != "" {
			t.Error("accepted invalid XID", bad)
		}
	}
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			id := fmt.Sprintf("127.0.0.1:8091:%d", i)
			in := &boot.HTTP{Header: make(http.Header), Context: t.Context()}
			in.Header.Set(Header, id)
			s.propagate(in)
			requestscope.Snapshot{}.RunRequest(func() context.Context { return in.Context }, func() {
				if XId() != id {
					t.Error("missing inbound XID")
				}
				for _, name := range []string{"stock", "other"} {
					out := &boot.HTTP{Client: true, Service: name, Context: requestscope.Context(), Header: make(http.Header)}
					s.propagate(out)
					got := out.Header.Get(Header)
					if (name == "stock" && got != id) || (name == "other" && got != "") {
						t.Errorf("%s: %q", name, got)
					}
				}
			})
			if XId() != "" {
				t.Error("transaction leaked")
			}
		})
	}
	wg.Wait()
}

// Only the SDK transport is stubbed. Exercise the real tm.WithGlobalTx API.
type testTransport struct {
	tm.GlobalTransactionManager
	begin, commit, rollback int
	status                  message.GlobalStatus
	timeout                 time.Duration
}

func (m *testTransport) Begin(ctx context.Context, timeout time.Duration) error {
	m.begin++
	m.timeout = timeout
	tm.SetXID(ctx, "127.0.0.1:8091:42")
	return nil
}
func (m *testTransport) Commit(ctx context.Context, tx *tm.GlobalTransaction) error {
	m.commit++
	tx.TxStatus = m.status
	return nil
}
func (m *testTransport) Rollback(ctx context.Context, tx *tm.GlobalTransaction) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	m.rollback++
	tx.TxStatus = message.GlobalStatusRollbacked
	return nil
}

var transport testTransport

func TestSDKScopes(t *testing.T) {
	transport = testTransport{status: message.GlobalStatusCommitted}
	tm.SetGlobalTransactionManager(&transport)
	active.Store(&service{opts: options{Timeout: 15 * time.Second}})
	defer active.Store(nil)
	if _, err := DB(); !errors.Is(err, ErrNoDataSource) {
		t.Fatal(err)
	}
	err := Global("outer", func() error {
		id := XId()
		if id == "" {
			t.Fatal("expected transaction")
		}
		return Global("inner", func() error {
			if XId() != id {
				t.Fatal("nested scope changed the XID")
			}
			return nil
		})
	})
	if err != nil || transport.begin != 1 || transport.commit != 1 || XId() != "" {
		t.Fatalf("nested transaction: %v, %+v", err, transport)
	}
	failure := errors.New("business error")
	if err = Global("fail", func() error { return failure }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err = Global("panic", func() error { panic(failure) }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	requestscope.Snapshot{}.RunRequest(func() context.Context { return ctx }, func() {
		err = Global("disconnected", func() error { cancel(); return nil })
		if !errors.Is(err, context.Canceled) || XId() != "" {
			t.Fatal("lost cancellation or leaked XID", err)
		}
	})
	if transport.rollback != 3 || transport.commit != 1 {
		t.Fatalf("%+v", transport)
	}
	func() {
		signal := &struct{ reason string }{"abort"}
		defer func() {
			if v := recover(); v != signal || XId() != "" || transport.rollback != 4 || transport.timeout != 2*time.Second {
				t.Fatalf("lost panic, timeout or rollback: %v, %+v", v, transport)
			}
		}()
		_ = GlobalTransactional("annotated", 2*time.Second, func() error { panic(signal) })
	}()
	for _, timeout := range []time.Duration{-1, time.Millisecond, 30 * 24 * time.Hour} {
		if GlobalTransactional("invalid", timeout, func() error { t.Fatal("invalid timeout reached callback"); return nil }) == nil {
			t.Fatal("accepted invalid timeout", timeout)
		}
	}
	local := context.WithValue(t.Context(), database.LocalTxKey{}, struct{}{})
	requestscope.Snapshot{}.RunRequest(func() context.Context { return local }, func() {
		if GlobalTransactional("local-first", 0, func() error { t.Fatal("started a global transaction inside a local transaction"); return nil }) == nil {
			t.Fatal("accepted local-first nesting")
		}
	})
	transport.status = message.GlobalStatusRollbacked
	if err = Global("timeout", func() error { return nil }); !errors.Is(err, ErrOutcome) {
		t.Fatal("reported a rollback as committed", err)
	}
}
