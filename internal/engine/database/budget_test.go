package database

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	core "xdts.io/mysql/proto/core/v1alpha1"
)

func TestSQLBudgetConfig(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		limit     int
		invalid   bool
	}{
		{"unset", "", 0, false},
		{"disabled", "0", 0, false},
		{"too small", "1", 0, true},
		{"minimum", "2", 2, false},
		{"maximum", "65535", 65535, false},
		{"overflow", "65536", 0, true},
		{"negative", "-1", 0, true},
		{"suffix", "10s", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := parseBudget(tc.raw)
			if (err != nil) != tc.invalid || (b == nil) != (tc.limit == 0) || b != nil && cap(b.slots) != tc.limit {
				t.Fatalf("budget=%v err=%v", b, err)
			}
		})
	}
}

func TestSQLBudgetSlotLifecycle(t *testing.T) {
	b, err := parseBudget("2")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := b.dial(ctx, "tcp", "invalid-address"); err == nil || len(b.slots) != 0 {
		t.Fatal("failed dial retained capacity")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	addr := listener.Addr().String()
	conn, err := b.dial(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	second, err := b.dial(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := b.dial(canceled, "tcp", addr); !errors.Is(err, context.Canceled) || len(b.slots) != 2 {
		t.Fatalf("waiting cancellation changed capacity: %v", err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(b.slots) != 1 {
		t.Fatal("concurrent closes must return exactly one slot")
	}
}

func TestSourceSessionsLeaveCapacity(t *testing.T) {
	b, err := parseBudget("2")
	if err != nil {
		t.Fatal(err)
	}
	first, second := &Pool{budget: b}, &Pool{budget: b}
	source := &core.DataSource{Properties: map[string]string{"timeout": "20ms"}}
	release, err := first.ReserveSourceSession(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.ReserveSourceSession(t.Context(), source); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second persistent source session should wait, got %v", err)
	}
	for range 2 {
		if err := b.acquire(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		<-b.slots
	}
	release()
	release, err = second.ReserveSourceSession(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	release()
}
