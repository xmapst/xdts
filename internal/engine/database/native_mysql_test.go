package database

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	core "xdts.io/mysql/proto/core/v1alpha1"
)

func TestMySQLNativeWorkerBudget(t *testing.T) {
	port := os.Getenv("XDTS_TEST_MYSQL_PORT")
	if port == "" {
		t.Skip("requires isolated MySQL")
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		t.Fatal("invalid test port")
	}
	budget, err := parseBudget("2")
	if err != nil {
		t.Fatal(err)
	}
	worker := func() *Pool {
		pool, err := New(func(_ string, err error) error { return err })
		if err != nil {
			t.Fatal(err)
		}
		pool.budget = budget
		t.Cleanup(func() { pool.Close() })
		return pool
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	source := &core.DataSource{Id: "source", Host: "127.0.0.1", Port: int64(p), Username: "integration", Password: os.Getenv("XDTS_TEST_MYSQL_PASSWORD")}
	native := worker()
	pooled, err := worker().Open(source)
	if err != nil {
		t.Fatal(err)
	}
	pooled.SetMaxIdleConns(0)
	conn, err := pooled.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	held, err := pooled.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	cfg, err := NewConfig(source)
	if err != nil {
		t.Fatal(err)
	}
	options := func(c *client.Conn) error {
		c.ReadTimeout, c.WriteTimeout = cfg.ReadTimeout, cfg.WriteTimeout
		return nil
	}
	waiting := func(short context.Context) {
		t.Helper()
		leaked, err := native.ConnectNative(short, cfg, options)
		if leaked != nil {
			leaked.Close()
		}
		if !errors.Is(err, context.DeadlineExceeded) || len(budget.slots) != cap(budget.slots) {
			t.Fatalf("native session did not wait for the pooled connections: %v", err)
		}
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	waiting(short)
	stop()
	cfg.Timeout = 100 * time.Millisecond
	waiting(ctx)
	cfg.Timeout = time.Second
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	rejected := &Config{Config: cfg.Clone()}
	rejected.Passwd += "-invalid"
	if conn, err := native.ConnectNative(ctx, rejected, options); err == nil {
		conn.Close()
		t.Fatal("native session accepted invalid credentials")
	}
	if len(budget.slots) != 1 {
		t.Fatal("native authentication failure retained its slot")
	}
	direct, err := native.ConnectNative(ctx, cfg, options)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	short, stop = context.WithTimeout(ctx, 100*time.Millisecond)
	err = pooled.PingContext(short)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) || len(budget.slots) != cap(budget.slots) {
		t.Fatalf("pooled session did not wait for the native connection: %v", err)
	}
	if err := direct.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pooled.PingContext(ctx); err != nil {
		t.Fatalf("closed native session retained its slot: %v", err)
	}
}
