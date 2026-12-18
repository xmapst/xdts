package database

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	core "xdts.io/mysql/proto/core/v1alpha1"
)

func TestMySQLWorkerBudget(t *testing.T) {
	port := os.Getenv("XDTS_TEST_MYSQL_PORT")
	if port == "" {
		t.Skip("requires isolated MySQL")
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		t.Fatal("invalid test port")
	}
	t.Setenv("DTS_NODE_SQL_MAX_OPEN", "2")
	original := processBudget
	t.Cleanup(func() { processBudget = original })
	processBudget = sync.OnceValues(func() (*connectionBudget, error) {
		return parseBudget(os.Getenv("DTS_NODE_SQL_MAX_OPEN"))
	})
	if n, err := SQLConnectionLimit(); err != nil || n != 2 {
		t.Fatalf("startup limit: %d %v", n, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	source := &core.DataSource{Id: "source", Host: "127.0.0.1", Port: int64(p), Username: "integration", Password: os.Getenv("XDTS_TEST_MYSQL_PASSWORD")}
	worker := func() *Pool {
		pool, err := New(func(_ string, err error) error { return err })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pool.Close() })
		return pool
	}
	first, err := worker().Open(source)
	if err != nil {
		t.Fatal(err)
	}
	source.Id = "another"
	second, err := worker().Open(source)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := first.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	another, err := first.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer another.Close()
	var charset, zone string
	if err := conn.QueryRowContext(ctx, "SELECT @@character_set_connection, @@session.time_zone").Scan(&charset, &zone); err != nil || charset != "utf8mb4" || zone != "+00:00" {
		t.Fatalf("session changed: charset=%q zone=%q err=%v", charset, zone, err)
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if err := second.PingContext(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second worker should wait for capacity, got %v", err)
	}
	if s := SQLBudgetStats(); s.Used != 2 || s.Limit != 2 || s.Waiting != 0 || s.Waits != 1 || s.Timeouts != 1 || s.WaitNanos == 0 || s.Canceled != 0 {
		t.Fatalf("unexpected queue observation: %+v", s)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.PingContext(ctx); err != nil {
		t.Fatalf("idle first worker stranded capacity: %v", err)
	}
	if SQLBudgetStats().Used != 2 {
		t.Fatal("idle and active connections must share one limit")
	}
}
