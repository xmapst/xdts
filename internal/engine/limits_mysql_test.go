package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	meta "xdts.io/mysql/proto/meta/v1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

// TestMySQLBurstAtomicity needs the disposable MySQL service used by sql_mysql_test.go.
func TestMySQLBurstAtomicity(t *testing.T) {
	source := mysqlTestSource(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	local, err := store.NewSQLite(filepath.Join(t.TempDir(), "receipts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	pool, err := database.New(newDatabaseOperationError, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	name := "burst_" + strings.ReplaceAll(meta.NewID(), "-", "")
	// Temporary tables live on one session; pin the pool so both transaction and
	// verification use that session without modifying persistent test data.
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "CREATE TEMPORARY TABLE xdts_test."+name+" (id INT PRIMARY KEY, n INT NOT NULL CHECK (n >= 0)) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	e := &Engine{limits: &limits{}, transactionWriteBurst: true, databases: pool, store: local, config: &runtime.PipelineConfig{
		Channel: &core.Channel{SyncMode: "FIELD"}, Pipeline: &core.Pipeline{Id: "burst", Parameters: &core.PipelineParameters{ConflictPolicy: "UPSERT", MaxWriteQps: 1000}},
	}}
	num := func(n int64) *value.SQLValue {
		return &value.SQLValue{Value: &value.SQLValue_SignedValue{SignedValue: n}}
	}
	row := func(id, n int64) *data.RowEvent {
		return &data.RowEvent{Schema: "xdts_test", Table: name, Kind: "insert", Keys: []string{"id"}, After: map[string]*value.SQLValue{"id": num(id), "n": num(n)}}
	}
	if err := e.loadTarget(ctx, source, "failed", []*data.RowEvent{row(1, 1), row(2, -1)}); err == nil {
		t.Fatal("expected constraint failure")
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM xdts_test."+name).Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial commit: count=%d err=%v", count, err)
	}
	if err := e.loadTarget(ctx, source, "succeeded", []*data.RowEvent{row(1, 1), row(2, 2)}); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM xdts_test."+name).Scan(&count); err != nil || count != 2 {
		t.Fatalf("committed count=%d err=%v", count, err)
	}
}
