package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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

func mysqlTestSource(t *testing.T) *core.DataSource {
	t.Helper()
	port := os.Getenv("XDTS_TEST_MYSQL_PORT")
	if port == "" {
		t.Skip("set XDTS_TEST_MYSQL_PORT to the isolated MySQL service port")
	}
	p, err := strconv.ParseInt(port, 10, 32)
	if err != nil || p < 1 || p > 65535 {
		t.Fatal("invalid port")
	}
	return &core.DataSource{Id: "target", Host: "127.0.0.1", Port: p, Username: "integration", Password: os.Getenv("XDTS_TEST_MYSQL_PASSWORD")}
}

// TestMySQLMixedCommit runs only against a disposable loopback MySQL service.
func TestMySQLMixedCommit(t *testing.T) {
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
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(ctx, "CREATE TEMPORARY TABLE xdts_test.orders (id INT PRIMARY KEY, n INT NOT NULL CHECK (n >= 0)) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	e := &Engine{databases: pool, store: local, config: &runtime.PipelineConfig{Channel: &core.Channel{SyncMode: "FIELD"}, Pipeline: &core.Pipeline{Id: "orders", Parameters: &core.PipelineParameters{ConflictPolicy: "UPSERT", LoadBatchSize: 10}}}}
	num := func(n int64) *value.SQLValue {
		return &value.SQLValue{Value: &value.SQLValue_SignedValue{SignedValue: n}}
	}
	row := func(kind string, id, n int64) *data.RowEvent {
		return &data.RowEvent{Schema: "xdts_test", Table: "orders", Kind: kind, Keys: []string{"id"}, Before: map[string]*value.SQLValue{"id": num(id)}, After: map[string]*value.SQLValue{"id": num(id), "n": num(n)}}
	}
	batch := []*data.RowEvent{row("insert", 1, 1), row("insert", 2, 2), row("update", 1, 10), row("insert", 3, 3), row("insert", 4, 4), row("update", 2, -1)}
	check := func(count, sum int) {
		t.Helper()
		var got, total int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(n),0) FROM xdts_test.orders").Scan(&got, &total); err != nil || got != count || total != sum {
			t.Fatalf("rows=%d sum=%d err=%v", got, total, err)
		}
	}
	if err := e.loadTarget(ctx, source, "mixed", batch); err == nil {
		t.Fatal("expected CHECK constraint failure")
	}
	check(0, 0)
	batch[5] = row("update", 2, 20)
	for i := range 2 {
		if err := e.loadTarget(ctx, source, "mixed", batch); err != nil {
			t.Fatal(fmt.Errorf("attempt %d: %w", i, err))
		}
		check(4, 37)
	}
}

func TestMySQLRepairDeleteCollation(t *testing.T) {
	source := mysqlTestSource(t)
	target := source.DeepCopy()
	source.Id = meta.NewID()
	target.Id = meta.NewID()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	local, err := store.NewSQLite(filepath.Join(t.TempDir(), "receipts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()

	const schema = "xdts_test"
	suffix := strings.ReplaceAll(meta.NewID(), "-", "")
	textSource, textTarget := "text_source_"+suffix, "text_target_"+suffix
	numberSource, numberTarget := "number_source_"+suffix, "number_target_"+suffix
	cfg := &runtime.PipelineConfig{
		Channel:  &core.Channel{SyncMode: "FIELD"},
		Pipeline: &core.Pipeline{Id: meta.NewID(), Parameters: &core.PipelineParameters{ConflictPolicy: "UPSERT"}},
	}
	for _, tables := range [][2]string{{textSource, textTarget}, {numberSource, numberTarget}} {
		cfg.Pairs = append(cfg.Pairs, &runtime.PairConfig{
			Source: source, Target: target,
			Pair: &core.DataMediaPair{
				Id:          meta.NewID(),
				SourceTable: &core.TableConfig{Schema: schema, Name: tables[0]},
				TargetTable: &core.TableConfig{Schema: schema, Name: tables[1]},
			},
		})
	}
	eng, err := New(cfg, WithStore(local))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	db, err := eng.databases.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range []struct{ name, columns, rows string }{
		{textSource, "tenant INT, id VARCHAR(24) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, n INT NOT NULL, PRIMARY KEY (tenant,id)", "(1,'orderA',10),(2,'café',20),(3,'CAFE',99)"},
		{textTarget, "tenant INT, id VARCHAR(24) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci, n INT NOT NULL, PRIMARY KEY (tenant,id)", "(1,'ORDERA',0),(2,'CAFE',0),(2,'extra',0),(3,'CAFE',99)"},
		{numberSource, "id INT PRIMARY KEY, n INT NOT NULL", "(1,10)"},
		{numberTarget, "id INT PRIMARY KEY, n INT NOT NULL", "(1,10),(2,99)"},
	} {
		name := schema + "." + table.name
		if _, err := db.ExecContext(ctx, "CREATE TABLE "+name+" ("+table.columns+") ENGINE=InnoDB"); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := db.Exec("DROP TABLE " + name); err != nil {
				t.Error(err)
			}
		}()
		if _, err := db.ExecContext(ctx, "INSERT INTO "+name+" VALUES "+table.rows); err != nil {
			t.Fatal(err)
		}
	}
	apply := func(batch *data.DataBatch) error {
		_, err := eng.Process(ctx, batch)
		return err
	}
	check := func(query, want string) {
		t.Helper()
		var got string
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Fatalf("query returned %q, want %q: %v", got, want, err)
		}
	}
	copyKeys := KeyRequest{Schema: schema, Table: textSource, Columns: []string{"tenant", "id"}, Keys: [][]string{{"1", "orderA"}, {"2", "café"}}}
	if _, err := eng.SyncKeys(ctx, meta.NewID(), copyKeys, apply); err != nil {
		t.Fatal(err)
	}

	deleteText := KeyRequest{
		Schema: schema, Table: textSource, Columns: []string{"tenant", "id"},
		Keys: [][]string{{"1", "ORDERA"}, {"2", "CAFE"}}, Delete: true, RepairDelete: true,
	}
	if _, err := eng.SyncKeys(ctx, meta.NewID(), deleteText, func(*data.DataBatch) error {
		t.Error("guarded text-key delete emitted a batch")
		return nil
	}); err == nil {
		t.Fatal("guarded text-key delete succeeded")
	}
	textRows := "SELECT GROUP_CONCAT(CONCAT(tenant,':',id,':',n) ORDER BY tenant,id) FROM " + schema + "." + textTarget
	check(textRows, "1:orderA:10,2:café:20,2:extra:0,3:CAFE:99")

	deleteText.RepairDelete = false
	if _, err := eng.SyncKeys(ctx, meta.NewID(), deleteText, apply); err != nil {
		t.Fatal(err)
	}
	check(textRows, "2:extra:0,3:CAFE:99")

	deleteNumber := KeyRequest{
		Schema: schema, Table: numberSource, Columns: []string{"id"}, Keys: [][]string{{"2"}},
		Delete: true, RepairDelete: true,
	}
	if _, err := eng.SyncKeys(ctx, meta.NewID(), deleteNumber, apply); err != nil {
		t.Fatal(err)
	}
	check("SELECT GROUP_CONCAT(CONCAT(id,':',n) ORDER BY id) FROM "+schema+"."+numberTarget, "1:10")
}
