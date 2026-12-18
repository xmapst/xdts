package engine

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"xdts.io/mysql/internal/engine/database"
	meta "xdts.io/mysql/proto/meta/v1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func verifyRangeMySQLConnection(t *testing.T) *sql.Conn {
	t.Helper()
	source := mysqlTestSource(t)
	pool, err := database.New(newDatabaseOperationError, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

const verifyRangeSchema = "xdts_test"

func verifyRangeMySQLTable(t *testing.T, conn *sql.Conn, columns string) (string, string, tableMetadata) {
	t.Helper()
	table := "verify_range_" + strings.ReplaceAll(meta.NewID(), "-", "")
	qualified, err := qualifiedTableName(verifyRangeSchema, table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = conn.ExecContext(t.Context(), "CREATE TABLE "+qualified+" ("+columns+") ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(ctx, "DROP TABLE "+qualified); err != nil {
			t.Error(err)
		}
	})
	definition, err := readTableDefinition(t.Context(), conn, verifyRangeSchema, table)
	if err != nil {
		t.Fatal(err)
	}
	return table, qualified, definition
}

func TestMySQLVerifyRangeMatchesFullAndRowCap(t *testing.T) {
	conn := verifyRangeMySQLConnection(t)
	table, qualified, definition := verifyRangeMySQLTable(t, conn, "id BIGINT PRIMARY KEY, body LONGBLOB")
	ctx := t.Context()
	for i := 0; i < 256; i++ {
		if _, err := conn.ExecContext(ctx, "INSERT INTO "+qualified+" VALUES (?,?)", i, strings.Repeat("x", 4096)); err != nil {
			t.Fatal(err)
		}
	}
	shape := verifyShape{columns: []string{"id", "body"}, families: []string{runtime.VerifyFamilyNumber, runtime.VerifyFamilyBinary}, keys: []int{0}}
	query := "SELECT id, body FROM " + qualified
	filter := detailBuckets(1024, []uint32{1, 2, 3})
	full := map[string]bool{}
	expected := map[string]bool{}
	keyHasher := newVerifyHasher(verifyShape{columns: []string{"id"}, families: []string{runtime.VerifyFamilyNumber}, keys: []int{0}})
	if err := readVerifyTable(ctx, conn, query, 256, func(_ []string, raw []any) error {
		id := fmt.Sprint(raw[0])
		full[id] = true
		key := &value.SQLValue{Value: &value.SQLValue_DecimalValue{DecimalValue: id}}
		if _, ok := keyHasher.selectedImage([]*value.SQLValue{key}, false, filter); ok {
			expected[id] = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	picked := map[string]bool{}
	if err := digestVerifyRange(ctx, conn, verifyRangeSchema, table, "id", query, definition, shape, 256, filter, func(_ []string, raw []any) error {
		picked[fmt.Sprint(raw[0])] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(expected, picked) || len(picked) >= len(full) {
		t.Fatalf("selected keys = %v, want %v (of %d)", picked, expected, len(full))
	}
	if err := digestVerifyRange(ctx, conn, verifyRangeSchema, table, "id", query, definition, shape, 255, filter, func(_ []string, _ []any) error { return nil }); err == nil {
		t.Fatal("row cap bypassed")
	}
}

func TestMySQLRangePagesAndTransfer(t *testing.T) {
	conn := verifyRangeMySQLConnection(t)
	table, qualified, definition := verifyRangeMySQLTable(t, conn, "id BIGINT UNSIGNED PRIMARY KEY, body LONGBLOB")
	ctx := t.Context()
	if _, err := conn.ExecContext(ctx, "INSERT INTO "+qualified+" WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM seq WHERE n<99) SELECT 18446744073709541616 + a.n*100 + b.n, REPEAT('x',2048) FROM seq a CROSS JOIN seq b"); err != nil {
		t.Fatal(err)
	}
	bytesSent := func() uint64 {
		var name string
		var n uint64
		if err := conn.QueryRowContext(ctx, "SHOW SESSION STATUS LIKE 'Bytes_sent'").Scan(&name, &n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	shape := verifyShape{columns: []string{"id", "body"}, families: []string{runtime.VerifyFamilyNumber, runtime.VerifyFamilyBinary}, keys: []int{0}}
	query := "SELECT id, body FROM " + qualified
	filter := detailBuckets(16, []uint32{0})
	var expected, picked []string
	before := bytesSent()
	if err := readVerifyTable(ctx, conn, query+" ORDER BY id", 10000, func(_ []string, raw []any) error {
		var id string
		switch v := raw[0].(type) {
		case []byte:
			id = string(v)
		default:
			id = fmt.Sprint(v)
		}
		if filter.includes(int(hashPrefix([]byte("n"+id)) % 1024)) {
			expected = append(expected, id)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	middle := bytesSent()
	if err := digestVerifyRange(ctx, conn, verifyRangeSchema, table, "id", query, definition, shape, 10000, filter, func(_ []string, raw []any) error {
		if v, ok := raw[0].([]byte); ok {
			picked = append(picked, string(v))
		} else {
			picked = append(picked, fmt.Sprint(raw[0]))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	after := bytesSent()
	t.Logf("10000 rows x 2048 B: full=%d B, sparse=%d B, matches=%d", middle-before, after-middle, len(picked))
	if len(expected) < 256 || !reflect.DeepEqual(expected, picked) || after-middle >= (middle-before)/2 {
		t.Fatalf("transfer or keys differ: %d vs %d", len(expected), len(picked))
	}
	if err := digestVerifyRange(ctx, conn, verifyRangeSchema, table, "id", query, definition, shape, 8192, filter, func([]string, []any) error { return nil }); err == nil {
		t.Fatal("page boundary bypassed cap")
	}
}

func TestMySQLVerifyRangeRejectsDefinitionChanges(t *testing.T) {
	for _, tc := range []struct{ name, alteration string }{
		{"primary key", "DROP PRIMARY KEY"},
		{"storage engine", "ENGINE=MyISAM"},
		{"column type", "MODIFY COLUMN body VARBINARY(8)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := verifyRangeMySQLConnection(t)
			table, qualified, definition := verifyRangeMySQLTable(t, conn, "id BIGINT PRIMARY KEY, body LONGBLOB")
			ctx := t.Context()
			shape := verifyShape{columns: []string{"id", "body"}, families: []string{runtime.VerifyFamilyNumber, runtime.VerifyFamilyBinary}, keys: []int{0}}
			filter := detailBuckets(16, []uint32{0})
			if eligible, err := verifyRangeEligible(ctx, conn, verifyRangeSchema, table, "id", definition, shape, shape.columns, filter, false); err != nil || !eligible {
				t.Fatalf("table was not eligible before alteration: %v", err)
			}
			if _, err := conn.ExecContext(ctx, "ALTER TABLE "+qualified+" "+tc.alteration); err != nil {
				t.Fatal(err)
			}
			query := "SELECT id, body FROM " + qualified
			err := digestVerifyRange(ctx, conn, verifyRangeSchema, table, "id", query, definition, shape, 10000, filter, func([]string, []any) error {
				t.Fatal("verification produced rows after a table definition change")
				return nil
			})
			if problem := verifyProblemOf(err); problem == nil || problem.status != runtime.VerifyIncomplete {
				t.Fatalf("expected incomplete verification: %v", err)
			}
		})
	}
}
