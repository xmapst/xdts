package engine

import (
	"reflect"
	"testing"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/engine/sqlvalue"
	core "xdts.io/mysql/proto/core/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestMySQLSparseVerification(t *testing.T) {
	source := mysqlTestSource(t)
	pool, err := database.New(newDatabaseOperationError, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const query = "SELECT CAST(n AS CHAR) AS id, REPEAT('a', 4096) AS body FROM (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) t ORDER BY n"
	shape := verifyShape{columns: []string{"id", "body"}, families: []string{runtime.VerifyFamilyText, runtime.VerifyFamilyText}, keys: []int{0}}
	meta := tableMetadata{definition: sqlvalue.NewTable(map[string]string{"id": "varchar", "body": "varchar"})}
	src := &verifySourceTable{candidate: &verifyCandidate{pair: &runtime.PairConfig{Pair: &core.DataMediaPair{Id: "orders"}}}, meta: meta, query: query, sourceColumns: shape.columns, shape: shape}
	dst := &verifyTargetTable{meta: meta, query: query, stored: shape.columns, shape: shape}
	e := &Engine{}
	var all []verifyImage
	if err := e.digestSourceTable(ctx, conn, src, 4, nil, func(row verifyImage) { all = append(all, row) }); err != nil || len(all) != 4 {
		t.Fatalf("initial scan: %v %v", all, err)
	}
	asked := &runtime.VerifyUnit{Buckets: 64, Different: []uint32{uint32(all[0].bucket & 63)}}
	budget := 4
	lines, buckets, err := e.collectSourceLines(ctx, conn, []*verifySourceTable{src}, asked, &budget)
	if err != nil || len(lines) == 0 || len(lines) >= 4 || budget != 4-len(lines) || !reflect.DeepEqual(buckets, asked.Different) {
		t.Fatalf("detail scan: rows=%v budget=%d buckets=%v err=%v", lines, budget, buckets, err)
	}
	var target []*runtime.VerifyRow
	filter := detailBuckets(asked.Buckets, asked.Different)
	if err := e.digestTargetTable(ctx, conn, dst, 4, filter, func(row verifyImage) {
		target = append(target, &runtime.VerifyRow{Key: row.key, KeyHash: row.keyHash, RowHash: row.rowHash})
	}); err != nil {
		t.Fatal(err)
	}
	if len(target) != len(lines) || target[0].RowHash != all[0].rowHash || !reflect.DeepEqual(target[0].Key, []string{"1"}) {
		t.Fatalf("target=%v source=%v", target, lines)
	}
	if result := classifyVerifyRows(lines, target, 4); result.changed+result.sourceOnly+result.targetOnly != 0 {
		t.Fatalf("false differences: %+v", result)
	}
	if err := e.digestTargetTable(ctx, conn, dst, 3, detailBuckets(64, nil), func(verifyImage) { t.Fatal("unexpected match") }); err == nil {
		t.Fatal("filter bypassed row limit")
	}
}
