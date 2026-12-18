package p2p

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gorm.io/gorm"

	"xdts.io/mysql/internal/credential"
	"xdts.io/mysql/internal/store"
)

func TestSharedInboxReceiptRetention(t *testing.T) {
	dsn := os.Getenv("XDTS_TEST_P2P_NODE_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires a dedicated empty MySQL test database")
	}
	ctx := t.Context()
	key, err := credential.Local(os.Getenv("XDTS_TEST_P2P_NODE_MYSQL_KEY"), filepath.Join(t.TempDir(), "key"))
	if err != nil {
		t.Fatal(err)
	}
	state, err := store.OpenNodeMySQL(ctx, dsn, "receipt-retention", key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = state.Close() })
	if err := state.Initialize(ctx, func(tx *gorm.DB) error { return tx.AutoMigrate(&inboxReceiptRow{}) }); err != nil {
		t.Fatal(err)
	}
	if err := state.Transaction(ctx, func(tx *gorm.DB) error { return tx.Create(&inboxReceiptRow{ID: "legacy"}).Error }); err != nil {
		t.Fatal(err)
	}
	box, err := openSharedInbox(state, key)
	if err != nil {
		t.Fatal(err)
	}
	var before int64
	if err := state.Transaction(ctx, func(tx *gorm.DB) error {
		now, err := databaseNow(tx)
		if err != nil {
			return err
		}
		before = now
		cutoff := now - sharedInboxReceiptAge.Milliseconds()
		rows := []sharedInboxReceiptRow{{ID: "young", AcceptedAt: cutoff + time.Minute.Milliseconds()}}
		for index := 0; index <= sweepBatch; index++ {
			rows = append(rows, sharedInboxReceiptRow{ID: fmt.Sprintf("expired-%05d", index), AcceptedAt: cutoff - 1})
		}
		return tx.CreateInBatches(rows, 256).Error
	}); err != nil {
		t.Fatal(err)
	}
	body := []byte("new data")
	id := digest(body)
	if err := box.put(ctx, testQueue, id, body); err != nil {
		t.Fatal(err)
	}
	row, found, err := box.take(ctx, testQueue, false, "fence", 0)
	if err != nil || !found {
		t.Fatalf("claim inbox row: found=%t err=%v", found, err)
	}
	if err := box.finish(ctx, row, true); err != nil {
		t.Fatal(err)
	}
	if err := box.put(ctx, testQueue, id, body); err != nil {
		t.Fatal(err)
	}
	if count, err := box.count(ctx, testQueue); err != nil || count != 0 {
		t.Fatalf("receipt did not deduplicate retry: inbox rows=%d err=%v", count, err)
	}
	var remaining []sharedInboxReceiptRow
	if err := state.WithORM(ctx, func(tx *gorm.DB) error { return tx.Find(&remaining).Error }); err != nil {
		t.Fatal(err)
	}
	stamps := map[string]int64{}
	for _, row := range remaining {
		stamps[row.ID] = row.AcceptedAt
	}
	lastExpired := stamps[fmt.Sprintf("expired-%05d", sweepBatch)]
	if len(stamps) != 4 || stamps[id] < before || stamps["legacy"] != stamps[id] || stamps["young"] == 0 || lastExpired == 0 {
		t.Fatalf("unexpected receipts after sweep: count=%d accepted=%d legacy=%d young=%d lastExpired=%d",
			len(stamps), stamps[id], stamps["legacy"], stamps["young"], lastExpired)
	}
}
