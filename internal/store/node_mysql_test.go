package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gorm.io/gorm"
	"xdts.io/mysql/internal/credential"
)

func TestSharedNodeStorageTakeover(t *testing.T) {
	dsn := os.Getenv("XDTS_TEST_NODE_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires a dedicated empty MySQL test database")
	}
	key, err := credential.Local(os.Getenv("XDTS_TEST_NODE_MYSQL_KEY"), filepath.Join(t.TempDir(), "key"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	primary, err := OpenNodeMySQL(ctx, dsn, "logical", key)
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Close()
	active, err := primary.Runtime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := active.Save("pipeline/confirmed", uint64(42)); err != nil {
		t.Fatal(err)
	}
	if err := active.AppendPending(ctx, "pipeline/scan", 1, []byte("original transaction"), 64); err != nil {
		t.Fatal(err)
	}
	var connection uint64
	if err := primary.conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connection); err != nil {
		t.Fatal(err)
	}
	var initializeConnection uint64
	if err := primary.Initialize(ctx, func(db *gorm.DB) error {
		var slept int
		return db.Raw("SELECT CONNECTION_ID(), SLEEP(4)").Row().Scan(&initializeConnection, &slept)
	}); err != nil || initializeConnection != connection {
		t.Fatalf("schema writes are not pinned to the owner connection: got %d want %d, err=%v", initializeConnection, connection, err)
	}
	if _, err := primary.conn.ExecContext(ctx, "SET SESSION wait_timeout=2"); err != nil {
		t.Fatal(err)
	}
	type activation struct {
		node *NodeMySQL
		err  error
	}
	promoted := make(chan activation, 1)
	go func() {
		backup, err := OpenNodeMySQL(ctx, dsn, "logical", key)
		promoted <- activation{backup, err}
	}()
	select {
	case result := <-promoted:
		if result.node != nil {
			_ = result.node.Close()
		}
		t.Fatalf("standby started before the primary lost authority: %v", result.err)
	case <-time.After(3 * time.Second):
	}
	entered := make(chan struct{})
	uncommitted := make(chan error, 1)
	go func() {
		uncommitted <- primary.Transaction(ctx, func(tx *gorm.DB) error {
			if err := writeSnapshot(tx, "pipeline/uncommitted", key.Seal("runtime/data/pipeline/uncommitted", []byte(`99`))); err != nil {
				return err
			}
			close(entered)
			<-tx.Statement.Context.Done()
			return tx.Statement.Context.Err()
		})
	}()
	select {
	case <-entered:
	case err := <-uncommitted:
		t.Fatalf("could not hold the original transaction: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := primary.shared.db.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", connection)); err != nil {
		t.Fatal(err)
	}
	var backup *NodeMySQL
	select {
	case result := <-promoted:
		if result.err != nil {
			t.Fatal(result.err)
		}
		backup = result.node
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer backup.Close()
	if err := <-uncommitted; !errors.Is(err, context.Canceled) {
		t.Fatalf("original in-flight write continued after losing ownership: %v", err)
	}
	if err := active.Save("pipeline/confirmed", uint64(99)); !errors.Is(err, errNodeOwnershipLost) {
		t.Fatalf("old primary can still save state: %v", err)
	}
	if err := active.Barrier(ctx); !errors.Is(err, errNodeOwnershipLost) {
		t.Fatalf("old primary can still publish a durability guarantee: %v", err)
	}
	restored, err := backup.Runtime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var checkpoint uint64
	if found, err := restored.Load("pipeline/confirmed", &checkpoint); err != nil || !found || checkpoint != 42 {
		t.Fatalf("durable checkpoint: found=%t checkpoint=%d err=%v", found, checkpoint, err)
	}
	if found, err := restored.Load("pipeline/uncommitted", &checkpoint); err != nil || found {
		t.Fatalf("uncommitted state survived takeover: found=%t err=%v", found, err)
	}
	if body, err := restored.ReadPending(ctx, "pipeline/scan", 1); err != nil || string(body) != "original transaction" {
		t.Fatalf("pending transaction did not survive: %q, %v", body, err)
	}
}
