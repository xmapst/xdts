package engine

import (
	"context"
	"testing"
	"time"
)

func TestTransactionBurstReservesBeforeWrites(t *testing.T) {
	e := &Engine{limits: &limits{}, transactionWriteBurst: true}
	ctx, err := e.reserveTransactionWrites(context.Background(), 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for range 3 {
		if err := e.limits.write(ctx, 2); err != nil {
			t.Fatal(err)
		}
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatal("reserved writes waited inside transaction")
	}
	if e.limits.writes.next.Before(start.Add(time.Second)) {
		t.Fatal("burst failed to reserve future capacity")
	}
}

func TestStrictWritesDoNotBorrowBurstCapacity(t *testing.T) {
	e := &Engine{limits: &limits{}}
	ctx, err := e.reserveTransactionWrites(context.Background(), 5, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.limits.write(ctx, 5); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := e.limits.write(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 150*time.Millisecond {
		t.Fatal("strict QPS was bypassed")
	}
}

func TestBurstReservationCancellation(t *testing.T) {
	e := &Engine{limits: &limits{}, transactionWriteBurst: true}
	if _, err := e.reserveTransactionWrites(context.Background(), 1, 3); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := e.reserveTransactionWrites(ctx, 1, 3); err == nil {
		t.Fatal("reservation ignored cancellation")
	}
}
