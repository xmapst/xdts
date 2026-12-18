package database

import (
	"context"
	"time"
)

// BudgetStats is a process-wide observation. Wait counters cover only time
// queued for a slot, never network establishment, authentication or queries.
type BudgetStats struct {
	Limit, Used                          int
	Waiting                              int64
	Waits, WaitNanos, Timeouts, Canceled uint64
}

func SQLBudgetStats() BudgetStats {
	b, _ := processBudget()
	if b == nil {
		return BudgetStats{}
	}
	return BudgetStats{Limit: cap(b.slots), Used: len(b.slots), Waiting: b.waiting.Load(),
		Waits: b.waits.Load(), WaitNanos: b.waitNs.Load(), Timeouts: b.timeouts.Load(), Canceled: b.canceled.Load()}
}

func (b *connectionBudget) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case b.slots <- struct{}{}:
		return nil
	default:
	}
	start := time.Now()
	b.waits.Add(1)
	b.waiting.Add(1)
	defer func() {
		b.waiting.Add(-1)
		b.waitNs.Add(uint64(time.Since(start)))
	}()
	select {
	case b.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			b.timeouts.Add(1)
		} else {
			b.canceled.Add(1)
		}
		return ctx.Err()
	}
}
