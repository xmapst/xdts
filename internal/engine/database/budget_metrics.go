package database

import (
	"context"
	"time"
)

// BudgetStats observes the node's datasource connection limit and usage.
// Wait counters cover time queued for a slot before connecting.
type BudgetStats struct {
	Limit, Used                          int
	Waiting                              int64
	Waits, WaitNanos, Timeouts, Canceled uint64
}

// Stats reports current usage and cumulative waits for this budget.
func (b *Budget) Stats() BudgetStats {
	if b == nil {
		return BudgetStats{}
	}
	return BudgetStats{Limit: cap(b.slots), Used: len(b.slots), Waiting: b.waiting.Load(),
		Waits: b.waits.Load(), WaitNanos: b.waitNs.Load(), Timeouts: b.timeouts.Load(), Canceled: b.canceled.Load()}
}

func (b *Budget) acquire(ctx context.Context) error {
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
