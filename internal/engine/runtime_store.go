package engine

import (
	"context"
	"errors"
	"log/slog"

	"time"

	"xdts.io/mysql/internal/store"
)

// Store is the node-local store for DDL journals, legacy DML execution records
// and runtime manifests. It is satisfied by store.Interface.
type Store interface {
	Load(key string, value any) (bool, error)
	Save(key string, value any) error
}

// batchReceipt records a target batch which has been committed. Skipped holds
// the indexes of rows rejected under skip_load_exception so a replay reports
// the same outcome.
type batchReceipt struct {
	Skipped []int `json:"skipped,omitempty"`
}

// batchIntent records that the transaction of a target batch has run all its statements and
// is about to commit. It is saved before the commit and replaced by the receipt after it,
// so an intent that has no receipt is a batch whose commit nobody can vouch for: it may
// have taken effect, or it may not, and the batch is loaded again with that in mind. At is
// when the commit was begun, in Unix milliseconds.
type batchIntent struct {
	At    int64           `json:"at"`
	Moves *movedRowIntent `json:"moves,omitempty"`
}

// ddlJournalRecord captures the statement, schema hashes and target server UUID before implicit commit.
type ddlJournalRecord struct {
	StatementHash string `json:"statement_hash"`
	BeforeHash    string `json:"before_hash"`
	AfterHash     string `json:"after_hash"`
	Completed     bool   `json:"completed"`
	Server        string `json:"server,omitempty"`
}

// ddlSkipRecord records a DDL which the target rejected and the pipeline skipped.
type ddlSkipRecord struct {
	StatementHash string `json:"statement_hash"`
	ReasonCode    string `json:"reason_code"`
}

var errStoreRequired = errors.New("runtime store is required for target loading")

func (e *Engine) recordKey(kind, batch string) string {
	return engineRecordKey(kind, e.config.Pipeline.Id, batch)
}

func (e *Engine) loadRecord(kind, batch string, value any) (bool, error) {
	if e.store == nil {
		return false, errStoreRequired
	}
	return e.store.Load(e.recordKey(kind, batch), value)
}

func (e *Engine) saveRecord(kind, batch string, value any) error {
	if e.store == nil {
		return errStoreRequired
	}
	if err := e.retainNamed(kind, batch); err != nil {
		return err
	}
	return e.store.Save(e.recordKey(kind, batch), value)
}

// receiptRetry shapes the attempts to save the receipt of a committed batch. The commit is
// done by then, and loading the batch again is what the receipt is there to spare: a local
// store that is busy for a moment, or whose owner holds its one connection for longer than a
// save waits, is waited for rather than the whole batch run again. The receipt is saved at most
// attempts times; the wait before the second attempt is delay, and doubles for each one after
// it up to limit. wait sleeps for a delay and reports false when ctx ended first.
type receiptRetry struct {
	attempts     int
	delay, limit time.Duration
	wait         func(ctx context.Context, delay time.Duration) bool
}

// saveIntent records that the batch is about to commit. It is called with the transaction
// of the target open and every statement of the batch run, and a batch that fails to run
// has no intent: only what has got as far as its commit leaves one.
func (e *Engine) saveIntent(batch string, moves *movedRowIntent) error {
	return e.saveRecord("intent", batch, batchIntent{At: time.Now().UnixMilli(), Moves: moves})
}

// writeReceipt saves the receipt of a committed batch and withdraws its intent in the same
// step where the store can make one: with no way to delete, the intent stays, and the
// receipt, which is looked for first, decides.
func (e *Engine) writeReceipt(batch string, receipt batchReceipt) error {
	if e.store == nil {
		return errStoreRequired
	}
	if err := e.retainNamed("receipt", batch); err != nil {
		return err
	}
	if transactor, ok := e.store.(store.Transactor); ok {
		return transactor.Apply([]store.Item{
			{Key: e.recordKey("receipt", batch), Value: receipt},
			{Key: e.recordKey("intent", batch), Delete: true},
		})
	}
	return e.store.Save(e.recordKey("receipt", batch), receipt)
}

// saveReceipt saves the receipt of a batch that the target has committed, trying again where
// it fails. The batch cannot be undone, so giving up is a last resort: it returns the
// failure when the attempts are used up or ctx has ended, and the intent saved before the
// commit is what lets the batch be loaded again without the target refusing it.
func (e *Engine) saveReceipt(ctx context.Context, batch string, receipt batchReceipt) error {
	delay := e.receiptRetry.delay
	for attempt := 1; ; attempt++ {
		err := e.writeReceipt(batch, receipt)
		if err == nil || attempt >= e.receiptRetry.attempts || ctx.Err() != nil {
			return err
		}
		slog.Warn("target receipt write failed, retrying", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", batch), slog.Int("attempt", attempt), slog.Duration("delay", delay), slog.Any("error", err))
		if !e.receiptRetry.wait(ctx, delay) {
			return err
		}
		delay = min(2*delay, e.receiptRetry.limit)
	}
}

// WithStore binds the node-local runtime store used by the load stage for batch
// receipts, row skips, DDL journals and DDL skips.
func WithStore(store Store) Option {
	return func(options *engineOptions) { options.store = store }
}

func defaultReceiptRetry() receiptRetry {
	return receiptRetry{attempts: 5, delay: 200 * time.Millisecond, limit: 2 * time.Second, wait: waitFor}
}

func waitFor(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
