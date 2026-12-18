package engine

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"xdts.io/mysql/internal/engine/sqlvalue"
	data "xdts.io/mysql/proto/data/v1alpha1"
	meta "xdts.io/mysql/proto/meta/v1"
)

// pace schedules whole transactions on a serial loader.
type pace struct{ next time.Time }
type limits struct {
	rows, writes pace
}

func (p *pace) wait(ctx context.Context, rate int64, count int) error {
	if rate <= 0 || count <= 0 {
		return nil
	}
	if delay := time.Until(p.next); delay > 0 && !waitFor(ctx, delay) {
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.next = time.Now().Add(time.Duration(count) * time.Second / time.Duration(rate))
	return nil
}

// WithTransactionWriteBurst allows a source transaction to spend its reserved
// write budget together. The default strict QPS pacing remains unchanged.
func WithTransactionWriteBurst() Option {
	return func(options *engineOptions) { options.transactionWriteBurst = true }
}

type writeReservationKey struct{}
type writeReservation struct{ remaining int }

func (e *Engine) reserveTransactionWrites(ctx context.Context, rate int64, rows int) (context.Context, error) {
	if !e.transactionWriteBurst || e.limits == nil || rate <= 0 || rows <= 0 {
		return ctx, nil
	}
	if rows > int(^uint(0)>>1)/2 {
		return ctx, errors.New("transaction write reservation overflow")
	}
	// A row can require a second write for an insert or conflict resolution.
	// Unused slots are intentionally not refunded.
	count := rows * 2
	if err := e.limits.writes.wait(ctx, rate, count); err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, writeReservationKey{}, &writeReservation{remaining: count}), nil
}

func (l *limits) write(ctx context.Context, rate int64) error {
	if reservation, ok := ctx.Value(writeReservationKey{}).(*writeReservation); ok && reservation.remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		reservation.remaining--
		return nil
	}
	return l.writes.wait(ctx, rate, 1)
}

func (e *Engine) beforeWrite(ctx context.Context) error {
	if e.limits == nil {
		return nil
	}
	return e.limits.write(ctx, e.config.Pipeline.Parameters.MaxWriteQps)
}

func (e *Engine) observeCommit(events []*data.RowEvent) {
	now := time.Now()
	for _, r := range events {
		if r.CommittedAt == nil || !r.CommittedAt.IsValid() {
			continue
		}
		e.applyDelay = max(e.applyDelay, now.Sub(meta.Time(r.CommittedAt)).Milliseconds())
		e.hasApply = true
	}
}

func (e *Engine) checkKeyless(event *data.RowEvent) error {
	if len(event.Keys) != 0 {
		return nil
	}
	if !e.config.Pipeline.Parameters.FullColumnMatch {
		return errors.New("NO_PRIMARY_KEY: enable full column matching explicitly")
	}
	if len(event.Columns) == 0 {
		return errors.New("NO_PRIMARY_KEY: missing column metadata")
	}
	for _, name := range event.Columns {
		if _, ok := event.Before[name]; event.Kind != "insert" && !ok {
			return errors.New("NO_PRIMARY_KEY: incomplete before image")
		}
		if _, ok := event.After[name]; event.Kind != "delete" && !ok {
			return errors.New("NO_PRIMARY_KEY: incomplete after image")
		}
	}
	if !e.keylessWarned {
		slog.Warn("full column match may scan the table and cannot distinguish duplicate rows", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("error_code", "NO_PRIMARY_KEY"))
		e.keylessWarned = true
	}
	return nil
}

// PositionGap counts intervals only when the source contains the full
// committed set, including tagged GTIDs. Never infer a gap from file offsets.
func PositionGap(head, committed string) (int64, bool) {
	if head == "" || committed == "" {
		return 0, false
	}
	a, err := mysql.ParseMysqlGTIDSet(head)
	if err != nil {
		return 0, false
	}
	b, err := mysql.ParseMysqlGTIDSet(committed)
	if err != nil || !a.Contain(b) {
		return 0, false
	}
	count := func(set mysql.GTIDSet) (int64, bool) {
		var total int64
		for _, tags := range *set.(*mysql.MysqlGTIDSet) {
			for _, spans := range tags {
				for _, span := range spans {
					if span.Start < 1 || span.Stop <= span.Start || math.MaxInt64-total < span.Stop-span.Start {
						return 0, false
					}
					total += span.Stop - span.Start
				}
			}
		}
		return total, true
	}
	x, ok := count(a)
	y, valid := count(b)
	if !ok || !valid || x < y {
		return 0, false
	}
	return x - y, true
}

func matchAll[V any](columns []string, values map[string]V, kinds map[string]string) (string, []any, error) {
	if len(columns) == 0 || len(values) != len(columns) {
		return "", nil, errors.New("NO_PRIMARY_KEY: full row required")
	}
	terms := make([]string, 0, len(columns))
	args := make([]any, 0, len(columns))
	seen := map[string]bool{}
	for _, name := range columns {
		col, err := sqlvalue.QuoteColumn(name)
		v, ok := values[name]
		if err != nil || !ok || seen[name] {
			return "", nil, errors.New("NO_PRIMARY_KEY: invalid full row")
		}
		seen[name] = true
		arg, err := (sqlvalue.Codec{}).Normalize(v, kinds[name])
		if err != nil {
			return "", nil, err
		}
		terms = append(terms, col+" <=> ?")
		args = append(args, arg)
	}
	return strings.Join(terms, " AND "), args, nil
}
