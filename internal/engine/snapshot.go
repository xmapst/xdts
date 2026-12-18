package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// TestSource checks connectivity to the pipeline's source database.
func (e *Engine) TestSource(ctx context.Context) error {
	if len(e.config.Pairs) == 0 {
		return errors.New("source is unavailable")
	}
	db, err := e.databases.Open(e.config.Pairs[0].Source)
	if err != nil {
		return err
	}
	if err = db.PingContext(ctx); err != nil {
		return newDatabaseOperationError("database connection failed", err)
	}
	return nil
}

// Snapshot reads every matched table in one consistent-snapshot transaction and
// returns the GTID set executed before that transaction started. It takes no
// global read lock, so concurrent snapshots of one source do not block each
// other or its writers.
func (e *Engine) Snapshot(ctx context.Context, commandID string, emit func(*datav1alpha1.DataBatch) error) (*corev1alpha1.Position, error) {
	return e.SnapshotWithProgress(ctx, commandID, emit, nil)
}

// SnapshotWithProgress scans the same consistent transaction as Snapshot. The
// caller supplies a unique attemptID for every scan, including retries. Progress
// reports completed tables and cumulative scanned rows after each emitted batch
// and completed table; empty tables count as completed tables as well. Returning
// an error from either callback stops the scan before another batch is emitted.
func (e *Engine) SnapshotWithProgress(ctx context.Context, attemptID string, emit func(*datav1alpha1.DataBatch) error, progress func(tables, rows uint64) error) (*corev1alpha1.Position, error) {
	return e.SnapshotStream(ctx, attemptID, nil, emit, progress)
}

// SnapshotStream is SnapshotWithProgress with a started callback. started runs
// once, after the snapshot and its table locks are established and before the
// first batch is emitted, with the GTID position the snapshot corresponds to and
// the planner's estimate of the rows to scan (display only). A caller that
// publishes rows while the scan is still running persists the position there.
// Returning an error from started stops the scan.
func (e *Engine) SnapshotStream(ctx context.Context, attemptID string, started func(position *corev1alpha1.Position, estimatedRows uint64) error, emit func(*datav1alpha1.DataBatch) error, progress func(tables, rows uint64) error) (*corev1alpha1.Position, error) {
	var position = &corev1alpha1.Position{}
	if strings.EqualFold(e.config.Channel.SyncConsistency, "MEDIA") {
		return position, permanentError("consistent snapshot requires BASE or STORE consistency")
	}
	source, err := e.snapshotSource()
	if err != nil {
		return position, err
	}
	release, err := e.databases.ReserveSourceSession(ctx, source)
	if err != nil {
		return position, newDatabaseOperationError("snapshot source session unavailable", err)
	}
	defer release()
	db, err := e.databases.Open(source)
	if err != nil {
		return position, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return position, newDatabaseOperationError("snapshot connection unavailable", err)
	}
	defer conn.Close()

	if _, err = conn.ExecContext(ctx, "SET SESSION lock_wait_timeout=5"); err != nil {
		return position, newDatabaseOperationError("snapshot lock timeout setup failed", err)
	}
	// The scan is spooled to the node's durable journal while the server streams
	// rows. Concurrent scans share one writer, so a scan can stop reading for
	// longer than the server default of 60 seconds, which makes the source drop
	// the connection mid-table. This is a session setting and affects nothing else.
	if _, err = conn.ExecContext(ctx, "SET SESSION net_write_timeout=3600"); err != nil {
		return position, newDatabaseOperationError("snapshot write timeout setup failed", err)
	}
	// The position is read before the read view exists. gtid_executed only
	// advances once a transaction is committed in the storage engine, so every
	// transaction it names is visible to the snapshot started next. Transactions
	// that commit in between are in the snapshot and are replayed from the binlog
	// again; the UPSERT conflict policy makes that replay idempotent.
	inspectionCtx, inspectionCancel := context.WithTimeout(ctx, 10*time.Second)
	candidates, err := e.readSnapshotTables(inspectionCtx, conn)
	if err == nil {
		position, err = readSnapshotPosition(inspectionCtx, conn)
	}
	inspectionCancel()
	if err != nil {
		return position, err
	}
	if _, err = conn.ExecContext(ctx, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		return position, newDatabaseOperationError("snapshot isolation setup failed", err)
	}
	if _, err = conn.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT"); err != nil {
		return position, newDatabaseOperationError("consistent snapshot start failed", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(cleanup, "ROLLBACK")
	}()
	// Hold transaction-duration metadata locks on every matched table so no DDL
	// can change a table while it is being read. Without a global read lock a
	// table may change between enumeration and locking, so the tables are listed
	// again under the locks; the scan fails and is retried if the set grew.
	if err = lockSnapshotTables(ctx, conn, candidates); err != nil {
		return position, err
	}
	tables, err := e.readSnapshotTables(ctx, conn)
	if err != nil {
		return position, err
	}
	locked := make(map[string]bool, len(candidates))
	for _, table := range candidates {
		locked[table.schema+"."+table.name] = true
	}
	for _, table := range tables {
		if !locked[table.schema+"."+table.name] {
			return position, errors.New("snapshot source tables changed during startup")
		}
	}
	if started != nil {
		var estimated uint64
		for _, table := range tables {
			estimated += table.estimatedRows
		}
		if err := started(iproto.CloneMessage(position), estimated); err != nil {
			return position, err
		}
	}
	batchSize := int(e.config.Pipeline.Parameters.BatchSize)
	if batchSize <= 0 {
		batchSize = 1000
	}
	var scannedTables, scannedRows uint64
	reportProgress := func() error {
		if progress != nil {
			return progress(scannedTables, scannedRows)
		}
		return nil
	}
	if err := reportProgress(); err != nil {
		return position, err
	}
	for _, actual := range tables {
		pair := iproto.CloneMessage(actual.pair)
		meta := actual.metadata
		keys := actual.keys
		table, _ := qualifiedTableName(actual.schema, actual.name)
		order := make([]string, 0, len(keys))
		for _, key := range keys {
			column, err := sqlvalue.QuoteColumn(key)
			if err != nil {
				return position, err
			}
			order = append(order, column)
		}
		projection, err := meta.definition.Projection(meta.definition.Columns())
		if err != nil {
			return position, err
		}
		query := "SELECT " + projection + " FROM " + table
		if len(order) > 0 {
			query += " ORDER BY " + strings.Join(order, ",")
		}
		rows, err := conn.QueryContext(ctx, query)
		if err != nil {
			return position, newDatabaseOperationError("snapshot table scan failed", err)
		}
		names, err := rows.Columns()
		if err != nil {
			_ = rows.Close()
			return position, err
		}
		events := make([]*datav1alpha1.RowEvent, 0, 1000)
		eventBytes := 2 // JSON array brackets, then encoded rows and commas.
		batchIndex := 0
		flush := func() error {
			if len(events) == 0 {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			id := sha256.Sum256([]byte(attemptID + "/" + pair.Pair.Id + "/" + actual.schema + "/" + actual.name + "/" + strconv.Itoa(batchIndex)))
			batch, err := e.snapshotBatch(hex.EncodeToString(id[:]), events)
			if err != nil {
				return err
			}
			if err := emit(batch); err != nil {
				return err
			}
			batchIndex++
			events = make([]*datav1alpha1.RowEvent, 0, 1000)
			eventBytes = 2
			return reportProgress()
		}
		for rows.Next() {
			if err = ctx.Err(); err != nil {
				_ = rows.Close()
				return position, err
			}
			event, _, scanErr := actual.scanRow(rows, names)
			if scanErr != nil {
				_ = rows.Close()
				return position, scanErr
			}
			rowBytes, sizeErr := iproto.EncodedJSONSize(event)
			if sizeErr != nil {
				_ = rows.Close()
				return position, permanentError("snapshot row cannot be encoded as json")
			}
			if rowBytes > datav1alpha1.MaxBatchSize {
				_ = rows.Close()
				return position, errors.New("snapshot row exceeds 128 mib json limit")
			}
			if len(events) > 0 && eventBytes+rowBytes+1 > inlineBatchTarget {
				if err = flush(); err != nil {
					_ = rows.Close()
					return position, err
				}
			}
			if len(events) > 0 {
				eventBytes++
			}
			events = append(events, event)
			eventBytes += rowBytes
			scannedRows++
			if len(events) >= batchSize || eventBytes >= inlineBatchTarget {
				if err = flush(); err != nil {
					_ = rows.Close()
					return position, err
				}
			}
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			return position, newDatabaseOperationError("snapshot table scan interrupted", err)
		}
		if err = flush(); err != nil {
			return position, err
		}
		scannedTables++
		if err = reportProgress(); err != nil {
			return position, err
		}
	}
	return position, nil
}

// snapshotSource returns the one source database every pair of the pipeline
// reads from, or a permanent error if the pipeline cannot be snapshotted.
func (e *Engine) snapshotSource() (*corev1alpha1.DataSource, error) {
	if len(e.config.Pairs) == 0 {
		return nil, permanentError("snapshot pipeline has no pairs")
	}
	source := iproto.CloneMessage(e.config.Pairs[0].Source)
	for _, pair := range e.config.Pairs {
		if pair.Source.Id != source.Id {
			return nil, permanentError("snapshot requires one source database")
		}
	}
	return source, nil
}

// snapshotBatch wraps scanned events into one transport batch and enforces the
// transport size limit.
func (e *Engine) snapshotBatch(id string, events []*datav1alpha1.RowEvent) (*datav1alpha1.DataBatch, error) {
	batch := &datav1alpha1.DataBatch{Id: id, PipelineId: e.config.Pipeline.Id, Events: events, At: metav1.Timestamp(time.Now().UTC())}
	size, err := iproto.EncodedJSONSize(batch)
	if err != nil {
		return nil, permanentError("snapshot batch cannot be encoded as json")
	}
	if size > datav1alpha1.MaxBatchSize {
		if len(events) == 1 {
			return nil, permanentError("snapshot row exceeds 128 mib json limit")
		}
		return nil, permanentError("snapshot batch exceeds 128 mib json limit")
	}
	return batch, nil
}

// permanentSnapshotError marks a snapshot failure that rescanning cannot cure:
// the source configuration or data itself is unsupported.
type permanentSnapshotError struct{ err error }

// Error returns the permanent snapshot failure message.
func (e *permanentSnapshotError) Error() string { return e.err.Error() }

// Unwrap returns the underlying error.
func (e *permanentSnapshotError) Unwrap() error { return e.err }

// scanRow decodes the current row into an insert event.
// It also returns the raw driver values, from which a resume cursor is taken.
// Leading scan destinations receive query metadata such as a key ordinal.
func (table snapshotTable) scanRow(rows *sql.Rows, names []string, leading ...any) (*datav1alpha1.RowEvent, []any, error) {
	vals := make([]any, len(names))
	pointers := make([]any, len(leading)+len(names))
	copy(pointers, leading)
	for i := range vals {
		pointers[len(leading)+i] = &vals[i]
	}
	if err := rows.Scan(pointers...); err != nil {
		return nil, nil, newDatabaseOperationError("snapshot row decoding failed", err)
	}
	if err := validateInlineSourceValues(vals); err != nil {
		return nil, nil, err
	}
	after, err := table.metadata.definition.DecodeSQLRow(names, vals)
	if err != nil {
		return nil, nil, permanentFailure(err)
	}
	event := table.metadata.newRowEvent(table.pair.Pair.Id, "insert", table.schema, table.name, time.Now().UTC())
	event.Keys = append([]string(nil), table.keys...)
	event.After = after
	return event, vals, nil
}

func permanentError(message string) error { return &permanentSnapshotError{err: errors.New(message)} }

func permanentFailure(err error) error {
	if err == nil {
		return nil
	}
	return &permanentSnapshotError{err: err}
}

// IsPermanentSnapshotError reports whether err says that scanning again would
// fail the same way. Every other snapshot failure, such as a lost connection,
// a lock timeout or a table set that changed during startup, may succeed on a
// fresh attempt.
func IsPermanentSnapshotError(err error) bool {
	_, permanent := errors.AsType[*permanentSnapshotError](err)
	return permanent
}

// readSnapshotPosition returns the GTID set the source had executed at this
// moment. Only GTID positions are produced: file and offset cannot be read
// atomically with a consistent snapshot without a global read lock.
func readSnapshotPosition(ctx context.Context, conn *sql.Conn) (*corev1alpha1.Position, error) {
	var mode, executed string
	if err := conn.QueryRowContext(ctx, "SELECT @@global.gtid_mode, @@global.gtid_executed").Scan(&mode, &executed); err != nil {
		return &corev1alpha1.Position{}, newDatabaseOperationError("snapshot gtid position unavailable", err)
	}
	if !strings.EqualFold(mode, "ON") {
		return &corev1alpha1.Position{}, permanentError("consistent snapshot requires source gtid_mode=ON")
	}
	executed = strings.ReplaceAll(executed, "\n", "")
	if executed == "" {
		return &corev1alpha1.Position{}, permanentError("snapshot source has executed no gtid transactions")
	}
	return &corev1alpha1.Position{Gtid: executed}, nil
}

// lockSnapshotTables takes a metadata lock on each table for the rest of the
// snapshot transaction, so no DDL can change a table while it is being read.
func lockSnapshotTables(ctx context.Context, conn *sql.Conn, tables []snapshotTable) error {
	for _, table := range tables {
		name, _ := qualifiedTableName(table.schema, table.name)
		locked, err := conn.QueryContext(ctx, "SELECT * FROM "+name+" LIMIT 0")
		if err != nil {
			return newDatabaseOperationError("snapshot table metadata lock failed", err)
		}
		_ = locked.Close()
	}
	return nil
}
