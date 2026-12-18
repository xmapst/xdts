package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// ErrSegmentRestart tells the caller that a segmented scan cannot continue from
// its saved baseline or cursor and has to start a new job: the source tables
// changed, the binlog no longer covers the baseline, or the cursor is unusable.
var ErrSegmentRestart = errors.New("segmented full sync cannot resume")

var errSegmentBaseLost = errors.New("source binlog no longer covers the full sync baseline")

// SegmentCursor is the resume point of a segmented scan. Table indexes the
// scan order of the tables, Key holds the encoded primary key of the last row
// the target committed in that table (empty at the start of a table) and
// BatchIndex counts the batches emitted for that table. A cursor past the last
// table means every table was read.
type SegmentCursor struct {
	Table      uint64   `json:"table"`
	Key        []string `json:"key,omitempty"`
	BatchIndex uint64   `json:"batch_index"`
}

// DeepCopy returns an independent copy of the cursor.
func (c *SegmentCursor) DeepCopy() *SegmentCursor {
	if c == nil {
		return nil
	}
	out := *c
	out.Key = slices.Clone(c.Key)
	return &out
}

// SegmentResume carries what a previous run of the same job persisted.
type SegmentResume struct {
	Base        *corev1alpha1.Position
	Fingerprint string
	Cursor      SegmentCursor
}

// SegmentResult reports a finished segmented scan. Base is the GTID set read
// before the first row was scanned and High the one read after the last row, so
// the changes in (Base, High] may or may not be visible in the scanned rows.
type SegmentResult struct {
	Base *corev1alpha1.Position
	High string
}

// SegmentedSnapshot scans in key order with short queries and resumes at the last committed
// cursor. started receives the original GTID baseline and table set before the first batch.
// Persist a cursor only after its ordered target commit. Changes require UPSERT and replay of (Base,
// High] from retained binlogs. Each pass uses fresh batch identities because the same cursor
// can yield different rows after a restart.
func (e *Engine) SegmentedSnapshot(ctx context.Context, runID string, resume *SegmentResume, started func(base *corev1alpha1.Position, fingerprint string, estimatedRows uint64) error, emit func(batch *datav1alpha1.DataBatch, next SegmentCursor) error, progress func(tables, rows uint64) error) (*SegmentResult, error) {
	source, err := e.snapshotSource()
	if err != nil {
		return nil, err
	}
	release, err := e.databases.ReserveSourceSession(ctx, source)
	if err != nil {
		return nil, newDatabaseOperationError("snapshot source session unavailable", err)
	}
	defer release()
	db, err := e.databases.Open(source)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, newDatabaseOperationError("snapshot connection unavailable", err)
	}
	defer conn.Close()
	// A full window pauses the scan until the oldest batch commits. That wait
	// can exceed the server's default write timeout for a streaming result.
	if _, err = conn.ExecContext(ctx, "SET SESSION net_write_timeout=3600"); err != nil {
		return nil, newDatabaseOperationError("snapshot write timeout setup failed", err)
	}
	strict := e.config.Pipeline.Parameters.FullsyncMode == "consistent_snapshot"
	if strict && resume != nil {
		return nil, permanentError("SNAPSHOT_EXPIRED: repeat full sync after reconciling target")
	}
	if strict {
		defer conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	inspectionCtx, inspectionCancel := context.WithTimeout(ctx, 10*time.Second)
	defer inspectionCancel()
	var base *corev1alpha1.Position
	var tables []snapshotTable
	var fingerprint string
	if strict {
		tables, err = e.readSnapshotTables(inspectionCtx, conn)
		if err == nil {
			for _, table := range tables {
				if len(table.keys) == 0 {
					slog.Warn("keyless table requires a full scan", slog.String("pipeline_id", e.config.Pipeline.Id))
				}
			}
			base, err = e.consistentView(inspectionCtx, db, conn, tables)
		}
		if err == nil {
			var image string
			if err = conn.QueryRowContext(inspectionCtx, "SELECT @@binlog_row_image").Scan(&image); err == nil && image != "FULL" {
				err = permanentError(errReplayWindowImage.Error())
			}
		}
		if err == nil {
			again, checkErr := e.readSnapshotTables(inspectionCtx, conn)
			if checkErr != nil {
				return nil, checkErr
			}
			if segmentFingerprint(again) != segmentFingerprint(tables) {
				return nil, permanentError("snapshot source schema changed during startup")
			}
			fingerprint = segmentFingerprint(tables)
		}
	} else {
		tables, base, fingerprint, err = e.openSegments(inspectionCtx, conn, resume)
	}
	inspectionCancel()
	if err != nil {
		return nil, err
	}
	var estimated uint64
	for _, table := range tables {
		estimated += table.estimatedRows
	}
	if started != nil {
		if err = started(iproto.CloneMessage(base), fingerprint, estimated); err != nil {
			return nil, err
		}
	}
	var cursor SegmentCursor
	if resume != nil {
		cursor = resume.Cursor
		if cursor.Table > uint64(len(tables)) {
			return nil, errors.Join(ErrSegmentRestart, errors.New("cursor is beyond the table set"))
		}
	}
	if rate := e.config.Pipeline.Parameters.FullsyncRowsPerSecond; rate > 0 {
		forward := emit
		emit = func(b *datav1alpha1.DataBatch, c SegmentCursor) error {
			delay := time.Duration(len(b.Events)) * time.Second / time.Duration(rate)
			if !waitFor(ctx, delay) {
				return ctx.Err()
			}
			return forward(b, c)
		}
	}
	scan := e.newSegmentScan(runID, conn, cursor.Table, emit, progress)
	if err = scan.report(); err != nil {
		return nil, err
	}
	for index := cursor.Table; index < uint64(len(tables)); index++ {
		next := SegmentCursor{Table: index}
		if index == cursor.Table {
			next = cursor
		}
		if err = scan.table(ctx, tables[index], next); err != nil {
			return nil, err
		}
		scan.scannedTables = index + 1
		if err = scan.report(); err != nil {
			return nil, err
		}
	}
	if strict {
		if err = checkSegmentBase(ctx, conn, base.Gtid, true); err != nil {
			return nil, err
		}
		return &SegmentResult{Base: base}, nil
	}
	// The high mark is read once the last row was read, never before.
	high, err := readExecutedGTID(ctx, conn)
	if err != nil {
		return nil, err
	}
	if err = checkSegmentBase(ctx, conn, base.Gtid, true); err != nil {
		return nil, err
	}
	return &SegmentResult{Base: base, High: high}, nil
}

// openSegments enumerates the tables and settles the baseline: a new job reads
// it, a resumed job proves that its saved one is still usable.
func (e *Engine) openSegments(ctx context.Context, conn *sql.Conn, resume *SegmentResume) ([]snapshotTable, *corev1alpha1.Position, string, error) {
	var image string
	if err := conn.QueryRowContext(ctx, "SELECT @@binlog_row_image").Scan(&image); err != nil {
		return nil, nil, "", newDatabaseOperationError("cannot inspect source binlog configuration", err)
	}
	if !strings.EqualFold(image, "FULL") {
		return nil, nil, "", permanentError(errReplayWindowImage.Error())
	}
	tables, err := e.readSnapshotTables(ctx, conn)
	for _, table := range tables {
		if len(table.keys) == 0 {
			return nil, nil, "", permanentError("NO_PRIMARY_KEY: full scans require consistent_snapshot")
		}
	}
	if err != nil {
		return nil, nil, "", err
	}
	fingerprint := segmentFingerprint(tables)
	if resume != nil {
		if resume.Base.GetGtid() == "" || resume.Fingerprint == "" {
			return nil, nil, "", errors.Join(ErrSegmentRestart, errors.New("saved baseline is incomplete"))
		}
		if resume.Fingerprint != fingerprint {
			slog.Warn("full sync source schema changed, restarting")
			return nil, nil, "", errors.Join(ErrSegmentRestart, errors.New("source tables changed since the job started"))
		}
		if err = checkSegmentBase(ctx, conn, resume.Base.Gtid, false); err != nil {
			return nil, nil, "", err
		}
		return tables, resume.Base, fingerprint, nil
	}
	// The baseline is read before any row, then the tables are listed again: a
	// table created in between would be neither scanned nor replayed.
	base, err := readSnapshotPosition(ctx, conn)
	if err != nil {
		return nil, nil, "", err
	}
	again, err := e.readSnapshotTables(ctx, conn)
	if err != nil {
		return nil, nil, "", err
	}
	if segmentFingerprint(again) != fingerprint {
		return nil, nil, "", errors.New("snapshot source tables changed during startup")
	}
	return tables, base, fingerprint, nil
}

// keyKind is the cursor encoding of one key column, or 0 if a column of that
// type cannot be resumed from.
func (table snapshotTable) keyKind(column string) byte {
	definition := table.metadata.definition
	switch definition.DataType(column) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		if definition.Unsigned(column) {
			return 'u'
		}
		return 'i'
	case "char", "varchar":
		return 's'
	case "binary", "varbinary":
		return 'b'
	case "date", "datetime", "timestamp", "time":
		return 't'
	}
	return 0
}

// resumable reports whether the table can be read in key order segments. Keys
// other than the real primary key may be nullable or not unique, and the other
// column types do not round-trip through a text cursor exactly.
func (t snapshotTable) resumable() bool {
	if len(t.keys) == 0 || !slices.Equal(t.keys, t.metadata.definition.Keys()) {
		return false
	}
	for _, key := range t.keys {
		if t.keyKind(key) == 0 {
			return false
		}
	}
	return true
}

// encodeSegmentKey encodes the key columns of one scanned row. Integers keep
// their decimal text and are bound as integers again, so no value passes
// through a floating-point number.
func (table snapshotTable) encodeSegmentKey(names []string, values []any) ([]string, error) {
	encoded := make([]string, 0, len(table.keys))
	for _, key := range table.keys {
		position := slices.Index(names, key)
		if position < 0 {
			return nil, errors.New("snapshot key column is missing from the result")
		}
		var text string
		switch value := values[position].(type) {
		case int64:
			text = strconv.FormatInt(value, 10)
		case uint64:
			text = strconv.FormatUint(value, 10)
		case []byte:
			text = string(value)
		case string:
			text = value
		default:
			return nil, errors.New("snapshot key value has an unsupported type")
		}
		kind := table.keyKind(key)
		switch kind {
		case 'i':
			if _, err := strconv.ParseInt(text, 10, 64); err != nil {
				return nil, errors.New("snapshot key value is not an integer")
			}
		case 'u':
			if _, err := strconv.ParseUint(text, 10, 64); err != nil {
				return nil, errors.New("snapshot key value is not an unsigned integer")
			}
		case 's', 'b':
			text = base64.StdEncoding.EncodeToString([]byte(text))
		case 't':
		default:
			return nil, errors.New("snapshot key type cannot be resumed")
		}
		encoded = append(encoded, string(kind)+":"+text)
	}
	return encoded, nil
}

// decodeSegmentKey turns a saved cursor key into query arguments. A cursor that
// does not fit the table is unusable and restarts the job.
func (table snapshotTable) decodeSegmentKey(encoded []string) ([]any, error) {
	invalid := errors.Join(ErrSegmentRestart, errors.New("saved cursor does not match the table key"))
	if len(encoded) != len(table.keys) {
		return nil, invalid
	}
	args := make([]any, 0, len(encoded))
	for index, key := range table.keys {
		kind := table.keyKind(key)
		text, found := strings.CutPrefix(encoded[index], string(kind)+":")
		if kind == 0 || !found {
			return nil, invalid
		}
		switch kind {
		case 'i':
			value, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				return nil, invalid
			}
			args = append(args, value)
		case 'u':
			value, err := strconv.ParseUint(text, 10, 64)
			if err != nil {
				return nil, invalid
			}
			args = append(args, value)
		case 's', 'b':
			raw, err := base64.StdEncoding.Strict().DecodeString(text)
			if err != nil {
				return nil, invalid
			}
			if kind == 'b' {
				args = append(args, raw)
			} else {
				args = append(args, string(raw))
			}
		case 't':
			args = append(args, text)
		}
	}
	return args, nil
}

// segmentScan owns the counters of one SegmentedSnapshot call.
type segmentScan struct {
	engine *Engine
	runID  string
	// pass is unique to this scan pass and keeps its batch identities apart from
	// those of every pass that ran before it for the same runID.
	pass          string
	conn          *sql.Conn
	batchSize     int
	emit          func(*datav1alpha1.DataBatch, SegmentCursor) error
	progress      func(tables, rows uint64) error
	scannedTables uint64
	scannedRows   uint64
}

// newSegmentScan starts one scan pass over conn. Each pass draws a token of its
// own, so the batches it emits can never be mistaken for batches of an earlier
// pass of the same job.
func (e *Engine) newSegmentScan(runID string, conn *sql.Conn, scannedTables uint64, emit func(*datav1alpha1.DataBatch, SegmentCursor) error, progress func(tables, rows uint64) error) *segmentScan {
	batchSize := int(e.config.Pipeline.Parameters.BatchSize)
	if batchSize <= 0 {
		batchSize = 1000
	}
	return &segmentScan{engine: e, runID: runID, pass: rand.Text(), conn: conn, emit: emit, progress: progress, batchSize: batchSize, scannedTables: scannedTables}
}

func (s *segmentScan) report() error {
	if s.progress != nil {
		return s.progress(s.scannedTables, s.scannedRows)
	}
	return nil
}

// table reads one table from cursor to its end. A table whose key cannot be
// resumed from is read whole; after an interruption it is read again from its
// start, with the batch counter continuing so the cursor stays monotonic.
func (s *segmentScan) table(ctx context.Context, table snapshotTable, cursor SegmentCursor) error {
	qualified, err := qualifiedTableName(table.schema, table.name)
	if err != nil {
		return err
	}
	definition := table.metadata.definition
	projection, err := definition.Projection(definition.Columns())
	if err != nil {
		return err
	}
	resumable := table.resumable()
	last := cursor.Key
	if !resumable {
		last = nil
	}
	index := cursor.BatchIndex
	for {
		var args []any
		if len(last) > 0 {
			if args, err = table.decodeSegmentKey(last); err != nil {
				return err
			}
		}
		limit := 0
		if resumable {
			limit = s.batchSize
		}
		query, err := segmentQuery(qualified, projection, table.keys, len(args) > 0, limit)
		if err != nil {
			return err
		}
		read, err := s.segment(ctx, table, cursor.Table, query, args, limit, &index, &last)
		if err != nil {
			return err
		}
		if !resumable || read < limit {
			return nil
		}
	}
}

// segment runs one query and emits its rows in batches. When the query returns
// fewer rows than limit, or limit is zero, its last batch carries the cursor of
// the next table. It reports the number of rows read and advances index and last.
func (s *segmentScan) segment(ctx context.Context, table snapshotTable, tableIndex uint64, query string, args []any, limit int, index *uint64, last *[]string) (int, error) {
	rows, err := s.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, newDatabaseOperationError("snapshot table scan failed", err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	resumable := table.resumable()
	var (
		events     = make([]*datav1alpha1.RowEvent, 0, 1000)
		eventBytes = 2 // JSON array brackets, then encoded rows and commas.
		lastValues []any
		read       int
	)
	flush := func(final bool) error {
		if len(events) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := s.engine.snapshotBatch(segmentBatchID(s.runID, s.pass, table.pair.Pair.Id, table.schema, table.name, *index), events)
		if err != nil {
			return err
		}
		next := SegmentCursor{Table: tableIndex, BatchIndex: *index + 1}
		switch {
		case final && (limit == 0 || read < limit):
			next = SegmentCursor{Table: tableIndex + 1}
		case resumable:
			if next.Key, err = table.encodeSegmentKey(names, lastValues); err != nil {
				return permanentFailure(err)
			}
		}
		if err := s.emit(batch, next); err != nil {
			return err
		}
		*index++
		if resumable && next.Key != nil {
			*last = next.Key
		}
		events = make([]*datav1alpha1.RowEvent, 0, 1000)
		eventBytes = 2
		return s.report()
	}
	for rows.Next() {
		if err = ctx.Err(); err != nil {
			return read, err
		}
		event, values, err := table.scanRow(rows, names)
		if err != nil {
			return read, err
		}
		if strings.EqualFold(s.engine.config.Channel.SyncConsistency, "MEDIA") {
			event.Consistency = "BASE"
		}
		rowBytes, sizeErr := iproto.EncodedJSONSize(event)
		if sizeErr != nil {
			return read, permanentError("snapshot row cannot be encoded as json")
		}
		if rowBytes > datav1alpha1.MaxBatchSize {
			return read, errors.New("snapshot row exceeds 128 mib json limit")
		}
		if len(events) > 0 && eventBytes+rowBytes+1 > inlineBatchTarget {
			if err = flush(false); err != nil {
				return read, err
			}
		}
		if len(events) > 0 {
			eventBytes++
		}
		events = append(events, event)
		eventBytes += rowBytes
		lastValues = values
		read++
		s.scannedRows++
		if len(events) >= s.batchSize || eventBytes >= inlineBatchTarget {
			// Bound batches within keyset segments as well as whole-table reads.
			if err = flush(false); err != nil {
				return read, err
			}
		}
	}
	if err = rows.Err(); err != nil {
		return read, newDatabaseOperationError("snapshot table scan interrupted", err)
	}
	return read, flush(true)
}

// checkSegmentBase verifies that every transaction after base is still in the
// source's binlog, i.e. that the purged set is contained in base. final marks
// the check before finishing, where losing the baseline fails the job instead of
// restarting it, because a restart would take as long again.
func checkSegmentBase(ctx context.Context, conn *sql.Conn, base string, final bool) error {
	var covered bool
	if err := conn.QueryRowContext(ctx, "SELECT GTID_SUBSET(@@global.gtid_purged, ?)", base).Scan(&covered); err != nil {
		return newDatabaseOperationError("snapshot binlog retention check failed", err)
	}
	if covered {
		return nil
	}
	if final {
		return permanentError(errSegmentBaseLost.Error())
	}
	return permanentError("BINLOG_PURGED: source no longer covers the baseline, repeat full sync")
}

func readExecutedGTID(ctx context.Context, conn *sql.Conn) (string, error) {
	var executed string
	if err := conn.QueryRowContext(ctx, "SELECT @@global.gtid_executed").Scan(&executed); err != nil {
		return "", newDatabaseOperationError("snapshot gtid position unavailable", err)
	}
	return strings.ReplaceAll(executed, "\n", ""), nil
}

// segmentFingerprint hashes what the cursor depends on: the scan order, the
// column definitions and the key of every table. A difference means rows
// already scanned may no longer match the table being read.
func segmentFingerprint(tables []snapshotTable) string {
	hash := sha256.New()
	field := func(text string) {
		hash.Write([]byte(strconv.Itoa(len(text))))
		hash.Write([]byte{':'})
		hash.Write([]byte(text))
	}
	for _, table := range tables {
		field(table.pair.Pair.Id)
		field(table.schema)
		field(table.name)
		for _, column := range table.metadata.definition.Columns() {
			field(column)
			field(table.metadata.definition.Signature(column))
		}
		field("keys")
		for _, key := range table.keys {
			field(key)
		}
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// segmentQuery builds one segment read in primary-key order. after selects the
// rows following a cursor; limit 0 reads to the end of the table.
func segmentQuery(table, projection string, keys []string, after bool, limit int) (string, error) {
	quoted := make([]string, len(keys))
	for index, key := range keys {
		column, err := sqlvalue.QuoteColumn(key)
		if err != nil {
			return "", err
		}
		quoted[index] = column
	}
	var query strings.Builder
	query.WriteString("SELECT " + projection + " FROM " + table)
	if len(keys) == 0 {
		if after || limit > 0 {
			return "", errors.New("NO_PRIMARY_KEY: cannot resume a keyless scan")
		}
		return query.String(), nil
	}
	if after {
		holders := strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",")
		if len(keys) == 1 {
			query.WriteString(" WHERE " + quoted[0] + " > ?")
		} else {
			query.WriteString(" WHERE (" + strings.Join(quoted, ",") + ") > (" + holders + ")")
		}
	}
	query.WriteString(" ORDER BY " + strings.Join(quoted, ","))
	if limit > 0 {
		query.WriteString(" LIMIT " + strconv.Itoa(limit))
	}
	return query.String(), nil
}

// segmentBatchID identifies a batch within one table scan pass. Length-prefixed fields keep
// distinct inputs from sharing a hash preimage.
func segmentBatchID(runID, pass, pairID, schema, table string, index uint64) string {
	hash := sha256.New()
	for _, field := range []string{runID, pass, pairID, schema, table, strconv.FormatUint(index, 10)} {
		hash.Write([]byte(strconv.Itoa(len(field))))
		hash.Write([]byte{':'})
		hash.Write([]byte(field))
	}
	return hex.EncodeToString(hash.Sum(nil))
}
