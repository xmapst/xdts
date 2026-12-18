package engine

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// maxReportedMissingKeys limits the sample of missing source keys returned to the operator.
const maxReportedMissingKeys = 10

// KeyRequest names the rows that a key command corrects: the rows of the source table whose keys are listed.
type KeyRequest struct {
	Schema, Table string
	// Columns names the key columns, in the order that the values of each key follow. They must be the columns
	// of the key that the table is synchronized by, in any order and in any letter case.
	Columns []string
	// Keys holds the key of each row: one value per key column, as text.
	Keys [][]string
	// Delete asks for the rows to be deleted from the target. Without it the rows are read from the source and
	// written to the target as they are now.
	Delete bool
	// RepairDelete identifies keys inferred by a consistency check. The check compares textual key bytes,
	// while the target can compare those same keys using a case- or accent-insensitive collation.
	RepairDelete bool
	// Live says that the channel of the pipeline is started while the keys are corrected. The incremental stream
	// then replays what the source did while the command ran, and the result names the position up to which it
	// has to be told, see KeyResult.High.
	Live bool
}

// KeyResult tells what a key request found and sent.
type KeyResult struct {
	// Keys is how many keys the request named.
	Keys uint64
	// Rows is how many row events were sent to the target.
	Rows uint64
	// Missing is how many keys the source holds no row for when the rows are copied, and FirstMissing shows
	// the first of them, each as its values joined by a slash.
	Missing      uint64
	FirstMissing []string
	// High is the GTID set that the source had executed once the last key was done. It is read for a live
	// request only, also when the request fails, because the rows that were corrected before it failed overlap
	// the stream as well. The stream rewrites the updates of the transactions up to it, as it does after a full
	// sync, so that replaying them over the corrected rows can neither miss a row nor stop the target.
	High string
}

// SyncKeys emits inserts for existing source keys or deletes for the requested keys. Missing
// source rows are counted and left unchanged. Each call uses fresh batch identities. emit must
// wait for the target commit before returning.
func (e *Engine) SyncKeys(ctx context.Context, runID string, request KeyRequest, emit func(*datav1alpha1.DataBatch) error) (KeyResult, error) {
	result, err := e.syncKeys(ctx, runID, request, emit)
	if request.Live {
		// The mark is read once the last key was done, never before. The command may have been cancelled, and
		// the mark is still needed for the rows that it corrected, so it is read on a context of its own.
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		high, highErr := e.readExecutedGTID(readCtx)
		cancel()
		result.High = high
		if highErr != nil && err == nil {
			err = highErr
		}
	}
	return result, err
}

// CheckLiveKeySource settles whether the source can take a key command while the channel of the pipeline is
// started. The replay window that closes the overlap of the corrected rows with the stream needs the source to
// run with gtid_mode=ON and binlog_row_image=FULL, as a full sync does.
func (e *Engine) CheckLiveKeySource(ctx context.Context) error {
	source, err := e.keySource()
	if err != nil {
		return err
	}
	db, err := e.databases.Open(source)
	if err != nil {
		return err
	}
	var mode, image string
	if err = db.QueryRowContext(ctx, "SELECT @@global.gtid_mode, @@binlog_row_image").Scan(&mode, &image); err != nil {
		return newDatabaseOperationError("cannot inspect source binlog configuration", err)
	}
	if !strings.EqualFold(mode, "ON") {
		return permanentError("key command on a started channel requires source gtid_mode=ON, pause the channel first")
	}
	if !strings.EqualFold(image, "FULL") {
		return permanentError("key command on a started channel requires source binlog_row_image FULL, pause the channel first")
	}
	return nil
}

// readExecutedGTID returns the GTID set that the source of the key commands has executed at this moment.
func (e *Engine) readExecutedGTID(ctx context.Context) (string, error) {
	source, err := e.keySource()
	if err != nil {
		return "", err
	}
	db, err := e.databases.Open(source)
	if err != nil {
		return "", err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", newDatabaseOperationError("key connection unavailable", err)
	}
	defer conn.Close()
	return readExecutedGTID(ctx, conn)
}

func (e *Engine) syncKeys(ctx context.Context, runID string, request KeyRequest, emit func(*datav1alpha1.DataBatch) error) (KeyResult, error) {
	var result KeyResult
	if request.RepairDelete && !request.Delete {
		return result, permanentError("repair deletion requires a delete request")
	}
	if len(request.Columns) == 0 || len(request.Keys) == 0 {
		return result, permanentError("key request names no keys")
	}
	if !metav1.ValidIdentifier(request.Schema) || !metav1.ValidIdentifier(request.Table) || strings.HasPrefix(strings.ToLower(request.Table), "xdts_") {
		return result, permanentError("key request names an unsupported table")
	}
	source, err := e.keySource()
	if err != nil {
		return result, err
	}
	pair, err := e.sourcePair(request.Schema, request.Table)
	if err != nil {
		return result, err
	}
	if pair == nil {
		return result, permanentError("the pipeline does not synchronize that table")
	}
	release, err := e.databases.ReserveSourceSession(ctx, source)
	if err != nil {
		return result, newDatabaseOperationError("key source session unavailable", err)
	}
	defer release()
	db, err := e.databases.Open(source)
	if err != nil {
		return result, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return result, newDatabaseOperationError("key connection unavailable", err)
	}
	defer conn.Close()
	inspectionCtx, inspectionCancel := context.WithTimeout(ctx, 10*time.Second)
	table := snapshotTable{pair: pair, schema: request.Schema, name: request.Table}
	err = table.readKeyMetadata(inspectionCtx, conn)
	inspectionCancel()
	if err != nil {
		return result, err
	}
	arguments, err := table.keyArguments(request)
	if err != nil {
		return result, err
	}
	result.Keys = uint64(len(arguments))
	batches := e.newKeyBatches(runID, table, emit)
	if request.Delete {
		for _, values := range arguments {
			if err = ctx.Err(); err != nil {
				return result, err
			}
			event := table.metadata.newRowEvent(pair.Pair.Id, "delete", table.schema, table.name, time.Now().UTC())
			event.Keys = append([]string(nil), table.keys...)
			if event.Before, err = table.metadata.definition.DecodeSQLRow(table.keys, values); err != nil {
				return result, permanentFailure(err)
			}
			if err = batches.add(ctx, event); err != nil {
				return result, err
			}
		}
		result.Rows, err = batches.finish(ctx)
		return result, err
	}
	read, err := table.keyReadSQL()
	if err != nil {
		return result, err
	}
	// Limit the number of SELECTs, parameter count and SQL text for wide
	// tables. Never read beyond the next configured delivery boundary.
	limit := min(128, maxStatementPlaceholders/len(table.keys), max(1, (256<<10)/(len(read)+64)))
	if limit == 0 {
		return result, permanentError("too many key columns")
	}
	for start := 0; start < len(arguments); {
		size := min(limit, len(arguments)-start, batches.batchSize-len(batches.events))
		found, err := batches.readKeys(ctx, conn, read, arguments[start:start+size])
		if err != nil {
			return result, err
		}
		for offset, exists := range found {
			if exists {
				continue
			}
			result.Missing++
			if len(result.FirstMissing) < maxReportedMissingKeys {
				result.FirstMissing = append(result.FirstMissing, strings.Join(request.requestedKey(table, start+offset), "/"))
			}
		}
		start += size
	}
	result.Rows, err = batches.finish(ctx)
	return result, err
}

// keySource returns the one source database that every pair of the pipeline reads from. A key command does
// not need the consistent snapshot of a full sync, so it works for every consistency mode.
func (e *Engine) keySource() (*corev1alpha1.DataSource, error) {
	if len(e.config.Pairs) == 0 {
		return nil, permanentError("pipeline has no pairs")
	}
	source := iproto.CloneMessage(e.config.Pairs[0].Source)
	for _, pair := range e.config.Pairs {
		if pair.Source.Id != source.Id {
			return nil, permanentError("key commands require one source database")
		}
	}
	return source, nil
}

// keyArguments turns the keys of the request into the query arguments of the table, in the order of the key
// columns of the table, and refuses a request whose columns are not those of that key.
func (table snapshotTable) keyArguments(request KeyRequest) ([][]any, error) {
	if len(request.Columns) != len(table.keys) {
		return nil, permanentError("key columns must be " + strings.Join(table.keys, ", "))
	}
	order := make([]int, len(table.keys))
	for position, key := range table.keys {
		order[position] = -1
		for index, column := range request.Columns {
			if strings.EqualFold(column, key) {
				order[position] = index
			}
		}
		if order[position] < 0 {
			return nil, permanentError("key columns must be " + strings.Join(table.keys, ", "))
		}
		if request.RepairDelete && table.keyKind(key) == 's' {
			return nil, permanentError("a consistency check cannot infer deletions for textual primary keys")
		}
	}
	arguments := make([][]any, len(request.Keys))
	for index, key := range request.Keys {
		if len(key) != len(request.Columns) {
			return nil, permanentError(fmt.Sprintf("key %d does not have a value for each key column", index+1))
		}
		arguments[index] = make([]any, len(table.keys))
		for position, column := range table.keys {
			value, err := table.keyArgument(column, key[order[position]])
			if err != nil {
				return nil, err
			}
			arguments[index][position] = value
		}
	}
	return arguments, nil
}

// requestedKey returns the values of the index-th key of the request in the order of the key columns of the table.
func (request KeyRequest) requestedKey(table snapshotTable, index int) []string {
	values := make([]string, len(table.keys))
	for position, key := range table.keys {
		for column, name := range request.Columns {
			if strings.EqualFold(name, key) {
				values[position] = request.Keys[index][column]
			}
		}
	}
	return values
}

// keyArgument converts the text of one key value to the argument that its column is compared with. Only the
// key types that a segmented scan can address are accepted: integers, character strings and dates and times.
func (table snapshotTable) keyArgument(column, text string) (any, error) {
	switch table.keyKind(column) {
	case 'i':
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return nil, permanentError(fmt.Sprintf("key value %q is not an integer for column %s", text, column))
		}
		return value, nil
	case 'u':
		value, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return nil, permanentError(fmt.Sprintf("key value %q is not an unsigned integer for column %s", text, column))
		}
		return value, nil
	case 's', 't':
		return text, nil
	}
	return nil, permanentError(fmt.Sprintf("key column %s of type %s cannot be addressed by a key command", column, table.metadata.definition.DataType(column)))
}

// keyReadSQL returns the projection and predicate for one key lookup.
func (table snapshotTable) keyReadSQL() (string, error) {
	qualified, err := qualifiedTableName(table.schema, table.name)
	if err != nil {
		return "", err
	}
	definition := table.metadata.definition
	projection, err := definition.Projection(definition.Columns())
	if err != nil {
		return "", err
	}
	conditions := make([]string, len(table.keys))
	for index, key := range table.keys {
		quoted, err := sqlvalue.QuoteColumn(key)
		if err != nil {
			return "", err
		}
		conditions[index] = quoted + " = ?"
	}
	return projection + " FROM " + qualified + " WHERE " + strings.Join(conditions, " AND "), nil
}

// readKeys keeps parameter types and comparisons on the original MySQL
// columns. UNION ALL preserves duplicate requests. The ordinal lets MySQL
// return rows in request order and identifies missing keys even when distinct
// input strings compare equal under the column's collation.
func (b *keyBatches) readKeys(ctx context.Context, conn *sql.Conn, read string, keys [][]any) ([]bool, error) {
	var query strings.Builder
	args := make([]any, 0, len(keys)*len(b.table.keys))
	for i, key := range keys {
		if i != 0 {
			query.WriteString(" UNION ALL ")
		}
		query.WriteString("SELECT ")
		query.WriteString(strconv.Itoa(i))
		query.WriteString(" AS xdts_ordinal,")
		query.WriteString(read)
		args = append(args, key...)
	}
	query.WriteString(" ORDER BY 1")
	rows, err := conn.QueryContext(ctx, query.String(), args...)
	if err != nil {
		return nil, newDatabaseOperationError("key row read failed", err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, newDatabaseOperationError("key row metadata unavailable", err)
	}
	if len(names) < 2 || names[0] != "xdts_ordinal" {
		return nil, permanentError("source did not return key ordinals")
	}
	found := make([]bool, len(keys))
	last := -1
	for rows.Next() {
		var index int
		event, _, err := b.table.scanRow(rows, names[1:], &index)
		if err != nil {
			return nil, err
		}
		if index < 0 || index < last || index >= len(found) {
			return nil, permanentError("source returned invalid key ordinal")
		}
		found[index], last = true, index
		if err = b.add(ctx, event); err != nil {
			return nil, err
		}
	}
	if err = rows.Err(); err != nil {
		return nil, newDatabaseOperationError("key row read interrupted", err)
	}
	return found, nil
}

// keyBatches groups the events of one key request into batches, by their number and by their size.
type keyBatches struct {
	engine    *Engine
	runID     string
	pass      string
	table     snapshotTable
	batchSize int
	emit      func(*datav1alpha1.DataBatch) error
	events    []*datav1alpha1.RowEvent
	bytes     int
	index     uint64
	rows      uint64
}

func (e *Engine) newKeyBatches(runID string, table snapshotTable, emit func(*datav1alpha1.DataBatch) error) *keyBatches {
	batchSize := int(e.config.Pipeline.Parameters.GetBatchSize())
	if batchSize <= 0 {
		batchSize = 1000
	}
	return &keyBatches{engine: e, runID: runID, pass: rand.Text(), table: table, batchSize: batchSize, emit: emit, bytes: 2}
}

// add puts one event into the batch being built, and sends the batch when it is full.
func (b *keyBatches) add(ctx context.Context, event *datav1alpha1.RowEvent) error {
	size, err := iproto.EncodedJSONSize(event)
	if err != nil {
		return permanentError("key row cannot be encoded as json")
	}
	if size > datav1alpha1.MaxBatchSize {
		return permanentError("key row exceeds 128 mib json limit")
	}
	if len(b.events) > 0 && b.bytes+size+1 > inlineBatchTarget {
		if err = b.flush(ctx); err != nil {
			return err
		}
	}
	if len(b.events) > 0 {
		b.bytes++
	}
	b.events = append(b.events, event)
	b.bytes += size
	if len(b.events) >= b.batchSize || b.bytes >= inlineBatchTarget {
		return b.flush(ctx)
	}
	return nil
}

// finish sends what is left and reports how many events were sent in all.
func (b *keyBatches) finish(ctx context.Context) (uint64, error) {
	if err := b.flush(ctx); err != nil {
		return b.rows, err
	}
	return b.rows, nil
}

func (b *keyBatches) flush(ctx context.Context) error {
	if len(b.events) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	batch, err := b.engine.snapshotBatch(segmentBatchID(b.runID, b.pass, b.table.pair.Pair.Id, b.table.schema, b.table.name, b.index), b.events)
	if err != nil {
		return err
	}
	if err = b.emit(batch); err != nil {
		return err
	}
	b.index++
	b.rows += uint64(len(b.events))
	b.events = nil
	b.bytes = 2
	return nil
}

// readKeyMetadata checks that the requested table exists before loading its key columns.
func (table *snapshotTable) readKeyMetadata(ctx context.Context, conn *sql.Conn) error {
	var tables int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'", table.schema, table.name).Scan(&tables); err != nil {
		return newDatabaseOperationError("key table lookup failed", err)
	}
	if tables == 0 {
		return permanentError("the source has no such table")
	}
	return table.readMetadata(ctx, conn)
}
