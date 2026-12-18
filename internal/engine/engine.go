package engine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/engine/mapping"
	"xdts.io/mysql/internal/engine/row"
	"xdts.io/mysql/internal/engine/script"
	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// Engine is owned by a single pipeline worker. Configuration is an independent
// copy; it never reads manager or node mutable state.
type Engine struct {
	limits                  *limits
	transactionWriteBurst   bool
	applyDelay              int64
	hasApply, keylessWarned bool
	loopFiltered            uint64
	config                  *runtimev1alpha1.PipelineConfig
	pairs                   map[string]*runtimev1alpha1.PairConfig
	databases               *database.Pool
	luaProcessors           map[string]*script.Processor
	mappings                map[string]*mapping.Pair
	sourceRules             *mapping.Rules
	extractSkipped          int64
	loadSkipped             int64
	loadedEvents            []*datav1alpha1.RowEvent
	store                   Store
	// retention tracks receipts until checkpoint advancement. retained holds the current manifest.
	retention *Retention
	retained  *retainedRecords
	// receiptRetry shapes the attempts to save the receipt of a committed batch.
	receiptRetry receiptRetry
	// replayHigh is the GTID set closing the full sync replay window; see SetReplayWindow.
	replayHigh string
}

// Close closes the database connections owned by the engine.
func (e *Engine) Close() error {
	if e.databases == nil {
		return nil
	}
	return e.databases.Close()
}

func (e *Engine) stageBatch(batch *datav1alpha1.DataBatch) (*datav1alpha1.DataBatch, *telemetryv1alpha1.Metric, error) {
	metric := &telemetryv1alpha1.Metric{PipelineId: batch.PipelineId, Selected: int64(len(batch.Events)), At: metav1.Timestamp(time.Now().UTC())}
	if batch.PipelineId != e.config.Pipeline.Id {
		metric.Failed = int64(len(batch.Events))
		return &datav1alpha1.DataBatch{}, metric, errors.New("batch pipeline mismatch")
	}
	if len(batch.Files) > 0 {
		return nil, metric, errors.New("file attachments are not supported")
	}
	if err := transport.ValidateMessageSize(proto.Size(batch)); err != nil {
		metric.Failed = int64(len(batch.Events))
		return nil, metric, err
	}
	cloned := batch.DeepCopy()
	return cloned, metric, nil
}

// TakeLoopFiltered transfers the select-side counter to the emitted batch.
// Only the goroutine owning this engine may call it.
func (e *Engine) TakeLoopFiltered() uint64 {
	count := e.loopFiltered
	e.loopFiltered = 0
	return count
}

// ExtractBatch copies the batch, processes rows with Lua, and reports metrics.
func (e *Engine) ExtractBatch(ctx context.Context, batch *datav1alpha1.DataBatch) (*datav1alpha1.DataBatch, *telemetryv1alpha1.Metric, error) {
	cloned, metric, err := e.stageBatch(batch)
	metric.Stage = "extract"
	if err != nil {
		return cloned, metric, err
	}
	start := time.Now()
	if cloned.EnqueuedAt == nil {
		cloned.EnqueuedAt = metav1.Timestamp(start)
	}
	metric.LoopFiltered = e.TakeLoopFiltered()
	e.extractSkipped = 0
	cloned.Events, err = e.extractRows(ctx, cloned.Events)
	// The encoded size is needed for both the limit and the metric; marshal once.
	encodedSize := 0
	if err == nil {
		if encodedSize, err = iproto.EncodedJSONSize(cloned); err != nil {
			err = newEncodeError("extracted batch", cloned.Events)
		} else if encodedSize > datav1alpha1.MaxBatchSize {
			err = errors.New("extracted batch exceeds 128 mib json limit")
		}
	}
	metric.Skipped = e.extractSkipped + cloned.Skipped
	cloned.Skipped = 0
	metric.ExtractMs = time.Since(start).Milliseconds()
	if err != nil {
		metric.Failed = int64(len(batch.Events))
		return &datav1alpha1.DataBatch{}, metric, err
	}
	metric.Extracted = int64(len(cloned.Events))
	metric.Bytes = int64(encodedSize)
	return cloned, metric, nil
}

// TransformBatch copies the batch, applies target mappings, and reports metrics.
func (e *Engine) TransformBatch(ctx context.Context, batch *datav1alpha1.DataBatch) (*datav1alpha1.DataBatch, *telemetryv1alpha1.Metric, error) {
	cloned, metric, err := e.stageBatch(batch)
	metric.Selected = 0
	metric.Stage = "transform"
	if err != nil {
		return cloned, metric, err
	}
	if err = ctx.Err(); err != nil {
		metric.Failed = int64(len(batch.Events))
		return &datav1alpha1.DataBatch{}, metric, err
	}
	start := time.Now()
	cloned.Events, err = e.transformRows(ctx, cloned.Events)
	metric.TransformMs = time.Since(start).Milliseconds()
	if err != nil {
		metric.Failed = int64(len(batch.Events))
		return &datav1alpha1.DataBatch{}, metric, err
	}
	metric.Transformed = int64(len(cloned.Events))
	encodedSize, sizeErr := iproto.EncodedJSONSize(cloned)
	if sizeErr != nil {
		metric.Failed = int64(len(batch.Events))
		return &datav1alpha1.DataBatch{}, metric, newEncodeError("transformed batch", cloned.Events)
	}
	metric.Bytes = int64(encodedSize)
	return cloned, metric, nil
}

// LoadBatch validates and loads a copied batch, or only validates it in dry-run mode.
// A worker calls this serially. A private copy keeps the counters, event
// slices and current manifest local while reusing compiled plans and SQL handles.
func (e Engine) LoadBatch(ctx context.Context, batch *datav1alpha1.DataBatch) (*telemetryv1alpha1.Metric, error) {
	cloned, metric, err := e.stageBatch(batch)
	metric.Selected = 0
	metric.Stage = "load"
	if err != nil {
		return metric, err
	}
	start := time.Now()
	if cloned.EnqueuedAt != nil && cloned.EnqueuedAt.IsValid() {
		metric.HasQueueDelay = true
		metric.QueueDelayMs = max(0, start.Sub(metav1.Time(cloned.EnqueuedAt)).Milliseconds())
	}
	if err = e.validateLoadBatch(cloned); err != nil {
		metric.Failed = int64(len(batch.Events))
		return metric, err
	}
	if e.config.Pipeline.Parameters.DryRun {
		metric.Stage = "dry-run"
		encodedSize, sizeErr := iproto.EncodedJSONSize(cloned)
		if sizeErr != nil {
			metric.Failed = int64(len(batch.Events))
			return metric, newEncodeError("batch", cloned.Events)
		}
		metric.Bytes = int64(encodedSize)
		return metric, nil
	}
	e.loadSkipped = 0
	e.loadedEvents = nil
	err = e.loadPlanned(ctx, cloned)
	metric.Skipped = e.loadSkipped
	metric.LoadMs = time.Since(start).Milliseconds()
	if err != nil {
		metric.Failed = int64(len(batch.Events))
		return metric, err
	}
	metric.HasApplyDelay, metric.ApplyDelayMs = e.hasApply, e.applyDelay
	metric.Loaded = int64(len(cloned.Events)) - metric.Skipped
	metric.Tables = collectTableMetrics(e.loadedEvents)
	// The batch is committed, and it was encoded to get here, so this is a metric only.
	encodedSize, _ := iproto.EncodedJSONSize(cloned)
	metric.Bytes = int64(encodedSize)
	if cloned.At != nil {
		// Source and target clocks may differ. A negative observation must not
		// turn a committed batch into an invalid report that blocks later ACKs.
		metric.DelayMs = max(0, time.Since(metav1.Time(cloned.At)).Milliseconds())
	}
	return metric, nil
}

// loadPlanned loads a validated batch once the manifest of the records that loading it may save is
// kept, see retain.
func (e *Engine) loadPlanned(ctx context.Context, batch *datav1alpha1.DataBatch) error {
	groups, err := e.weightedGroups(batch)
	if err != nil {
		return err
	}
	if err = e.retain(batch, groups); err != nil {
		return err
	}
	defer func() { e.retained = nil }()
	return e.loadGroups(ctx, groups)
}

// Process extracts, transforms and loads a batch, returning the combined metrics.
func (e *Engine) Process(ctx context.Context, batch *datav1alpha1.DataBatch) (*telemetryv1alpha1.Metric, error) {
	extracted, metric, err := e.ExtractBatch(ctx, batch)
	if err != nil {
		return metric, err
	}
	transformed, transformMetric, err := e.TransformBatch(ctx, extracted)
	metric.TransformMs = transformMetric.TransformMs
	metric.Transformed = transformMetric.Transformed
	metric.Skipped += transformMetric.Skipped
	metric.Failed += transformMetric.Failed
	if err != nil {
		return metric, err
	}
	loadMetric, err := e.LoadBatch(ctx, transformed)
	metric.Stage = loadMetric.Stage
	metric.Tables = loadMetric.Tables
	metric.LoadMs = loadMetric.LoadMs
	metric.Loaded = loadMetric.Loaded
	metric.Bytes = loadMetric.Bytes
	metric.DelayMs = loadMetric.DelayMs
	metric.ApplyDelayMs, metric.HasApplyDelay = loadMetric.ApplyDelayMs, loadMetric.HasApplyDelay
	metric.QueueDelayMs, metric.HasQueueDelay = loadMetric.QueueDelayMs, loadMetric.HasQueueDelay
	metric.Skipped += loadMetric.Skipped
	metric.Failed += loadMetric.Failed
	return metric, err
}

func (e *Engine) findPair(id string) (*runtimev1alpha1.PairConfig, bool) {
	// The worker owns a fixed configuration, including both ordering weights.
	if e.pairs == nil {
		e.pairs = make(map[string]*runtimev1alpha1.PairConfig, len(e.config.Pairs))
		for _, pair := range e.config.Pairs {
			e.pairs[pair.Pair.Id] = pair
		}
	}
	pair, ok := e.pairs[id]
	if !ok {
		return &runtimev1alpha1.PairConfig{}, false
	}
	return pair, true
}

func (e *Engine) extractRows(ctx context.Context, events []*datav1alpha1.RowEvent) ([]*datav1alpha1.RowEvent, error) {
	events = e.orderRowsByWeight(events, true)
	out := make([]*datav1alpha1.RowEvent, 0, len(events))
	selected := make(map[ddlTable]string)
	for _, event := range events {
		event = iproto.CloneMessage(event)
		event.Kind = strings.ToLower(event.Kind)
		pair, ok := e.findPair(event.PairId)
		if !ok {
			return nil, errors.New("event refers to unknown pair")
		}
		if err := e.validateSourcePair(event, selected); err != nil {
			return nil, err
		}
		if event.Kind == "ddl" {
			if !e.config.Pipeline.Parameters.SyncDdl {
				return nil, errors.New("ddl synchronization is disabled")
			}
			if _, err := parseDDL(event.Sql, event.Schema); err != nil {
				return nil, err
			}
			out = append(out, event)
			continue
		}
		if len(pair.Pair.SourceTable.KeyColumns) > 0 {
			if len(event.Keys) > 0 && !row.SameColumnSet(event.Keys, pair.Pair.SourceTable.KeyColumns) {
				return nil, errors.New("event primary keys do not match configured source keys")
			}
			event.Keys = append([]string(nil), pair.Pair.SourceTable.KeyColumns...)
		}
		if err := e.checkKeyless(event); err != nil {
			return nil, err
		}
		directImage := strings.EqualFold(event.Consistency, "BASE")
		if directImage && event.Kind != "delete" && !holdsEveryColumn(event) {
			return nil, errors.New("full sync requires a complete after-image")
		}
		needsReread := !directImage && (strings.EqualFold(e.config.Channel.SyncConsistency, "MEDIA") || strings.EqualFold(event.Consistency, "MEDIA"))
		if strings.EqualFold(e.config.Channel.SyncMode, "ROW") && !needsReread && event.Kind != "delete" {
			if len(event.Columns) == 0 {
				return nil, errors.New("ROW mode requires full column metadata")
			}
			for _, column := range event.Columns {
				if _, exists := event.After[column]; !exists {
					needsReread = true
					break
				}
			}
		}
		if needsReread && event.Kind != "delete" {
			db, err := e.databases.Open(pair.Source)
			if err != nil {
				return nil, err
			}
			where, args, err := buildPrimaryKeyPredicate(event.Keys, event.After, event.ColumnKinds)
			if err != nil {
				return nil, err
			}
			table, err := qualifiedTableName(event.Schema, event.Table)
			if err != nil {
				return nil, err
			}
			projection := "*"
			meta := tableMetadata{definition: sqlvalue.NewTable(event.ColumnKinds)}
			for _, kind := range event.ColumnKinds {
				if kind != "enum" && kind != "set" {
					continue
				}
				meta, err = e.readTableMetadata(ctx, pair.Source, event.Schema, event.Table)
				if err != nil {
					return nil, err
				}
				projection, err = meta.definition.Projection(meta.definition.Columns())
				if err != nil {
					return nil, err
				}
				break
			}
			rows, err := db.QueryContext(ctx, "SELECT "+projection+" FROM "+table+" WHERE "+where, args...)
			if err != nil {
				return nil, newTableOperationError("source row reread failed", err, pair.Source.Id, event.Schema, event.Table)
			}
			names, err := rows.Columns()
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			columnKinds, typeErr := rows.ColumnTypes()
			if typeErr != nil {
				_ = rows.Close()
				return nil, typeErr
			}
			for i, column := range columnKinds {
				meta.definition.LearnDatabaseType(names[i], column.DatabaseTypeName())
			}
			if !rows.Next() {
				readErr := rows.Err()
				_ = rows.Close()
				if readErr != nil {
					return nil, newDatabaseOperationError("source row reread interrupted", readErr)
				}
				if !primaryKeyChanged(event) && (event.Remedy || e.config.Pipeline.Parameters.SkipNoRow) {
					e.extractSkipped++
					slog.Warn("source missing row skipped", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("pair_id", event.PairId))
					continue
				}
				if !primaryKeyChanged(event) {
					return nil, errors.New("source row no longer exists during reread")
				}
				// Preserve a changed primary key event so its old target key is moved
				// before the following delete, even when the new source key is gone.
			} else {
				vals := make([]any, len(names))
				ptrs := make([]any, len(names))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err = rows.Scan(ptrs...); err != nil {
					_ = rows.Close()
					return nil, err
				}
				after, decodeErr := meta.definition.DecodeSQLRow(names, vals)
				if decodeErr != nil {
					_ = rows.Close()
					return nil, decodeErr
				}
				_ = rows.Close()
				event.After = after
				event.Columns = names
			}
		}
		processed, keep, processErr := e.processLua(ctx, event)
		if processErr != nil {
			return nil, processErr
		}
		if !keep {
			e.extractSkipped++
			continue
		}
		out = append(out, processed)
	}
	return out, nil
}

func (e *Engine) transformRows(ctx context.Context, events []*datav1alpha1.RowEvent) ([]*datav1alpha1.RowEvent, error) {
	out := make([]*datav1alpha1.RowEvent, 0, len(events))
	// Metadata belongs only to this transform invocation. A later batch must
	// observe target schema changes rather than reuse a worker-wide snapshot.
	metadata := make(map[targetColumnMetadataKey]map[string]string)
	selected := make(map[ddlTable]string)
	for _, event := range events {
		event = iproto.CloneMessage(event)
		pair, found := e.findPair(event.PairId)
		if !found {
			return nil, errors.New("event refers to unknown pair")
		}
		if err := e.validateSourcePair(event, selected); err != nil {
			return nil, err
		}
		if event.Kind == "ddl" {
			clear(metadata)
			converted, err := e.transformDDL(event, pair)
			if err != nil {
				return nil, err
			}
			out = append(out, converted)
			continue
		}
		scheme, table, err := e.mappings[pair.Pair.Id].MapNames(event.Schema, event.Table)
		if err != nil {
			return nil, err
		}
		event.Schema = scheme
		event.Table = table
		if strings.HasPrefix(strings.ToLower(table), "xdts_") {
			return nil, errors.New("mapped table uses reserved xdts prefix")
		}
		if _, err := qualifiedTableName(event.Schema, event.Table); err != nil {
			return nil, err
		}
		event, err = e.mappings[pair.Pair.Id].MapColumns(event)
		if err != nil {
			return nil, err
		}

		event, err = e.transformTarget(ctx, event, pair.Target, metadata)
		if err != nil {
			return nil, err
		}
		out = append(out, event)
	}
	return out, nil
}

// rowUnit is one step in loading the rows of a source transaction: a DDL statement, or the rows
// that are for one target. batch is what the records of the step are named after, before the
// epoch and the target are mixed in, see recordIdentity.
type rowUnit struct {
	source *corev1alpha1.DataSource
	batch  string
	ddl    bool
	events []*datav1alpha1.RowEvent
}

// rowUnits splits the rows of a source transaction into the steps that loadRows takes, in the
// order it takes them. It reads and changes nothing, so that what loadRows will keep records of
// can be known before it keeps any, see retain.
func (e *Engine) rowUnits(batchID string, events []*datav1alpha1.RowEvent) ([]rowUnit, error) {
	if len(events) > 0 && events[0].Kind == "ddl" {
		units := make([]rowUnit, 0, len(events))
		for _, event := range events {
			if event.Kind != "ddl" {
				return nil, errors.New("ddl batch must not contain row events")
			}
			pair, found := e.findPair(event.PairId)
			if !found {
				return nil, errors.New("row event refers to unknown pair")
			}
			units = append(units, rowUnit{source: pair.Target, batch: ddlBatchIdentity(batchID, event.PairId), ddl: true, events: []*datav1alpha1.RowEvent{event}})
		}
		return units, nil
	}
	for _, event := range events {
		if event.Kind == "ddl" {
			return nil, errors.New("ddl batch must not contain row events")
		}
	}
	group := make(map[string][]*datav1alpha1.RowEvent)
	sources := make(map[string]*corev1alpha1.DataSource)
	for _, event := range events {
		pair, found := e.findPair(event.PairId)
		if !found {
			return nil, errors.New("row event refers to unknown pair")
		}
		group[pair.Target.Id] = append(group[pair.Target.Id], event)
		sources[pair.Target.Id] = pair.Target
	}
	ids := make([]string, 0, len(group))
	for id := range group {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	units := make([]rowUnit, 0, len(ids))
	for _, id := range ids {
		units = append(units, rowUnit{source: iproto.CloneMessage(sources[id]), batch: batchID, events: group[id]})
	}
	return units, nil
}

// recordIdentity is what the receipt and the intent of a step, or its DDL journal and its DDL skip
// record, are named after: the target and the position epoch mixed into the batch of the step.
func (e *Engine) recordIdentity(source *corev1alpha1.DataSource, batch string) string {
	return sqlReceiptIdentity(source, e.config.Pipeline.Parameters.PositionEpoch, batch)
}

func (e *Engine) loadRows(ctx context.Context, batchID string, events []*datav1alpha1.RowEvent) error {
	units, err := e.rowUnits(batchID, events)
	if err != nil {
		return err
	}
	for _, unit := range units {
		if unit.ddl {
			err = e.loadDDL(ctx, unit.batch, unit.events[0], unit.source)
		} else {
			err = e.loadTarget(ctx, unit.source, e.recordIdentity(unit.source, unit.batch), unit.events)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// maxStatementPlaceholders is how many parameters MySQL accepts in one prepared
// statement. The server counts them in 16 bits and refuses more with error 1390.
const maxStatementPlaceholders = 65535

// loadTarget applies one target transaction. A configured MySQL receipt is
// committed alongside the rows. The SQLite intent and receipt recover work
// started by the legacy loader.
func (e *Engine) loadTarget(ctx context.Context, source *corev1alpha1.DataSource, receiptID string, events []*datav1alpha1.RowEvent) error {
	var receipt batchReceipt
	found, err := e.loadRecord("receipt", receiptID, &receipt)
	if err != nil {
		return newDatabaseOperationError("target receipt read failed", err)
	}
	if found {
		return e.recordReceiptResult(receipt, events)
	}
	atomicReceipt, err := e.mysqlReceipt(source, receiptID)
	if err != nil {
		return err
	}
	rate := e.config.Pipeline.Parameters.MaxWriteQps
	if e.transactionWriteBurst && !e.config.LoopProtected {
		// Reserve burst capacity before taking a connection or locks.
		ctx, err = e.reserveTransactionWrites(ctx, rate, len(events))
		if err != nil {
			return err
		}
	} else if e.limits != nil && rate > 0 {
		// Strict mode pays the previous transaction's outstanding delay up front.
		if delay := time.Until(e.limits.writes.next); delay > 0 && !waitFor(ctx, delay) {
			return ctx.Err()
		}
	}
	if e.config.LoopProtected {
		return e.loadTracked(ctx, source, receiptID, events, atomicReceipt)
	}
	keyless := slices.ContainsFunc(events, func(r *datav1alpha1.RowEvent) bool { return len(r.Keys) == 0 })
	skipRows := e.config.Pipeline.Parameters.SkipLoadException
	skipNoRow := e.config.Pipeline.Parameters.SkipNoRow
	policy := e.config.Pipeline.Parameters.ConflictPolicy
	replayed := false
	var intent batchIntent
	if !skipRows {
		if replayed, err = e.loadRecord("intent", receiptID, &intent); err != nil {
			return newDatabaseOperationError("target intent read failed", err)
		}
		if replayed {
			// Only the original legacy attempt can explain its unknown commit.
			atomicReceipt = nil
			if intent.Moves == nil {
				policy = replayConflictPolicy(policy)
			}
			slog.Warn("target batch replayed, commit outcome unknown", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", receiptID), slog.Int64("intent_at", intent.At))
		}
	}
	db, err := e.databases.Open(source)
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return newDatabaseOperationError("target connection failed", err)
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return newDatabaseOperationError("target transaction start failed", err)
	}
	defer tx.Rollback()
	var receiptTx receiptQueries
	if atomicReceipt != nil {
		receiptTx = txReceiptQueries(tx)
		origin := e.atomicReceiptOrigin(receiptID, events)
		if !origin.validFor(source.Id) {
			return errReceiptOrigin
		}
		receipt, found, err := atomicReceipt.claim(ctx, receiptTx, origin, events)
		if err != nil {
			return err
		}
		if found {
			return e.recordReceiptResult(receipt, events)
		}
	}
	// A move may have been completed by an INSERT, which cannot safely be
	// repeated or absorbed until we know which side of COMMIT we are on.
	var moves *movedRowIntent
	if atomicReceipt == nil && !skipRows && (keyless || intent.Moves != nil || policy == "OVERWRITE" || policy == "LUA" || policy == "ERROR" || policy == "STRICT" || slices.ContainsFunc(events, func(event *datav1alpha1.RowEvent) bool {
		return canInsertMovedRow(event, skipNoRow)
	})) {
		if replayed && intent.Moves == nil {
			_ = tx.Rollback()
			return errors.New("target intent lacks moved row state, verify target before confirming")
		}
		state, readErr := movedRowState(ctx, tx, events)
		if readErr != nil {
			_ = tx.Rollback()
			return readErr
		}
		if replayed {
			switch state {
			case intent.Moves.After:
				// The earlier commit took effect. Repeating a prefix could restore
				// a row deleted or moved away by a later event.
				if err = tx.Commit(); err != nil {
					return newDatabaseOperationError("target verification commit failed", err)
				}
				if err = e.saveReceipt(ctx, receiptID, batchReceipt{}); err != nil {
					return newDatabaseOperationError("target receipt write failed", err)
				}
				e.loadedEvents = append(e.loadedEvents, events...)
				return nil
			case intent.Moves.Before:
				// The earlier attempt rolled back. Use the original conflict
				// policy and require the same inserts and final state.
			default:
				_ = tx.Rollback()
				return errors.New("target moved row state differs from both sides of commit, verify target before confirming")
			}
		}
		moves = &movedRowIntent{Before: state}
	}
	var skippedRows []int
	groupSize := int(e.config.Pipeline.Parameters.LoadBatchSize)
	if groupSize <= 0 {
		groupSize = 50
	}
	var targetSkipped int64
	absorbed := 0
	inserted := 0
	targetLoaded := make([]*datav1alpha1.RowEvent, 0, len(events))
	// database/sql closes transaction statements on commit and rollback.
	// Bound server handles even when every row has a different shape.
	statements := make(map[string]*sql.Stmt)
	run := func(query string, args []any) (sql.Result, error) {
		statement := statements[query]
		if statement == nil {
			if len(statements) >= 64 {
				if err := e.beforeWrite(ctx); err != nil {
					return nil, err
				}
				return tx.ExecContext(ctx, query, args...)
			}
			prepared, err := tx.PrepareContext(ctx, query)
			if err != nil {
				return nil, err
			}
			statement = prepared
			statements[query] = statement
		}
		if err := e.beforeWrite(ctx); err != nil {
			return nil, err
		}
		return statement.ExecContext(ctx, args...)
	}
	for begin, end := 0, 0; begin < len(events); begin = end {
		end = groupEnd(events, begin, groupSize)
		chunk := events[begin:end]
		if !skipRows {
			combined, args, combineErr := buildInsertGroup(chunk, policy, e.config.Channel.SyncMode)
			if combineErr != nil {
				_ = tx.Rollback()
				return combineErr
			}
			if combined != "" {
				if err = e.beforeWrite(ctx); err != nil {
					_ = tx.Rollback()
					return err
				}
				if _, err = tx.ExecContext(ctx, combined, args...); err != nil {
					_ = tx.Rollback()
					return newTableOperationError("target grouped row write failed", err, source.Id, chunk[0].Schema, chunk[0].Table)
				}
				targetLoaded = append(targetLoaded, chunk...)
				continue
			}
		}
		for offset, event := range chunk {
			query, args, buildErr := buildRowDML(event, policy, e.config.Channel.SyncMode)
			if buildErr != nil {
				_ = tx.Rollback()
				return buildErr
			}
			if query == "" {
				targetLoaded = append(targetLoaded, event)
				continue
			}
			if skipRows {
				if _, err = tx.ExecContext(ctx, "SAVEPOINT xdts_row"); err != nil {
					_ = tx.Rollback()
					return newDatabaseOperationError("target row savepoint failed", err)
				}
			}
			var result sql.Result
			result, err = run(query, args)
			if err != nil && Classify(err) == CodeConflict && (policy == "IGNORE" || policy == "OVERWRITE" || policy == "LUA") {
				ignored, resolveErr := e.resolveDuplicate(ctx, event, err, func(query string, args []any, n int) ([]any, error) {
					return scanConflict(n, tx.QueryRowContext(ctx, query, args...).Scan)
				}, func(q string, args []any) error { _, err := run(q, args); return err })
				if resolveErr != nil {
					_ = tx.Rollback()
					return conflictFailure(resolveErr)
				}
				if ignored {
					skippedRows = append(skippedRows, begin+offset)
					targetSkipped++
				} else {
					targetLoaded = append(targetLoaded, event)
				}
				continue
			}
			moved := false
			if err == nil && event.Kind == "update" && (!replayed || moves != nil) {
				if count, countErr := result.RowsAffected(); countErr == nil && count == 0 {
					insert, insertArgs, ok, insertErr := movedRowInsert(ctx, tx, event, skipNoRow, policy, e.config.Channel.SyncMode)
					if insertErr != nil {
						_ = tx.Rollback()
						return insertErr
					}
					if ok {
						// The update changed nothing, so there is nothing to undo if this fails.
						moved = true
						result, err = run(insert, insertArgs)
					}
				}
			}
			if err != nil {
				code, allowed := skippableRowErrorCode(err)
				if !skipRows || !allowed || ctx.Err() != nil {
					_ = tx.Rollback()
					return newTableOperationError("target row write failed", err, source.Id, event.Schema, event.Table)
				}
				if _, err = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT xdts_row"); err != nil {
					_ = tx.Rollback()
					return newDatabaseOperationError("target row savepoint rollback failed", err)
				}
				skippedRows = append(skippedRows, begin+offset)
				slog.Warn("target row skipped", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", receiptID), slog.Int("row_index", begin+offset), slog.String("reason_code", code))
				targetSkipped++
				continue
			}
			if moved {
				if moves != nil {
					moves.Inserted = append(moves.Inserted, begin+offset)
				}
				inserted++
			} else if event.Kind == "update" {
				count, countErr := result.RowsAffected()
				if skipRows && countErr == nil && count == 0 {
					// Nothing was changed, so there is nothing to roll back. The row is most
					// likely one whose insert was skipped, and an update of it, like that
					// insert, is what skip_load_exception is there to let pass: stopping here
					// would stop the pipeline for good, as the batch comes back every time.
					skippedRows = append(skippedRows, begin+offset)
					slog.Warn("target row skipped", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", receiptID), slog.Int("row_index", begin+offset), slog.String("reason_code", skipReasonUpdateNoRow))
					targetSkipped++
					continue
				}
				if replayed && moves == nil && countErr == nil && count == 0 {
					// The row is gone because a later event of this batch removed or moved it,
					// and the earlier attempt, which committed, did that too.
					absorbed++
					targetLoaded = append(targetLoaded, event)
					continue
				}
				if countErr != nil || count == 0 {
					_ = tx.Rollback()
					return errors.New("target update matched no row")
				}
			}
			targetLoaded = append(targetLoaded, event)
		}
	}

	if moves != nil {
		if moves.After, err = movedRowState(ctx, tx, events); err != nil {
			_ = tx.Rollback()
			return err
		}
		if replayed && (moves.After != intent.Moves.After || !slices.Equal(moves.Inserted, intent.Moves.Inserted)) {
			_ = tx.Rollback()
			return errors.New("replayed target moved rows do not match the intended result")
		}
	}

	// Every statement has run: from here a failure to commit leaves the outcome unknown, and
	// the intent says so to the attempt that follows. A batch that is loaded again already
	// has one.
	if atomicReceipt != nil {
		if err := atomicReceipt.saveSkipped(ctx, receiptTx, skippedRows); err != nil {
			return err
		}
	} else if !skipRows && !replayed {
		if err = e.saveIntent(receiptID, moves); err != nil {
			_ = tx.Rollback()
			return newDatabaseOperationError("target intent write failed", err)
		}
	}
	if err = tx.Commit(); err != nil {
		return newDatabaseOperationError("target transaction commit failed", err)
	}
	e.observeCommit(events)
	if absorbed > 0 {
		slog.Warn("replayed batch absorbed updates that matched no row", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", receiptID), slog.Int("rows", absorbed))
	}
	if inserted > 0 {
		slog.Warn("updates of rows missing at the target written as inserts", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", receiptID), slog.Int("rows", inserted))
	}
	if atomicReceipt == nil {
		if err = e.saveReceipt(ctx, receiptID, batchReceipt{Skipped: skippedRows}); err != nil {
			return newDatabaseOperationError("target receipt write failed", err)
		}
	}
	e.loadSkipped += targetSkipped
	e.loadedEvents = append(e.loadedEvents, targetLoaded...)
	return nil
}

func (e *Engine) recordReceiptResult(receipt batchReceipt, events []*datav1alpha1.RowEvent) error {
	skipped := make(map[int]bool, len(receipt.Skipped))
	for _, index := range receipt.Skipped {
		if index < 0 || index >= len(events) {
			return errors.New("target skip journal read failed")
		}
		skipped[index] = true
	}
	e.loadSkipped += int64(len(skipped))
	for index, event := range events {
		if !skipped[index] {
			e.loadedEvents = append(e.loadedEvents, event)
		}
	}
	return nil
}

// Option customizes an Engine at construction time.
type Option func(*engineOptions)

type engineOptions struct {
	store                 Store
	retention             *Retention
	sqlBudget             *database.Budget
	transactionWriteBurst bool
}

// WithSQLBudget shares the node's datasource connection limit with this worker.
func WithSQLBudget(budget *database.Budget) Option {
	return func(options *engineOptions) { options.sqlBudget = budget }
}

// New validates and copies the configuration for a single pipeline worker.
// Execution records are kept in the store supplied by WithStore; without one
// the engine can still extract and transform but refuses to load.
func New(cfg *runtimev1alpha1.PipelineConfig, options ...Option) (*Engine, error) {
	config := cfg.DeepCopy()
	mappings, luaProcessors, err := compileConfiguration(config)
	if err != nil {
		return nil, err
	}
	rules, err := mapping.NewRules(mappings)
	if err != nil {
		return nil, err
	}
	var settings engineOptions
	for _, option := range options {
		option(&settings)
	}
	connections, err := database.New(newDatabaseOperationError, settings.sqlBudget)
	if err != nil {
		return nil, err
	}
	return &Engine{
		limits:                &limits{},
		transactionWriteBurst: settings.transactionWriteBurst,
		config:                config,
		databases:             connections,
		mappings:              mappings,
		sourceRules:           rules,
		luaProcessors:         luaProcessors,
		store:                 settings.store,
		retention:             settings.retention,
		receiptRetry:          defaultReceiptRetry(),
	}, nil
}

// Validate checks pipeline options, data sources, mappings and Lua scripts.
func Validate(cfg *runtimev1alpha1.PipelineConfig) error {
	_, _, err := compileConfiguration(cfg)
	return err
}

func compileConfiguration(cfg *runtimev1alpha1.PipelineConfig) (map[string]*mapping.Pair, map[string]*script.Processor, error) {
	if cfg == nil || cfg.Pipeline == nil || cfg.Channel == nil || cfg.Pipeline.Parameters == nil {
		return nil, nil, errors.New("pipeline, channel and parameters are required")
	}
	p := cfg.Pipeline.Parameters
	if p.MaxEventsPerSecond < 0 || p.MaxWriteQps < 0 || p.MaxEventsPerSecond > 1e9 || p.MaxWriteQps > 1e9 {
		return nil, nil, errors.New("invalid pipeline rate limit")
	}
	if p.FullColumnMatch && (!strings.EqualFold(cfg.Channel.SyncMode, "ROW") || strings.EqualFold(cfg.Channel.SyncConsistency, "MEDIA") || p.SkipLoadException || p.SkipNoRow) {
		return nil, nil, errors.New("full column matching requires ROW images without reread or skip")
	}
	if p.FullsyncMode != "" && p.FullsyncMode != "segmented_replay" && p.FullsyncMode != "consistent_snapshot" || p.PendingMaxBytes < 0 || p.FullsyncRowsPerSecond < 0 {
		return nil, nil, errors.New("invalid full sync mode, queue size or rate")
	}
	if p.FullsyncMode == "consistent_snapshot" && (cfg.Channel.SyncConsistency == "MEDIA" || p.SkipLoadException || p.SkipSelectException || p.SkipDdlException || p.DryRun) {
		return nil, nil, errors.New("consistent snapshot requires direct row images and strict delivery")
	}
	mappings := make(map[string]*mapping.Pair, len(cfg.Pairs))
	luaProcessors := make(map[string]*script.Processor)
	if cfg.Pipeline.Parameters.LoadBatchSize < 0 || cfg.Pipeline.Parameters.LoadBatchSize > 100000 || cfg.Pipeline.Parameters.BatchSize < 0 || cfg.Pipeline.Parameters.BatchSize > 100000 {
		return nil, nil, errors.New("batch size is outside supported bounds")
	}
	// The parallelism sizes the batches in flight of a selector; zero means one, as the Manager
	// writes it. The bound is the Manager's, checked here as well because this is what the Node
	// runs with, and a count below zero is an allocation that panics.
	if cfg.Pipeline.Parameters.Parallelism < 0 || cfg.Pipeline.Parameters.Parallelism > 128 {
		return nil, nil, errors.New("parallelism is outside supported bounds")
	}
	if cfg.Channel.RemedyDelaySeconds < 0 || cfg.Channel.RemedyDelaySeconds > 86400 {
		return nil, nil, errors.New("remedy delay must be between 0 and 86400 seconds")
	}
	mode := strings.ToUpper(cfg.Channel.SyncMode)
	if mode != "" && mode != "FIELD" && mode != "ROW" {
		return nil, nil, errors.New("unsupported sync mode")
	}
	consistency := strings.ToUpper(cfg.Channel.SyncConsistency)
	if consistency != "" && consistency != "BASE" && consistency != "MEDIA" && consistency != "STORE" {
		return nil, nil, errors.New("unsupported sync consistency")
	}
	selector := strings.ToLower(cfg.Pipeline.Parameters.SelectorMode)
	if selector != "" && selector != "binlog" {
		return nil, nil, errors.New("unsupported selector mode")
	}
	for _, pair := range cfg.Pairs {
		if pair == nil || pair.Pair == nil || pair.Source == nil || pair.Target == nil || pair.Pair.SourceTable == nil || pair.Pair.TargetTable == nil {
			return nil, nil, errors.New("mapping tables and endpoints are required")
		}
		if err := validateZones(pair.Source, pair.Target); err != nil {
			return nil, nil, err
		}
		if p.ConflictPolicy == "LUA" && pair.Script == nil {
			return nil, nil, errors.New("LUA conflict policy requires a script on every mapping")
		}
		if pair.Pair.PullWeight < 0 || pair.Pair.PushWeight < 0 {
			return nil, nil, errors.New("pair weight is outside supported bounds")
		}
		plan, err := mapping.New(pair.Pair)
		if err != nil {
			return nil, nil, err
		}
		if _, exists := mappings[pair.Pair.Id]; exists {
			return nil, nil, errors.New("duplicate mapping identity")
		}
		mappings[pair.Pair.Id] = plan
		if strings.HasPrefix(strings.ToLower(pair.Pair.SourceTable.Name), "xdts_") || strings.HasPrefix(strings.ToLower(pair.Pair.TargetTable.Name), "xdts_") {
			return nil, nil, errors.New("media name uses reserved xdts prefix")
		}
		if !metav1.ValidID(pair.Pair.Id) {
			return nil, nil, errors.New("invalid pair identity")
		}

	}
	if _, err := mapping.NewRules(mappings); err != nil {
		return nil, nil, err
	}
	if err := cfg.ValidateScripts(); err != nil {
		return nil, nil, err
	}
	for _, pair := range cfg.Pairs {
		if pair.Script == nil {
			continue
		}
		luaProcessor, err := script.New(pair.Script, sqlvalue.Codec{})
		if err != nil {
			return nil, nil, err
		}
		if luaProcessor != nil {
			luaProcessors[pair.Pair.Id] = luaProcessor
		}
	}
	return mappings, luaProcessors, nil
}

func qualifiedTableName(schema, table string) (string, error) {
	if !metav1.ValidIdentifier(table) || (schema != "" && !metav1.ValidIdentifier(schema)) {
		return "", errors.New("invalid database identifier")
	}
	name := "`" + table + "`"
	if schema != "" {
		name = "`" + schema + "`." + name
	}
	return name, nil
}

func targetName(source, target string) string {
	if target == "" || target == "*" {
		return source
	}
	return target
}

func buildPrimaryKeyPredicate[V any](keys []string, row map[string]V, columnKinds map[string]string) (string, []any, error) {
	parts := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys))
	for _, key := range keys {
		column, err := sqlvalue.QuoteColumn(key)
		if err != nil {
			return "", nil, err
		}
		value, ok := row[key]
		if !ok {
			return "", nil, errors.New("missing or null primary key value")
		}
		v, err := (sqlvalue.Codec{}).Normalize(value, columnKinds[key])
		if err != nil {
			return "", nil, errors.New("invalid encoded primary key value")
		}
		if v == nil {
			return "", nil, errors.New("missing or null primary key value")
		}
		args = append(args, v)
		parts = append(parts, column+" = ?")
	}
	if len(parts) == 0 {
		return "", nil, errors.New("empty primary key")
	}
	return strings.Join(parts, " AND "), args, nil
}

func sortedColumnNames(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func buildRowDML(event *datav1alpha1.RowEvent, policy, syncMode string) (string, []any, error) {
	event = iproto.CloneMessage(event)
	event.Kind = strings.ToLower(event.Kind)
	policy = strings.ToLower(policy)
	if policy == "strict" {
		policy = "error"
	}
	table, err := qualifiedTableName(event.Schema, event.Table)
	if err != nil {
		return "", nil, err
	}
	convert := func(values map[string]*valuev1alpha1.SQLValue) (map[string]any, error) {
		result := make(map[string]any, len(values))
		for k, v := range values {
			result[k], err = (sqlvalue.Codec{}).Normalize(v, event.ColumnKinds[k])
			if err != nil {
				return nil, errors.New("invalid encoded column value")
			}
		}
		return result, nil
	}
	after, err := convert(event.After)
	if err != nil {
		return "", nil, err
	}
	before, err := convert(event.Before)
	if err != nil {
		return "", nil, err
	}
	predicate := func(values map[string]any) (string, []any, error) {
		if len(event.Keys) > 0 {
			return buildPrimaryKeyPredicate(event.Keys, values, event.ColumnKinds)
		}
		where, args, err := matchAll(event.Columns, values, event.ColumnKinds)
		return where + " LIMIT 1", args, err
	}
	if event.Kind == "delete" {
		where, args, err := predicate(before)
		return "DELETE FROM " + table + " WHERE " + where, args, err
	}
	if event.Kind == "update" && policy == "upsert" && strings.EqualFold(syncMode, "ROW") {
		sameKey := len(event.Keys) > 0
		for _, key := range event.Keys {
			old, oldOK := before[key]
			current, currentOK := after[key]
			if !oldOK || !currentOK || !reflect.DeepEqual(old, current) {
				sameKey = false
				break
			}
		}
		if sameKey {
			event.Kind = "insert"
			return buildRowDML(event, "upsert", syncMode)
		}
	}
	if event.Kind == "update" {
		keys := before
		if len(keys) == 0 && len(event.Keys) > 0 {
			keys = after
		}
		where, keyargs, err := predicate(keys)
		if err != nil {
			return "", nil, err
		}
		names := sortedColumnNames(after)
		parts := make([]string, 0, len(names))
		args := make([]any, 0, len(names)+len(keyargs))
		for _, name := range names {
			if strings.EqualFold(syncMode, "FIELD") {
				if old, exists := before[name]; exists && reflect.DeepEqual(old, after[name]) && !row.ContainsColumn(event.UpdatedColumns, name) {
					continue
				}
			}
			column, err := sqlvalue.QuoteColumn(name)
			if err != nil {
				return "", nil, err
			}
			args = append(args, after[name])
			parts = append(parts, column+" = ?")
		}
		if len(parts) == 0 {
			return "", nil, nil
		}
		args = append(args, keyargs...)
		return "UPDATE " + table + " SET " + strings.Join(parts, ",") + " WHERE " + where, args, nil
	}
	if event.Kind != "insert" {
		return "", nil, errors.New("unsupported row event type")
	}
	names := sortedColumnNames(after)
	if len(names) == 0 {
		return "", nil, errors.New("insert has no columns")
	}
	quoted := make([]string, 0, len(names))
	marks := make([]string, 0, len(names))
	args := make([]any, 0, len(names))
	for _, name := range names {
		column, err := sqlvalue.QuoteColumn(name)
		if err != nil {
			return "", nil, err
		}
		quoted = append(quoted, column)
		args = append(args, after[name])
		marks = append(marks, "?")
	}
	query := "INSERT INTO " + table + " (" + strings.Join(quoted, ",") + ") VALUES (" + strings.Join(marks, ",") + ")"
	switch policy {
	case "ignore", "overwrite", "lua":
		// Only duplicate-key errors enter conflict handling.
	case "update", "upsert":
		updates := make([]string, 0, len(quoted))
		for _, column := range quoted {
			updates = append(updates, column+"=VALUES("+column+")")
		}
		query += " ON DUPLICATE KEY UPDATE " + strings.Join(updates, ",")
	case "", "error":
	default:
		return "", nil, errors.New("unsupported conflict policy")
	}
	return query, args, nil
}

// groupEnd returns where the group of events that starts at begin ends. A group holds at
// most size events, and fewer when its rows, written as one INSERT, would take the
// statement over the limit on placeholders: LoadBatchSize can be set far above what wide
// rows allow, and a group the server refuses is refused again on every attempt. A group
// has at least one event, so that a batch always advances.
func groupEnd(events []*datav1alpha1.RowEvent, begin, size int) int {
	first := events[begin]
	end, placeholders := begin, 0
	for end < len(events) && end-begin < size {
		if end > begin && !sameInsertRun(first, events[end]) {
			break
		}
		width := len(events[end].After)
		if end > begin && placeholders+width > maxStatementPlaceholders {
			break
		}
		placeholders += width
		end++
	}
	return end
}

// replayConflictPolicy is the conflict policy under which a batch is loaded again when the
// target may hold it already. An insert that finds the row that the earlier attempt wrote
// must not stop the batch for good, so a policy that refuses it is replaced by one that
// writes the row again; the others let it pass as they are.
func replayConflictPolicy(policy string) string {
	switch strings.ToLower(policy) {
	case "", "error", "strict":
		return "upsert"
	}
	return policy
}
