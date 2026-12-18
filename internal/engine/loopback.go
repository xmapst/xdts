package engine

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	meta "xdts.io/mysql/proto/meta/v1"
)

var errLoopUnavailable = errors.New("LOOP_CONTROL_UNAVAILABLE: exact transaction GTID tracking required")

const maxRouteLength = 256

func (e *Engine) routeTransaction(ctx context.Context, rows []*data.RowEvent, source, gtid, transaction string, committed time.Time, origin *receiptOrigin) ([]*data.RowEvent, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	path := []string{source}
	root := transaction
	if origin == nil && e.config.LoopProtected && rows[0].Kind != "ddl" {
		index, ok := e.store.(store.Provenance)
		if !ok || gtid == "" {
			return nil, errLoopUnavailable
		}
		deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		for {
			legacy, err := index.LookupOrigin(deadline, source, gtid)
			if errors.Is(err, store.ErrOriginPending) {
				if !waitFor(deadline, 20*time.Millisecond) {
					return nil, store.ErrOriginPending
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			if legacy != nil {
				origin = &receiptOrigin{Transaction: legacy.Transaction, Visited: legacy.Visited}
			}
			break
		}
	}
	if origin != nil {
		if slices.Contains(origin.Visited, e.config.Pipeline.TargetId) {
			e.loopFiltered++
			slog.Debug("loop transaction skipped", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("gtid", gtid), slog.Int("rows", len(rows)))
			return nil, nil
		}
		path = append(slices.Clone(origin.Visited), source)
		root = origin.Transaction
	}
	if len(path) > maxRouteLength {
		return nil, errLoopUnavailable
	}
	for _, r := range rows {
		r.TransactionId = transaction
		r.SourceGtid = gtid
		r.VisitedSources = path
		r.OriginTransactionId = root
		if !committed.IsZero() {
			r.CommittedAt = meta.Timestamp(committed)
		}
	}
	return rows, nil
}

func (e *Engine) loadTracked(ctx context.Context, source *core.DataSource, receipt string, rows []*data.RowEvent, atomicReceipt *mysqlReceipt) error {
	index, ok := e.store.(store.Provenance)
	if !ok || len(rows) == 0 || source.Id != e.config.Pipeline.TargetId {
		return errLoopUnavailable
	}
	first := rows[0]
	path := first.VisitedSources
	if len(path) == 0 {
		path = []string{e.config.Pipeline.SourceId}
	}
	if len(path) > maxRouteLength || path[len(path)-1] != e.config.Pipeline.SourceId || slices.Contains(path, source.Id) {
		return errLoopUnavailable
	}
	for _, r := range rows {
		if r.SourceGtid != first.SourceGtid || r.OriginTransactionId != first.OriginTransactionId || !slices.Equal(r.VisitedSources, first.VisitedSources) {
			return errLoopUnavailable
		}
	}
	root := first.OriginTransactionId
	if root == "" {
		root = receipt
	}
	o := store.Origin{Endpoint: source.Id, Receipt: receipt, Pipeline: e.config.Pipeline.Id, Node: e.config.Pairs[0].Source.NodeId, Transaction: root, Visited: path}
	conn, err := e.openTracked(ctx, source)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err = conn.Begin(); err != nil {
		return newDatabaseOperationError("target begin failed", err)
	}
	// Closing the dedicated session rolls back on every error before COMMIT.
	var receiptTx receiptQueries
	if atomicReceipt != nil {
		receiptTx = nativeReceiptQueries(conn)
		if err := requireReceiptInBinlog(ctx, conn, receiptTx, atomicReceipt.schema); err != nil {
			return err
		}
		origin := receiptOrigin{Transaction: root, Visited: path}
		if !origin.validFor(source.Id) {
			return errReceiptOrigin
		}
		result, found, err := atomicReceipt.claim(ctx, receiptTx, origin, rows)
		if err != nil {
			return err
		}
		if found {
			return e.recordReceiptResult(result, rows)
		}
	}
	wrote := false
	var skipped []int
	var applied []*data.RowEvent
	for i, r := range rows {
		if err = ctx.Err(); err != nil {
			return err
		}
		q, args, err := buildRowDML(r, e.config.Pipeline.Parameters.ConflictPolicy, e.config.Channel.SyncMode)
		if err != nil {
			return err
		}
		if q == "" {
			applied = append(applied, r)
			continue
		}
		if err = e.beforeWrite(ctx); err != nil {
			return err
		}
		result, err := conn.Execute(q, args...)
		if err != nil && Classify(err) == CodeConflict {
			ignored, resolveErr := e.resolveDuplicate(ctx, r, err, func(q string, args []any, n int) ([]any, error) {
				v, err := conn.Execute(q, args...)
				if err != nil {
					return nil, err
				}
				defer v.Close()
				if v.RowNumber() != 1 {
					return nil, nil
				}
				values := make([]any, n)
				for j := range values {
					x, err := v.GetValue(0, j)
					if err != nil {
						return nil, err
					}
					if raw, ok := x.([]byte); ok {
						x = slices.Clone(raw)
					}
					values[j] = x
				}
				return values, nil
			}, func(q string, args []any) error {
				if err := e.beforeWrite(ctx); err != nil {
					return err
				}
				v, err := conn.Execute(q, args...)
				if err != nil {
					return err
				}
				defer v.Close()
				if v.Warnings != 0 {
					return errors.New("TARGET_WARNING: unsafe overwrite")
				}
				return nil
			})
			if resolveErr != nil {
				return conflictFailure(resolveErr)
			}
			if ignored {
				skipped = append(skipped, i)
			} else {
				wrote = true
				applied = append(applied, r)
			}
			continue
		}
		if err != nil {
			return newTableOperationError("target row write failed", err, source.Id, r.Schema, r.Table)
		}
		count, warnings := result.AffectedRows, result.Warnings
		result.Close()
		if warnings != 0 {
			return errors.New("TARGET_WARNING: target rejected lossless write")
		}
		if count == 0 && r.Kind == "update" {
			if primaryKeyChanged(r) {
				return errors.New("target update matched no row")
			}
			check, params, err := rowLookup(r, "1")
			if err != nil {
				return err
			}
			result, err := conn.Execute(check, params...)
			if err != nil {
				return newDatabaseOperationError("target unchanged row check failed", err)
			}
			present := result.RowNumber() == 1
			result.Close()
			if !present {
				return errors.New("target update matched no row")
			}
		}
		wrote = wrote || count > 0
		applied = append(applied, r)
	}
	if atomicReceipt != nil {
		if err = atomicReceipt.saveSkipped(ctx, receiptTx, skipped); err != nil {
			return err
		}
		if err = conn.Commit(); err != nil {
			return newDatabaseOperationError("target transaction commit failed", err)
		}
		e.observeCommit(rows)
	} else if !wrote {
		if err = conn.Rollback(); err != nil {
			return newDatabaseOperationError("target rollback failed", err)
		}
		if err = e.saveReceipt(ctx, receipt, batchReceipt{Skipped: skipped}); err != nil {
			return err
		}
	} else {
		if err = index.ReserveOrigin(ctx, o); err != nil {
			return err
		}
		result, err := conn.Execute("COMMIT")
		if err != nil {
			return errors.Join(store.ErrOriginPending, newDatabaseOperationError("target transaction commit failed", err))
		}
		defer result.Close()
		e.observeCommit(rows)
		if result.SessionTracking == nil {
			return store.ErrOriginPending
		}
		if o.GTID, err = singleGTID(result.SessionTracking.GTID); err != nil {
			return store.ErrOriginPending
		}
		item := store.Item{Key: e.recordKey("receipt", receipt), Value: batchReceipt{Skipped: skipped}}
		// Once committed, a cancelled worker still has to release the durable fence.
		local, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		for attempt := 0; ; attempt++ {
			err = index.CompleteOrigin(local, o, item, e.recordKey("intent", receipt))
			if err == nil {
				break
			}
			if attempt >= 4 || !waitFor(local, 100*time.Millisecond<<attempt) {
				return errors.Join(store.ErrOriginPending, err)
			}
		}
		slog.Debug("target transaction recorded", slog.String("pipeline_id", o.Pipeline), slog.String("gtid", o.GTID))
	}
	e.loadSkipped += int64(len(skipped))
	e.loadedEvents = append(e.loadedEvents, applied...)
	return nil
}

// The OK packet must describe precisely one transaction, never an executed set.
func singleGTID(value string) (string, error) {
	set, err := mysql.ParseMysqlGTIDSet(value)
	if err != nil || set.IsEmpty() {
		return "", errLoopUnavailable
	}
	intervals, ok := set.(*mysql.MysqlGTIDSet)
	if !ok || len(*intervals) != 1 {
		return "", errLoopUnavailable
	}
	for _, tags := range *intervals {
		if len(tags) != 1 {
			return "", errLoopUnavailable
		}
		for _, parts := range tags {
			if len(parts) != 1 || parts[0].Start <= 0 || parts[0].Stop != parts[0].Start+1 {
				return "", errLoopUnavailable
			}
		}
	}
	canonical := set.String()
	return canonical, nil
}

// DML on cyclic edges uses go-mysql's native session to read OWN_GTID from
// the very same COMMIT response. sql.Tx.Commit discards that response.
func (e *Engine) openTracked(ctx context.Context, source *core.DataSource) (*client.Conn, error) {
	cfg, err := database.NewConfig(source)
	if err != nil {
		return nil, err
	}
	conn, err := e.databases.ConnectNative(ctx, cfg, func(c *client.Conn) error {
		c.ReadTimeout, c.WriteTimeout = cfg.ReadTimeout, cfg.WriteTimeout
		if cfg.TLSConfig == "true" {
			c.SetTLSConfig(&tls.Config{ServerName: source.Host, MinVersion: tls.VersionTLS12})
		}
		if cfg.Collation != "" {
			if err := c.SetCollation(cfg.Collation); err != nil {
				return err
			}
		}
		return c.SetCapability(mysql.CLIENT_SESSION_TRACK)
	})
	if err != nil {
		return nil, newDatabaseOperationError("target connection failed", err)
	}
	ready := false
	defer func() {
		if !ready {
			_ = conn.Close()
		}
	}()
	if err = conn.SetCharset(cfg.Params["charset"]); err != nil {
		return nil, newDatabaseOperationError("target charset setup failed", err)
	}
	if _, err = conn.Execute("SET SESSION time_zone = ?", strings.Trim(cfg.Params["time_zone"], "'")); err != nil {
		return nil, newDatabaseOperationError("target time zone setup failed", err)
	}
	if _, err = conn.Execute("SET SESSION session_track_gtids = 'OWN_GTID'"); err != nil {
		return nil, errLoopUnavailable
	}
	r, err := conn.Execute("SELECT @@global.gtid_mode, @@session.session_track_gtids, @@session.sql_log_bin, @@global.log_bin")
	if err != nil {
		return nil, errLoopUnavailable
	}
	defer r.Close()
	for i, want := range []string{"ON", "OWN_GTID", "1", "1"} {
		value, err := r.GetString(0, i)
		if err != nil || value != want {
			return nil, errLoopUnavailable
		}
	}
	ready = true
	return conn, nil
}

func transactionIdentity(pipeline, source, gtid, fallback string) string {
	if gtid == "" {
		return fallback
	}
	sum := sha256.Sum256([]byte(pipeline + "\x00" + source + "\x00" + gtid))
	return hex.EncodeToString(sum[:])
}
