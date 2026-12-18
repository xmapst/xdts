package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"log/slog"
	"sync"
	"time"

	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

const (
	// leaseCheckInterval is how often the monitor verifies ownership.
	leaseCheckInterval = time.Second
	// leaseCheckTimeout bounds one holder query on a pooled connection.
	leaseCheckTimeout = 2 * time.Second
	// leaseCheckAttempts is how many times a failed holder query is retried
	// before the lease is reported as unverifiable.
	leaseCheckAttempts   = 3
	leaseCheckRetryDelay = 200 * time.Millisecond
	// leaseKeepAliveInterval keeps the lock session from idling into wait_timeout.
	leaseKeepAliveInterval = 10 * time.Second
)

// errSourceOwnershipLost reports that the server no longer lists this lease's
// session as the lock holder.
var errSourceOwnershipLost = errors.New("source ownership lost")

// sourceLease holds the selector lock on a dedicated MySQL session. Check ownership through a
// different connection so a canceled query cannot discard the session and release the lock.
// Checkpoints remain in node storage.
type sourceLease struct {
	conn       *sql.Conn
	name       string
	pipelineID string
	connID     uint64

	// queryHolder returns IS_USED_LOCK(name) as seen from a pooled connection.
	queryHolder func(context.Context) (sql.NullInt64, error)
	// ping exercises the lock session.
	ping func(context.Context) error

	checkInterval     time.Duration
	keepAliveInterval time.Duration
	retryDelay        time.Duration

	// lock keeps ownership checks to one pooled connection at a time.
	lock sync.Mutex
}

func (e *Engine) acquireSourceLease(ctx context.Context) (*sourceLease, error) {
	db, err := e.databases.Open(e.config.Pairs[0].Source)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, newDatabaseOperationError("source election connection failed", err)
	}
	digest := sha256.Sum256([]byte(e.config.Channel.Id + "/" + e.config.Pipeline.Id))
	lease := &sourceLease{
		conn:              conn,
		name:              "xdts.select." + hex.EncodeToString(digest[:24]),
		pipelineID:        e.config.Pipeline.Id,
		checkInterval:     leaseCheckInterval,
		keepAliveInterval: leaseKeepAliveInterval,
		retryDelay:        leaseCheckRetryDelay,
	}
	lease.queryHolder = func(ctx context.Context) (holder sql.NullInt64, err error) {
		err = db.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", lease.name).Scan(&holder)
		return holder, err
	}
	lease.ping = conn.PingContext
	if err = conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&lease.connID); err != nil {
		conn.Close()
		return nil, newDatabaseOperationError("source election failed", err)
	}
	for {
		var acquired sql.NullInt64
		if err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", lease.name).Scan(&acquired); err != nil {
			conn.Close()
			return nil, newDatabaseOperationError("source election failed", err)
		}
		if acquired.Valid && acquired.Int64 == 1 {
			break
		}
		select {
		case <-ctx.Done():
			conn.Close()
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return lease, nil
}

// checkOwnership confirms with the server that this lease's session still holds
// the lock. A holder mismatch is final; failed queries are retried on fresh
// pooled connections, so one slow check does not report a loss.
func (l *sourceLease) checkOwnership(ctx context.Context) error {
	var failure error
	for attempt := 1; attempt <= leaseCheckAttempts; attempt++ {
		if attempt > 1 {
			select {
			case <-ctx.Done():
				return newDatabaseOperationError("source ownership check failed", ctx.Err())
			case <-time.After(l.retryDelay):
			}
		}
		holder, err := l.holder(ctx)
		if err == nil {
			if holder.Valid && uint64(holder.Int64) == l.connID {
				return nil
			}
			return errSourceOwnershipLost
		}
		failure = err
		if ctx.Err() != nil {
			break
		}
		slog.Warn("source ownership check retry", slog.String("pipeline_id", l.pipelineID), slog.Int("attempt", attempt), slog.Any("error", newDatabaseOperationError("source ownership check failed", err)))
	}
	return newDatabaseOperationError("source ownership check failed", failure)
}

func (l *sourceLease) holder(ctx context.Context) (sql.NullInt64, error) {
	l.lock.Lock()
	defer l.lock.Unlock()
	checkCtx, stop := context.WithTimeout(ctx, leaseCheckTimeout)
	defer stop()
	return l.queryHolder(checkCtx)
}

// watch verifies ownership every check interval and keeps the lock session
// alive until ctx ends. It returns nil when ctx ends first, otherwise the
// failure that made the lease unusable.
func (l *sourceLease) watch(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	failed := make(chan error, 1)
	var keepAlive sync.WaitGroup
	// Cancel before waiting: the keep-alive goroutine only exits on ctx.Done.
	defer func() { cancel(); keepAlive.Wait() }()
	keepAlive.Go(func() {
		ticker := time.NewTicker(l.keepAliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// No per-call timeout: an interrupted ping would discard the lock
				// session, and the driver's read timeout already bounds a hang.
				// Any failure while ctx is live means the session is gone.
				if err := l.ping(ctx); err != nil {
					if ctx.Err() == nil {
						failed <- newDatabaseOperationError("source lock session failed", err)
					}
					return
				}
			}
		}
	})
	ticker := time.NewTicker(l.checkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-failed:
			return err
		case <-ticker.C:
			if err := l.checkOwnership(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

func (l *sourceLease) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	l.conn.ExecContext(ctx, "SELECT RELEASE_LOCK(?)", l.name)
	l.conn.Close()
}

// RunSourceWithPending holds the source lease, emits any pending batch, and then
// streams binlog batches while checking lease ownership around every emission.
func (e *Engine) RunSourceWithPending(ctx context.Context, start *corev1alpha1.Position, pending *datav1alpha1.DataBatch, emit func(context.Context, *datav1alpha1.DataBatch) error) error {
	return e.runLeasedSource(ctx, start, pending, nil, emit)
}

// ReplayThrough reads committed transactions until the source position covers high.
// The final callback may contain only a position when the boundary has no mapped rows.
func (e *Engine) ReplayThrough(ctx context.Context, start *corev1alpha1.Position, high string, emit func(context.Context, *datav1alpha1.DataBatch) error) error {
	if high == "" || start.GetGtid() == "" {
		return errors.New("bounded replay requires a start position and an end GTID")
	}
	bound, err := newReplayWindow(high, start.GetGtid())
	if err != nil || !bound.active() {
		return err
	}
	return e.runLeasedSource(ctx, start, nil, bound, emit)
}

func (e *Engine) runLeasedSource(ctx context.Context, start *corev1alpha1.Position, pending *datav1alpha1.DataBatch, bound *replayWindow, emit func(context.Context, *datav1alpha1.DataBatch) error) error {
	if len(e.config.Pairs) == 0 {
		return errors.New("pipeline has no pairs")
	}
	release, err := e.databases.ReserveSourceSession(ctx, e.config.Pairs[0].Source)
	if err != nil {
		return newDatabaseOperationError("source election session unavailable", err)
	}
	defer release()
	lease, err := e.acquireSourceLease(ctx)
	if err != nil {
		return err
	}
	defer lease.close()
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	monitorDone := make(chan struct{})
	lost := make(chan error, 1)
	go func() {
		defer close(monitorDone)
		if err := lease.watch(workCtx); err != nil {
			lost <- err
			cancel()
		}
	}()
	defer func() { cancel(); <-monitorDone }()
	guardedEmit := func(batch *datav1alpha1.DataBatch) error {
		if err := lease.checkOwnership(workCtx); err != nil {
			return err
		}
		if err := emit(workCtx, batch); err != nil {
			return err
		}
		return lease.checkOwnership(workCtx)
	}
	if pending.GetId() != "" {
		if err = guardedEmit(pending); err != nil {
			return err
		}
		start = iproto.CloneMessage(pending.Position)
	}
	err = e.runSource(workCtx, start, bound, guardedEmit)
	select {
	case lostErr := <-lost:
		return lostErr
	default:
		return err
	}
}
