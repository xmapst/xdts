package database

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// ValidateBudgetLimit checks the node's datasource connection limit.
func ValidateBudgetLimit(limit int64) error {
	if limit != 0 && (limit < 2 || limit > 65535) {
		return errors.New("spec.node.sqlMaxOpen must be 0 or an integer between 2 and 65535")
	}
	return nil
}

// NewBudget constructs the shared limit for a node's datasource pools.
// Zero disables the limit.
func NewBudget(limit int64) (*Budget, error) {
	if err := ValidateBudgetLimit(limit); err != nil {
		return nil, err
	}
	if limit == 0 {
		return nil, nil
	}
	return &Budget{slots: make(chan struct{}, limit), sourceSessions: make(chan struct{}, limit-1)}, nil
}

// Budget tracks datasource connections across a node's workers.
type Budget struct {
	slots                             chan struct{}
	sourceSessions                    chan struct{}
	waiting                           atomic.Int64
	waits, waitNs, timeouts, canceled atomic.Uint64
}

// ReserveSourceSession leaves room for a lease check, a snapshot lock or a
// target write while a source worker keeps its session across multiple steps.
// The caller closes the SQL session before releasing this reservation.
func (p *Pool) ReserveSourceSession(ctx context.Context, source *corev1alpha1.DataSource) (func(), error) {
	if p.budget == nil {
		return func() {}, nil
	}
	cfg, err := NewConfig(source)
	if err != nil {
		return nil, err
	}
	wait, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	select {
	case p.budget.sourceSessions <- struct{}{}:
		if err = wait.Err(); err != nil {
			<-p.budget.sourceSessions
			return nil, err
		}
		return func() { <-p.budget.sourceSessions }, nil
	case <-wait.Done():
		return nil, wait.Err()
	}
}

// The MySQL driver's dial context already includes the datasource timeout.
// Idle connections count too: briefly retain hot sessions, then yield capacity
// to other workers before the default dial timeout expires.
const budgetIdleTime = time.Second

func (b *Budget) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, network, address)
	if err != nil {
		<-b.slots
		return nil, err
	}
	// Config always uses TCP. Embed TCPConn so the driver can still perform
	// its syscall.Conn liveness check when reusing an idle connection.
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		conn.Close()
		<-b.slots
		return nil, errors.New("node SQL budget requires TCP")
	}
	return &budgetConn{TCPConn: tcp, budget: b}, nil
}

type budgetConn struct {
	*net.TCPConn
	budget *Budget
	once   sync.Once
	err    error
}

func (c *budgetConn) Close() error {
	c.once.Do(func() {
		c.err = c.TCPConn.Close()
		<-c.budget.slots
	})
	return c.err
}
