package database

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// A node process may have many workers, each with several private pools.
// Freeze the budget before node bootstrap; changing it requires a restart.
var processBudget = sync.OnceValues(func() (*connectionBudget, error) {
	return parseBudget(os.Getenv("DTS_NODE_SQL_MAX_OPEN"))
})

func parseBudget(raw string) (*connectionBudget, error) {
	if raw == "" {
		return nil, nil
	}
	n, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || n == 1 {
		return nil, errors.New("DTS_NODE_SQL_MAX_OPEN must be 0 or an integer between 2 and 65535")
	}
	if n == 0 {
		return nil, nil
	}
	return &connectionBudget{slots: make(chan struct{}, n), sourceSessions: make(chan struct{}, n-1)}, nil
}

// SQLConnectionLimit validates the node setting before opening any storage.
func SQLConnectionLimit() (int, error) {
	budget, err := processBudget()
	if budget == nil {
		return 0, err
	}
	return cap(budget.slots), nil
}

type connectionBudget struct {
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

func (b *connectionBudget) dial(ctx context.Context, network, address string) (net.Conn, error) {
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
	budget *connectionBudget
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
