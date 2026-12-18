package database

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-sql-driver/mysql"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// ErrorFactory constructs sanitized diagnostics without consulting mutable worker state.
type ErrorFactory func(operation string, cause error) error

// Pool owns the SQL connections of one worker. Open and Close run only in that
// worker's execution context; separate workers create separate pools.
type Pool struct {
	connections map[string]*sql.DB
	error       ErrorFactory
	budget      *connectionBudget
}

// Open validates current source options before reusing or preparing its SQL handle.
// A prepared handle does not imply that the remote server is reachable or ready.
func (p *Pool) Open(source *corev1alpha1.DataSource) (*sql.DB, error) {
	cfg, err := NewConfig(source)
	if err != nil {
		return nil, err
	}
	if db := p.connections[source.Id]; db != nil {
		return db, nil
	}
	var db *sql.DB
	if p.budget == nil {
		db, err = sql.Open("mysql", cfg.FormatDSN())
	} else {
		// Parse exactly as sql.Open does: charset is a driver option, not a
		// session variable. Only attach the budget after DSN normalization.
		parsed, parseErr := mysql.ParseDSN(cfg.FormatDSN())
		if parseErr != nil {
			return nil, p.error("database initialization failed", parseErr)
		}
		parsed.DialFunc = p.budget.dial
		connector, initErr := mysql.NewConnector(parsed)
		if initErr != nil {
			return nil, p.error("database initialization failed", initErr)
		}
		db = sql.OpenDB(connector)
		db.SetConnMaxIdleTime(budgetIdleTime)
	}
	if err != nil {
		return nil, p.error("database initialization failed", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)
	p.connections[source.Id] = db
	return db, nil
}

// ConnectNative opens a dedicated SQL session for clients that consume MySQL
// protocol responses directly. The caller owns the connection and closes it.
func (p *Pool) ConnectNative(ctx context.Context, cfg *Config, options ...client.Option) (*client.Conn, error) {
	if p.budget == nil {
		return client.ConnectWithContext(ctx, cfg.Addr, cfg.User, cfg.Passwd, "", cfg.Timeout, options...)
	}
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		defer cancel()
		return p.budget.dial(ctx, network, address)
	}
	return client.ConnectWithDialer(ctx, cfg.Net, cfg.Addr, cfg.User, cfg.Passwd, "", dial, options...)
}

// Close closes every owned handle and joins errors without changing cache identity.
func (p *Pool) Close() error {
	var result error
	for _, db := range p.connections {
		result = errors.Join(result, db.Close())
	}
	return result
}

// New creates a connection owner with explicitly supplied diagnostic semantics.
// No connections are opened until a caller invokes Open.
func New(factory ErrorFactory) (*Pool, error) {
	if factory == nil {
		return nil, errors.New("database error factory is required")
	}
	budget, err := processBudget()
	if err != nil {
		return nil, err
	}
	return &Pool{connections: make(map[string]*sql.DB), error: factory, budget: budget}, nil
}
