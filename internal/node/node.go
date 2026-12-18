package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// Node hosts shared static modules and one dynamic runtime module per local pipeline.
// Each runtime restores its own durable state before any business worker starts.
type Node struct {
	bus        transport.Bus
	sqlBudget  *database.Budget
	control    *nodeControl
	supervisor *supervisor
	reporter   *reporter
	logs       *logCollector
	peer       *peerModule
	ready      chan struct{}
	started    atomic.Bool
}

// Ready closes after all static modules and the node inbox have started.
// Configuration acknowledgement additionally waits for every assigned pipeline.
func (n *Node) Ready() <-chan struct{} { return n.ready }

// LogWriter accepts filtered JSON records into the static log collector's mailbox.
func (n *Node) LogWriter() io.Writer { return n.control.owner.LogWriter() }

// SQLBudgetStats reports usage of the node's datasource connection limit.
func (n *Node) SQLBudgetStats() database.BudgetStats { return n.sqlBudget.Stats() }

// Run owns the node lifetime. Producers and subscriptions must release their
// stores before the caller can close the transport. Local log writes remain
// available even after the remote replay loop has stopped.
func (n *Node) Run(ctx context.Context) (result error) {
	if !n.started.CompareAndSwap(false, true) {
		return errors.New("node already started")
	}
	if ctx.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	var tasks sync.WaitGroup
	failures := make(chan error, 4)
	start := func(name string, run func(context.Context)) {
		tasks.Go(func() {
			defer func() {
				if p := recover(); p != nil {
					slog.Error("node task panicked", slog.String("task", name), slog.Any("panic", p), slog.String("stack", string(debug.Stack())))
					failures <- fmt.Errorf("node task %s panicked", name)
					cancel()
				}
			}()
			run(ctx)
		})
	}
	owner := n.control.owner
	start("reporter", n.reporter.run)
	start("log collector", n.logs.run)
	start("pipeline supervisor", n.supervisor.run)
	owner.start(ctx)
	registration := make(chan error, 1)
	registered := registration
	start("peer subscription", func(ctx context.Context) { registration <- n.peer.subscribe(ctx) })
	defer func() {
		cancel()
		<-owner.ownerDone
		tasks.Wait()
		close(failures)
		for err := range failures {
			result = errors.Join(result, err)
		}
		if bus, ok := n.bus.(transport.SubscriptionLifetimes); ok {
			if done := bus.SubscriptionDone("node." + n.peer.config.GetId()); done != nil {
				<-done
			}
		}
		drain, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer stop()
		result = errors.Join(result, n.logs.drain(drain))
	}()
	var transportDone <-chan struct{}
	if bus, ok := n.bus.(transport.LifecycleBus); ok {
		transportDone = bus.Done()
	}
	startup := owner.startupDone
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-owner.ownerDone:
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("node control exited")
		case <-transportDone:
			return transport.ErrClosed
		case err := <-registered:
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return err
			}
			registered = nil
		case <-startup:
			if err := owner.submit(ctx, requestMessage{kind: "module-state"}).err; err != nil && ctx.Err() == nil {
				return err
			}
			startup = nil
		}
		if startup == nil && registered == nil {
			close(n.ready)
		}
	}
}

// New prepares the module storage and dependency graph without starting workers.
func New(cfg *corev1alpha1.NodeBootstrap, storage store.Interface, bus transport.Bus) (*Node, error) {
	if !metav1.ValidID(cfg.GetId()) || len(cfg.GetMessageKey()) < 16 || cfg.HeartbeatIntervalDuration() <= 0 {
		return nil, errors.New("invalid node bootstrap configuration")
	}
	if storage == nil || bus == nil {
		return nil, errors.New("node dependencies are required")
	}
	spool, ok := bus.(transport.ReportSpool)
	if !ok {
		return nil, errors.New("node transport requires a durable report spool")
	}
	cfg = cfg.DeepCopy()
	sqlBudget, err := database.NewBudget(cfg.GetSqlMaxOpen())
	if err != nil {
		return nil, err
	}
	if err := prepareModuleStorage(cfg, storage, bus, sqlBudget); err != nil {
		return nil, err
	}
	scoped, err := store.NewScope(storage, "node/control")
	if err != nil {
		return nil, err
	}
	owner, err := newRuntimeOwner(cfg, scoped, bus, sqlBudget)
	if err != nil {
		return nil, err
	}
	reports := newReporter(cfg, spool, owner.state.Config.Revision)
	supervisor, err := newSupervisor(cfg, storage, bus, sqlBudget, reports, owner.state.MetricEpoch, owner.state.pipelineIDs())
	if err != nil {
		return nil, err
	}
	owner.bindReporter(reports)
	control := newNodeControl(owner, supervisor, reports)
	node := &Node{bus: bus, sqlBudget: sqlBudget, control: control, supervisor: supervisor, reporter: reports, logs: newLogCollector(owner.logs, reports, &owner.logLoss), peer: newPeerModule(cfg, bus, owner, supervisor), ready: make(chan struct{})}
	return node, nil
}
