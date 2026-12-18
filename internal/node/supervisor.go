package node

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type applyRequest struct {
	config *runtimev1alpha1.RuntimeConfig
	done   chan configurationProgress
}

type pipelineConfigurationProgress struct {
	revision uint64
	phase    string
	message  string
	batch    string
	workers  int
}

type configurationProgress struct {
	revision    uint64
	pipelines   map[string]pipelineConfigurationProgress
	complete    bool
	workerCount int
}

type pipelineReconciliation struct {
	id       string
	revision uint64
	owner    *runtimeOwner
	progress pipelineConfigurationProgress
	drained  bool
	err      error
}

type pipelineReconciliationState struct {
	busy     bool
	assigned bool
	progress pipelineConfigurationProgress
	retry    retryPolicy
}

type supervisor struct {
	requests    chan applyRequest
	results     chan pipelineReconciliation
	done        chan struct{}
	bootstrap   *corev1alpha1.NodeBootstrap
	sqlBudget   *database.Budget
	storage     store.Interface
	bus         transport.Bus
	reports     *reporter
	metricEpoch string
	index       pipelineIndex
	indexDirty  bool
	// The supervisor owns membership. Routing reads the entry without waiting
	// for reconciliation of this or any other pipeline.
	mu      sync.RWMutex
	entries map[string]*runtimeOwner
	states  map[string]*pipelineReconciliationState
	desired *runtimev1alpha1.RuntimeConfig
	// All pipelines share one slot for consistency checks.
	verifySlot *verifySlot
}

const (
	pipelineApplying = "APPLYING"
	pipelineDraining = "DRAINING"
	pipelineBlocked  = "BLOCKED"
	pipelineApplied  = "APPLIED"
)

func (s *supervisor) run(ctx context.Context) {
	defer close(s.done)
	var reconciling sync.WaitGroup
	defer func() {
		for _, owner := range s.entries {
			owner.requestStop()
		}
		reconciling.Wait()
		for _, owner := range s.entries {
			<-owner.ownerDone
		}
	}()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case request := <-s.requests:
			if request.config != nil && (s.desired == nil || request.config.Revision >= s.desired.Revision) {
				s.desired = request.config
				s.reconcile(ctx, &reconciling)
			}
			request.done <- s.progress()
		case result := <-s.results:
			s.finishReconcile(ctx, result)
			// A newer configuration may have arrived during this work. Give
			// this pipeline the latest plan without waiting for a later tick.
			if s.desired != nil && result.revision != s.desired.Revision {
				s.reconcile(ctx, &reconciling)
			}
		case <-tick.C:
			s.reconcile(ctx, &reconciling)
		}
	}
}

func (s *supervisor) apply(ctx context.Context, cfg *runtimev1alpha1.RuntimeConfig) (configurationProgress, error) {
	request := applyRequest{config: cfg, done: make(chan configurationProgress, 1)}
	select {
	case <-ctx.Done():
		return configurationProgress{}, ctx.Err()
	case <-s.done:
		return configurationProgress{}, transport.ErrClosed
	case s.requests <- request:
	}
	select {
	case <-ctx.Done():
		return configurationProgress{}, ctx.Err()
	case <-s.done:
		return configurationProgress{}, transport.ErrClosed
	case result := <-request.done:
		return result, nil
	}
}

func (s *supervisor) route(ctx context.Context, envelope *runtimev1alpha1.Envelope) error {
	s.mu.RLock()
	owner := s.entries[envelope.PipelineId]
	s.mu.RUnlock()
	if owner == nil {
		return transport.ErrUnroutable
	}
	return owner.submit(ctx, requestMessage{kind: "message", envelope: envelope}).err
}

func (s *supervisor) reconcile(ctx context.Context, work *sync.WaitGroup) {
	if s.desired == nil {
		return
	}
	if err := s.saveIndex(); err != nil {
		slog.Warn("pipeline index could not be saved", slog.Any("error", err))
	}
	desired := make(map[string]*runtimev1alpha1.PipelineConfig, len(s.desired.Pipelines))
	for _, pc := range s.desired.Pipelines {
		desired[pc.Pipeline.Id] = pc
	}
	for id := range s.states {
		if desired[id] == nil {
			desired[id] = nil
		}
	}
	now := time.Now()
	for id, pc := range desired {
		state := s.states[id]
		if state == nil {
			state = &pipelineReconciliationState{}
			s.states[id] = state
		}
		owner := s.entries[id]
		if pc != nil {
			state.assigned = true
		}
		if state.busy || !state.retry.due(now) && state.progress.revision == s.desired.Revision {
			continue
		}
		state.busy = true
		cfg := s.desired
		work.Go(func() {
			bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			result := s.reconcilePipeline(bounded, id, cfg, pc, owner)
			select {
			case s.results <- result:
			case <-ctx.Done():
			}
		})
	}
}

func (s *supervisor) reconcilePipeline(ctx context.Context, id string, cfg *runtimev1alpha1.RuntimeConfig, pc *runtimev1alpha1.PipelineConfig, owner *runtimeOwner) (result pipelineReconciliation) {
	result.id, result.revision, result.owner = id, cfg.Revision, owner
	if pc == nil {
		if owner != nil {
			if result.err = owner.stop(ctx); result.err != nil {
				return
			}
			result.owner = nil
		}
		result.err = s.drainRetiredReports(ctx, id)
		result.drained = result.err == nil
		return
	}
	if owner != nil && owner.executionContext.Err() != nil {
		if result.err = owner.stop(ctx); result.err != nil {
			return
		}
		owner, result.owner = nil, nil
	}
	if owner == nil {
		result.owner, result.err = s.openPipelineOwner(ctx, cfg, id)
		return
	}

	state := owner.submit(ctx, requestMessage{kind: "module-state"})
	// Even a failed startup may need a new configuration to recover. Ask
	// about the actual version held by the owner before sending an update.
	if state.configuration.revision != cfg.Revision && ctx.Err() == nil {
		envelope, err := owner.configurationEnvelope(ctx, pipelineConfiguration(cfg, id))
		if err != nil {
			result.err = err
			return
		}
		if response := owner.submit(ctx, requestMessage{kind: "pipeline-configuration", envelope: envelope}); response.err != nil {
			result.err = response.err
			return
		}
		state = owner.submit(ctx, requestMessage{kind: "module-state"})
	}
	result.progress, result.err = state.configuration, state.err
	return
}

func (s *supervisor) openPipelineOwner(ctx context.Context, cfg *runtimev1alpha1.RuntimeConfig, id string) (*runtimeOwner, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scoped, err := pipelineStore(s.storage, id)
	if err != nil {
		return nil, err
	}
	owner, err := newRuntimeOwner(s.bootstrap, scoped, s.bus, s.sqlBudget)
	if err != nil {
		return nil, err
	}
	owner.pipelineID = id
	owner.verifySlot = s.verifySlot
	owner.bindReporter(s.reports)
	if owner.state.MetricEpoch != s.metricEpoch {
		if len(owner.state.MetricStreams) != 0 || len(owner.state.MetricReservations) != 0 {
			return nil, errors.New("pipeline metric epoch differs from node epoch")
		}
		owner.state.MetricEpoch = s.metricEpoch
	}
	next := pipelineConfiguration(cfg, id)
	if err := owner.installConfiguration(next); err != nil {
		return nil, err
	}
	owner.transition, err = owner.configurationEnvelope(ctx, next)
	if err != nil {
		return nil, err
	}
	return owner, nil
}

func (s *supervisor) finishReconcile(ctx context.Context, result pipelineReconciliation) {
	id := result.id
	state := s.states[id]
	state.busy = false
	if result.owner != nil && result.owner.executionContext == nil {
		if !slices.Contains(s.index.IDs, id) {
			s.index.IDs = append(s.index.IDs, id)
			s.indexDirty = true
		}
		// Opening a store may take long enough for a removal to supersede
		// it. The store still belongs to retirement, but no workers start.
		inDesired := slices.ContainsFunc(s.desired.Pipelines, func(pc *runtimev1alpha1.PipelineConfig) bool { return pc.Pipeline.Id == id })
		if !inDesired {
			result.owner = nil
		} else if err := s.saveIndex(); err != nil {
			result.err = err
			result.owner = nil
		} else {
			result.owner.start(ctx)
		}
	}
	if result.owner != nil {
		s.mu.Lock()
		s.entries[id] = result.owner
		s.mu.Unlock()
	} else if s.entries[id] != nil {
		s.mu.Lock()
		delete(s.entries, id)
		s.mu.Unlock()
	}
	if result.drained {
		delete(s.states, id)
		s.index.IDs = slices.DeleteFunc(s.index.IDs, func(known string) bool { return known == id })
		s.indexDirty = true
	}
	if result.err != nil {
		slog.Warn("pipeline reconciliation deferred", slog.String("pipeline_id", id), slog.Any("error", result.err))
		state.retry.schedule(time.Now())
		state.progress = pipelineConfigurationProgress{revision: result.revision, phase: pipelineBlocked, message: "Pipeline configuration could not be applied"}
	} else {
		state.retry.settle(time.Now())
		state.progress = result.progress
	}
}

func (s *supervisor) saveIndex() error {
	if !s.indexDirty {
		return nil
	}
	if err := s.storage.Save("node/supervisor/index", s.index); err != nil {
		return err
	}
	s.indexDirty = false
	return nil
}

func (s *supervisor) progress() configurationProgress {
	if s.desired == nil {
		return configurationProgress{}
	}
	result := configurationProgress{revision: s.desired.Revision, pipelines: make(map[string]pipelineConfigurationProgress, len(s.desired.Pipelines)), complete: !s.indexDirty}
	for _, pc := range s.desired.Pipelines {
		id := pc.Pipeline.Id
		step := pipelineConfigurationProgress{revision: s.desired.Revision, phase: pipelineApplying}
		if state := s.states[id]; state != nil {
			result.workerCount += state.progress.workers
			if state.progress.revision == s.desired.Revision && state.progress.phase != "" {
				step = state.progress
			}
		}
		result.pipelines[id] = step
		result.complete = result.complete && step.phase == pipelineApplied
	}
	for id, state := range s.states {
		if _, active := result.pipelines[id]; !active && state.assigned {
			result.complete = false
		}
	}
	return result
}

func (s *supervisor) drainRetiredReports(ctx context.Context, id string) error {
	scoped, err := pipelineStore(s.storage, id)
	if err != nil {
		return err
	}
	owner, err := newRuntimeOwner(s.bootstrap, scoped, s.bus, s.sqlBudget)
	if err != nil {
		return err
	}
	for key, job := range owner.state.Outbox {
		if !strings.HasPrefix(job.Route, "manager.") {
			continue
		}
		if err := s.reports.accept(ctx, []transport.Report{{Route: job.Route, Body: job.Body}}); err != nil {
			return err
		}
		delete(owner.state.Outbox, key)
		if err := owner.save(); err != nil {
			return err
		}
	}
	return nil
}

// retryPolicy paces the retries of one owner: each attempt makes the next wait
// twice as long, from a second to a minute. A run of attempts is over once nothing
// has needed a retry for a minute, and the next failure starts again at a second.
type retryPolicy struct {
	attempts int
	last     time.Time
	next     time.Time
}

const (
	retryDelayMax    = time.Minute
	retryStableAfter = time.Minute
)

// due reports whether an attempt may start now.
func (p *retryPolicy) due(now time.Time) bool { return !now.Before(p.next) }

// schedule records a failed attempt and sets its next retry time.
func (p *retryPolicy) schedule(now time.Time) {
	p.attempts++
	p.last = now
	p.next = now.Add(min(time.Second<<min(p.attempts-1, 6), retryDelayMax))
}

// settle is called when nothing needs a retry.
func (p *retryPolicy) settle(now time.Time) {
	if p.attempts > 0 && now.Sub(p.last) >= retryStableAfter {
		*p = retryPolicy{}
	}
}

func newSupervisor(cfg *corev1alpha1.NodeBootstrap, storage store.Interface, bus transport.Bus, sqlBudget *database.Budget, reports *reporter, epoch string, known []string) (*supervisor, error) {
	s := &supervisor{requests: make(chan applyRequest), results: make(chan pipelineReconciliation), done: make(chan struct{}), bootstrap: cfg.DeepCopy(), sqlBudget: sqlBudget, storage: storage, bus: bus, reports: reports, metricEpoch: epoch, entries: make(map[string]*runtimeOwner), states: make(map[string]*pipelineReconciliationState), verifySlot: new(verifySlot)}
	if _, err := storage.Load("node/supervisor/index", &s.index); err != nil {
		return nil, err
	}
	// A durably indexed pipeline may have been removed while this
	// node was stopping. Finish handing off its reports before the legacy
	// node-wide ACK. History-only IDs are retried in the background.
	for _, id := range known {
		s.states[id] = &pipelineReconciliationState{}
	}
	for _, id := range s.index.IDs {
		s.states[id] = &pipelineReconciliationState{assigned: true}
	}
	return s, nil
}
