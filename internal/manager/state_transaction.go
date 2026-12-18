package manager

import (
	"context"
	"time"

	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// The repository owns the MySQL transaction and its row lock. The callback
// runs only in the Manager owner; Load and Save join that same transaction.
type atomicStateStore interface {
	WithState(context.Context, *statemodel.State, func() error) error
}

// A short database lease prevents duplicate background maintenance from
// invalidating every active instance's domain cache on each idle timer tick.
type backgroundStateStore interface {
	WithBackgroundState(context.Context, *statemodel.State, func() error) (bool, error)
}

func (m *Manager) withBackgroundState(ctx context.Context, operation func() error) (bool, error) {
	storage, leased := m.store.(backgroundStateStore)
	if !leased {
		return true, m.withState(ctx, operation)
	}
	before, err := m.copyStateForRollback()
	if err != nil {
		return false, err
	}
	executed, err := storage.WithBackgroundState(ctx, &m.state, operation)
	if err != nil {
		m.state = before
	}
	return executed, err
}

func (m *Manager) withState(ctx context.Context, operation func() error) error {
	return m.withStateRollback(ctx, func(_ *statemodel.State) error { return operation() })
}

// withStateRollback shares the transaction's original mirror with its first
// request. Later requests still need their own savepoints to undo rejected edits.
func (m *Manager) withStateRollback(ctx context.Context, operation func(*statemodel.State) error) error {
	storage, atomic := m.store.(atomicStateStore)
	if !atomic {
		return operation(nil)
	}
	// Keep the original immutable even on a repository cache hit: map and
	// slice mutations must affect only the working copy. A refresh may have
	// replaced the mirror, so capture the request savepoint after loading.
	original := m.state
	err := storage.WithState(ctx, &m.state, func() error {
		before := m.state
		working, err := m.copyStateForRollback()
		if err != nil {
			return err
		}
		m.state = working
		return operation(&before)
	})
	if err != nil {
		m.state = original
	}
	return err
}

func (m *Manager) usesAtomicState() bool {
	_, atomic := m.store.(atomicStateStore)
	return atomic
}

// scheduleCommittedPublications schedules independent copies of messages after the transaction commits.
func (m *Manager) scheduleCommittedPublications() {
	m.queuePublications()
	m.queueNotifications(time.Now().UTC())
}

func (m *Manager) releaseLocalRequestState(req *runtimev1alpha1.Request) {
	if req.Resource == "_publication" {
		delete(m.inFlight, req.Id)
	}
}

// handleRequestState dispatches one request. With deferSave the caller owns the
// single save for the group; a failed save restores the group's start state.
func (m *Manager) handleRequestState(req *runtimev1alpha1.Request, expected *uint64, deferSave bool, groupStart *statemodel.State) (*runtimev1alpha1.Response, bool, error) {
	var before statemodel.State
	rollback := requestNeedsRollback(req)
	if rollback {
		if groupStart != nil {
			before = *groupStart
		} else {
			var err error
			before, err = m.copyStateForRollback()
			if err != nil {
				return resources.Failure(500, "state copy failed"), false, nil
			}
		}
	}
	response, mutated := m.dispatchRequest(req, expected)
	if rollback && response.Error != "" && !mutated {
		m.state = before
		if groupStart != nil && deferSave {
			// Later requests must not write through the rollback mirror.
			working, err := m.copyStateForRollback()
			if err != nil {
				return nil, false, err
			}
			m.state = working
		}
	}
	if mutated && !deferSave {
		if err := m.store.Save("manager", m.state); err != nil {
			m.state = before
			return &runtimev1alpha1.Response{}, false, err
		}
	}
	return response, mutated, nil
}
