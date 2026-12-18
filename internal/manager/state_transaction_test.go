package manager

import (
	"context"
	"errors"
	"testing"

	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/store"
)

type rollbackTransactionStore struct {
	store.Interface
	load     bool
	fail     bool
	callback bool
}

func (s *rollbackTransactionStore) WithState(_ context.Context, state *statemodel.State, operation func() error) error {
	if s.load {
		*state = statemodel.State{Schema: 2, Sessions: map[string]statemodel.UserSession{"committed": {}}}
	}
	if s.callback {
		if err := operation(); err != nil {
			return err
		}
	}
	if s.fail {
		return errors.New("commit failed")
	}
	return nil
}

func TestTransactionRollbackUsesFreshStateAndRestoresPreviousMirror(t *testing.T) {
	for _, tc := range []struct {
		name     string
		callback bool
	}{
		{"load failure", false},
		{"commit failure", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := &rollbackTransactionStore{load: true, fail: true, callback: tc.callback}
			m := &Manager{store: storage, state: statemodel.State{Schema: 1}}
			err := m.withStateRollback(t.Context(), func(before *statemodel.State) error {
				if before.Schema != 2 || m.state.Schema != 2 {
					t.Fatalf("request rollback captured stale state: before=%d current=%d", before.Schema, m.state.Schema)
				}
				delete(m.state.Sessions, "committed")
				m.state = *before
				if _, ok := m.state.Sessions["committed"]; !ok {
					t.Fatal("request rollback lost freshly loaded session")
				}
				return nil
			})
			if err == nil || m.state.Schema != 1 {
				t.Fatalf("transaction rollback: state=%d err=%v", m.state.Schema, err)
			}
		})
	}
}

func TestCachedMirrorUnchangedOnCommitFailure(t *testing.T) {
	storage := &rollbackTransactionStore{callback: true, fail: true}
	m := &Manager{store: storage, state: statemodel.State{Sessions: map[string]statemodel.UserSession{"committed": {}}}}
	err := m.withStateRollback(t.Context(), func(before *statemodel.State) error {
		delete(m.state.Sessions, "committed")
		return nil
	})
	if _, ok := m.state.Sessions["committed"]; err == nil || !ok {
		t.Fatal("failed transaction mutated the cached mirror")
	}
}
