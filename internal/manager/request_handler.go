package manager

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/internal/manager/server"
	statemodel "xdts.io/mysql/internal/manager/state"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (m *Manager) handleRequest(req *runtimev1alpha1.Request) *runtimev1alpha1.Response {
	return m.handleRequests([]*runtimev1alpha1.Request{req})[0]
}

// handleRequests applies the requests and answers every one of them. A read that
// applyRequests set aside is run here, after the transaction, in the caller's goroutine;
// the owner does not wait for reads, see replyToGroup.
func (m *Manager) handleRequests(reqs []*runtimev1alpha1.Request) []*runtimev1alpha1.Response {
	responses, reads := m.applyRequests(reqs)
	for _, read := range reads {
		ctx, cancel := context.WithTimeout(context.Background(), historyQueryTimeout)
		responses[read.index] = read.run(ctx)
		cancel()
	}
	return responses
}

// deferRead sets aside a read that has been authorized and validated, to be run once the
// state transaction of its group is over, and returns the response that stands for it
// until then. It belongs to the owner, like everything that runs in the transaction.
func (m *Manager) deferRead(run func(context.Context) *runtimev1alpha1.Response) *runtimev1alpha1.Response {
	if m.deferred == nil {
		m.deferred = make(map[*runtimev1alpha1.Response]func(context.Context) *runtimev1alpha1.Response)
	}
	placeholder := &runtimev1alpha1.Response{}
	m.deferred[placeholder] = run
	return placeholder
}

// takeReads replaces the responses that stand for deferred reads by nil and returns the
// reads, with the position of their request.
func (m *Manager) takeReads(responses []*runtimev1alpha1.Response) []pendingRead {
	var reads []pendingRead
	for i, response := range responses {
		if run, ok := m.deferred[response]; ok {
			reads = append(reads, pendingRead{index: i, run: run})
			responses[i] = nil
		}
	}
	clear(m.deferred)
	return reads
}

func (m *Manager) applyRequests(reqs []*runtimev1alpha1.Request) ([]*runtimev1alpha1.Response, []pendingRead) {
	group := make([]requestMessage, len(reqs))
	for i, req := range reqs {
		group[i].Request = req
	}
	return m.applyGroup(group)
}

// committedStateReader loads a committed mirror with no owner callback. The
// owner can answer a group of reads from it after releasing the database lock.
type committedStateReader interface {
	ReadState(context.Context, *statemodel.State) (uint64, error)
}

func (m *Manager) withRequestState(ctx context.Context, group []requestMessage, operation func(*statemodel.State) error) error {
	reader, ok := m.store.(committedStateReader)
	if !ok || slices.ContainsFunc(group, func(msg requestMessage) bool { return requestNeedsRollback(msg.Request) }) {
		return m.withStateRollback(ctx, operation)
	}
	version, err := reader.ReadState(ctx, &m.state)
	if err != nil {
		return err
	}
	if m.snapshots.bodies == nil || m.snapshots.version != version {
		m.snapshots = snapshotCache{version: version, bodies: make(map[snapshotView][]byte)}
	}
	m.readingCommitted = true
	defer func() { m.readingCommitted = false }()
	return operation(nil)
}

// applyGroup processes requests in arrival order and replies only after a shared commit. A
// failed commit rejects the whole group. History reads are authorized in the transaction and
// executed after it releases the state lock.
func (m *Manager) applyGroup(group []requestMessage) ([]*runtimev1alpha1.Response, []pendingRead) {
	responses := make([]*runtimev1alpha1.Response, len(group))
	if err := m.checkOwnership(context.Background()); err != nil {
		for i := range responses {
			responses[i] = resources.Failure(http.StatusServiceUnavailable, "manager database is unavailable")
		}
		return responses, nil
	}
	clear(m.deferred)
	bounded, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var mutated, publish bool
	err := m.withRequestState(bounded, group, func(groupStart *statemodel.State) error {
		mutated, publish = false, false
		for i, message := range group {
			req := message.Request
			var firstBefore *statemodel.State
			if i == 0 {
				firstBefore = groupStart
			}
			response, changed, err := m.handleRequestState(req, server.ExpectedRevision(message.Context), len(group) > 1, firstBefore)
			if err != nil {
				return err
			}
			responses[i] = response
			if response.Status >= http.StatusOK && response.Status < http.StatusMultipleChoices && req.Resource != "login" && req.Resource != "discovery" && req.Resource != "transport" {
				server.RecordRevision(message.Context, m.state.Snapshot.GetRevision())
			}
			mutated = mutated || changed
			publish = publish || req.Resource == "_publication" && response.Error == ""
		}
		if mutated && len(group) > 1 {
			return m.store.Save("manager", m.state)
		}
		return nil
	})
	for _, message := range group {
		m.releaseLocalRequestState(message.Request)
	}
	if err != nil {
		slog.Error("manager state transaction failed")
		clear(m.deferred)
		for i := range responses {
			responses[i] = resources.Failure(http.StatusServiceUnavailable, "state persistence failed")
		}
		return responses, nil
	}
	if mutated || publish {
		m.scheduleCommittedPublications()
	}
	return responses, m.takeReads(responses)
}

// requestNeedsRollback reports whether a request can mutate state that must be restored on failure.
func requestNeedsRollback(req *runtimev1alpha1.Request) bool {
	switch req.Resource {
	case "wire", "_node_reports", "_dispatch", "_publication", "_notify_claim", "_notify_done", "_p2p_enroll", "_p2p_renew", "login", "logout":
		return true
	case "session", "transport", "_p2p_auth", "_p2p_directory":
		return false
	default:
		if req.Action == "list" || req.Action == "get" || req.Action == "status" || req.Action == "query" || req.Resource == "discovery" {
			return false
		}
		if _, ok := historyQueryKind(req.Resource); ok {
			return false
		}
		return req.Action != "" || req.Method != http.MethodGet
	}
}
