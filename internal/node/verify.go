package node

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Verification reads source or target rows while replication continues. In-flight IDs are
// deduplicated in memory until their deadlines. Results stay in the report outbox until
// acknowledged.

// verifyWorkerPrefix names the workers of verify commands among the workers of an owner.
const verifyWorkerPrefix = "verify/"

const (
	// verifyHorizon is how far ahead of the node a deadline may lie. A stage is read in slices that take minutes
	// at the most, so a deadline further off is a mistake, and the memory of commands lasts as long as a deadline
	// does.
	verifyHorizon = time.Hour
	// maxRememberedVerifies is how many commands an owner remembers.
	maxRememberedVerifies = 256
)

// verifySlot admits one stage of a consistency check at a time on the whole node. The pipelines of a node have an
// owner each, and a stage reads a database as much as a full sync does, so the limit cannot be kept by an owner:
// the supervisor makes one slot and gives it to all of them.
type verifySlot struct {
	lock   sync.Mutex
	holder string
}

// acquire takes the slot for the command, and reports whether it was free.
func (s *verifySlot) acquire(id string) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.holder != "" {
		return false
	}
	s.holder = id
	return true
}

// release gives the slot back when the command holds it. An owner that has no slot has nothing to give back.
func (s *verifySlot) release(id string) {
	if s == nil {
		return
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.holder == id {
		s.holder = ""
	}
}

// verifyRefusal says why this node cannot take a stage now, or is empty when it can. The slot is not part of it.
func (n *runtimeOwner) verifyRefusal(revision uint64, cmd *runtimev1alpha1.Command) string {
	pc, found := n.pipeline(cmd.PipelineId, 0)
	switch {
	case !found:
		return "verify pipeline is unavailable"
	case revision > n.state.Config.Revision:
		// The check was made under a configuration that the node has not applied: its rules and scripts may be
		// other than the ones the Manager means.
		return "node has not applied the configuration of the verify command"
	case !takesVerifyStage(pc, n.config.GetId(), cmd.Verify.Stage):
		return "node is not assigned to this stage of the pipeline"
	case n.transition != nil:
		return "configuration transition is still draining workers"
	}
	return ""
}

// startVerify runs a stage of a consistency check. A command that can never be valid, or whose deadline is past,
// is rejected; one that cannot run here and now is answered as failed with the reason, so that the Manager does
// not have to wait out its deadline for it. The node does one stage at a time: see verifySlot.
func (n *runtimeOwner) startVerify(ctx context.Context, revision uint64, cmd *runtimev1alpha1.Command) error {
	if err := cmd.ValidateVerify(); err != nil {
		return transport.Permanent(err)
	}
	deadline := metav1.Time(cmd.Verify.Deadline)
	now := time.Now()
	if !now.Before(deadline) {
		return transport.Permanent(errors.New("verify command is past its deadline"))
	}
	if deadline.After(now.Add(verifyHorizon)) {
		return transport.Permanent(errors.New("verify command has a deadline too far ahead"))
	}
	key := verifyWorkerPrefix + cmd.Id
	if _, running := n.workers[key]; running {
		// The same command again, while it is being answered.
		return nil
	}
	if _, taken := n.verifies[cmd.Id]; taken {
		// The same command again, after it was answered: the answer is in the outbox and on its way.
		return nil
	}
	n.rememberVerify(cmd.Id, deadline, now)
	if n.verifySlot == nil {
		n.verifySlot = new(verifySlot)
	}
	refusal := n.verifyRefusal(revision, cmd)
	if refusal == "" && !n.verifySlot.acquire(cmd.Id) {
		refusal = runtimev1alpha1.VerifyBusy
	}
	if refusal != "" {
		slog.Info("verify stage refused", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.String("stage", cmd.Verify.Stage), slog.String("reason", refusal))
		n.reportVerify(ctx, cmd.Id, cmd.PipelineId, nil, errors.New(refusal))
		return nil
	}
	pc, _ := n.pipeline(cmd.PipelineId, 0)
	workerCtx, cancel := context.WithDeadline(ctx, deadline)
	done := make(chan struct{})
	n.workers[key] = worker{cancel: cancel, done: done}
	id, pipeline, request, ran := cmd.Id, cmd.PipelineId, iproto.CloneMessage(cmd.Verify), n.state.Config.Revision
	n.wg.Go(func() {
		defer close(done)
		defer cancel()
		// The owner gives the slot back when it has the answer. This is for an answer that never reaches it.
		defer n.verifySlot.release(id)
		began := time.Now()
		result, err := n.runVerify(workerCtx, pc, request)
		if ctx.Err() != nil {
			// The node is stopping. The Manager asks again or gives the stage up at its deadline.
			return
		}
		switch {
		case err == nil:
			slog.Info("verify stage completed", slog.String("command_id", id), slog.String("pipeline_id", pipeline), slog.String("stage", request.Stage), slog.Int("units", len(result.GetUnits())), slog.Duration("took", time.Since(began)))
		case errors.Is(workerCtx.Err(), context.DeadlineExceeded):
			err = errors.New("verification did not finish before its deadline")
			slog.Warn("verify stage failed", slog.String("command_id", id), slog.String("pipeline_id", pipeline), slog.String("stage", request.Stage), slog.Any("error", err))
		case errors.Is(workerCtx.Err(), context.Canceled):
			err = errors.New("verification was interrupted by a configuration change")
			slog.Warn("verify stage failed", slog.String("command_id", id), slog.String("pipeline_id", pipeline), slog.String("stage", request.Stage), slog.Any("error", err))
		default:
			slog.Warn("verify stage failed", slog.String("command_id", id), slog.String("pipeline_id", pipeline), slog.String("stage", request.Stage), slog.Any("error", err))
		}
		n.submit(ctx, requestMessage{kind: "verify-complete", command: &runtimev1alpha1.Command{Id: id, PipelineId: pipeline}, revision: ran, verify: result, failure: err})
	})
	return nil
}

// rememberVerify notes that the owner has taken a command and answered it or will. A command that is sent again
// is taken for the one that was answered, and not read again, until it runs out: after its deadline it is refused
// anyway, so what has run out is forgotten, and when the owner holds as many as it remembers the one that runs out
// first is forgotten too. The memory is lost when the node stops, and then a command is read again.
func (n *runtimeOwner) rememberVerify(id string, deadline, now time.Time) {
	if n.verifies == nil {
		n.verifies = make(map[string]time.Time)
	}
	for taken, until := range n.verifies {
		if !now.Before(until) {
			delete(n.verifies, taken)
		}
	}
	for len(n.verifies) >= maxRememberedVerifies {
		var first string
		for taken, until := range n.verifies {
			if first == "" || until.Before(n.verifies[first]) {
				first = taken
			}
		}
		delete(n.verifies, first)
	}
	n.verifies[id] = deadline
}

// runVerify does the stage on an engine of its own, which is closed with it.
func (n *runtimeOwner) runVerify(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, request *runtimev1alpha1.VerifyRequest) (*runtimev1alpha1.VerifyResult, error) {
	processor, err := n.openEngine(pc)
	if err != nil {
		return nil, err
	}
	defer processor.Close()
	switch request.Stage {
	case runtimev1alpha1.VerifyScan:
		return processor.VerifyScan(ctx, request)
	case runtimev1alpha1.VerifyCompare:
		return processor.VerifyCompare(ctx, request)
	case runtimev1alpha1.VerifyDetailSource:
		return processor.VerifyDetailSource(ctx, request)
	case runtimev1alpha1.VerifyClassify:
		return processor.VerifyClassify(ctx, request)
	}
	return nil, errors.New("unsupported verify stage")
}

// handleVerifyRequest serves the requests of the workers of verify commands to the owner.
func (n *runtimeOwner) handleVerifyRequest(ctx context.Context, request requestMessage) bool {
	if request.kind != "verify-complete" {
		return false
	}
	id := request.command.Id
	delete(n.workers, verifyWorkerPrefix+id)
	n.verifySlot.release(id)
	failure := request.failure
	if failure == nil && !n.acceptsRevision(request.command.PipelineId, request.revision) {
		// A configuration change cancels the workers, but one that was done by then is not told so. What makes the
		// result stale is that the pipeline is not as it was when the stage began, not that the revision is another:
		// the Manager revises its configuration with every write, and most of them leave the pipeline as it was.
		failure = errors.New("configuration changed while verification ran")
	}
	if failure != nil {
		request.verify = nil
	}
	n.reportVerify(ctx, id, request.command.PipelineId, request.verify, failure)
	request.respond(responseMessage{})
	return true
}

// reportVerify tells the Manager how a stage ended, with its answer when it succeeded. The answer is the
// acknowledgement of the command, which is all that the Manager has of one: see persistReport.
func (n *runtimeOwner) reportVerify(ctx context.Context, id, pipeline string, result *runtimev1alpha1.VerifyResult, failure error) {
	ack := &runtimev1alpha1.Ack{Id: id, Revision: n.state.Config.Revision, Success: failure == nil, Verify: result}
	if failure != nil {
		ack.Message = failure.Error()
	}
	n.report(ctx, runtimev1alpha1.KindCommandAck, pipeline, ack)
}

// takesVerifyStage reports whether this node is one that does a stage of a pipeline: a node that selects reads the
// source, a node that loads reads the target.
func takesVerifyStage(pc *runtimev1alpha1.PipelineConfig, nodeID, stage string) bool {
	switch stage {
	case runtimev1alpha1.VerifyScan, runtimev1alpha1.VerifyDetailSource:
		return slices.Contains(pc.Pipeline.SelectNodes, nodeID)
	default:
		return slices.Contains(pc.Pipeline.LoadNodes, nodeID)
	}
}
