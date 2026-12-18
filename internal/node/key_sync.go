package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// keyRun records the outcome of a key command and the time it held the incremental source.
type keyRun struct {
	engine.KeyResult
	held    time.Duration
	control *runtimev1alpha1.PipelineControl
}

// startKeySync runs a key command on this node, which reads the source of the pipeline. The command does not
// resume: a node that stops while it runs fails it, and sending it again does the same work again, because a
// row that is copied is an upsert and a row that is deleted stays deleted. Everything it sends is a batch of
// the command, which leaves the checkpoint where it is. On a channel that is paused or stopped nothing else
// reads the source; on a channel that is started the command takes the incremental source over first, see
// key_hold.go.
func (n *runtimeOwner) startKeySync(ctx context.Context, cmd *runtimev1alpha1.Command) {
	cmd = iproto.CloneMessage(cmd)
	key := "command/" + cmd.Id
	if _, exists := n.workers[key]; exists {
		return
	}
	pc, refusal := n.keySyncPipeline(cmd)
	if refusal != "" {
		cmd.Status, cmd.Message = "failed", refusal
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		n.state.Commands[cmd.Id] = commandForState(cmd)
		if n.save() == nil {
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		}
		return
	}
	pc = iproto.CloneMessage(pc)
	live := strings.EqualFold(pc.Channel.Status, "START")
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	n.workers[key] = worker{cancel: cancel, done: done}
	revision := n.state.Config.Revision
	n.wg.Go(func() {
		defer close(done)
		defer cancel()
		result, err := n.runKeySync(workerCtx, cmd, pc, revision, live)
		if ctx.Err() != nil {
			// The node is stopping. The command is failed when it starts again.
			return
		}
		finished := iproto.CloneMessage(cmd)
		finished.CompletedAt = metav1.Timestamp(time.Now().UTC())
		switch {
		case err != nil:
			finished.Status, finished.Message = "failed", keySyncFailure(cmd, err, workerCtx)
			slog.Warn("key command failed", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.String("action", cmd.Action), slog.Any("error", err))
		default:
			finished.Status, finished.Message = "completed", keySyncSummary(cmd, result.KeyResult)+keyHeldSentence(result.held)
			slog.Info("key command completed", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.String("action", cmd.Action), slog.Uint64("keys", result.Keys), slog.Uint64("rows", result.Rows), slog.Uint64("missing", result.Missing), slog.Duration("held", result.held))
		}
		_ = retryReceiptJobCompletion(ctx, func() error {
			return n.submit(ctx, requestMessage{kind: "command-complete", command: finished, control: result.control}).err
		})
	})
}

// keySyncPipeline validates ownership and readiness for a key command. A live correction also
// needs a GTID replay boundary to preserve concurrent source changes.
func (n *runtimeOwner) keySyncPipeline(cmd *runtimev1alpha1.Command) (*runtimev1alpha1.PipelineConfig, string) {
	pc, found := n.pipeline(cmd.PipelineId, 0)
	live := found && strings.EqualFold(pc.Channel.Status, "START")
	switch {
	case !found:
		return nil, "key command pipeline is unavailable"
	case !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()):
		return nil, "node is not assigned as selector of the pipeline"
	case !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "BINLOG"):
		return nil, "key command requires a BINLOG pipeline"
	case cmd.Action == "sync-keys" && !strings.EqualFold(pc.Pipeline.Parameters.ConflictPolicy, "UPSERT"):
		return nil, "sync-keys requires conflict policy UPSERT"
	case n.stopping[cmd.PipelineId] || len(n.retiring) > 0:
		return nil, "pipeline is draining its workers"
	case live && n.checkpointGTID(cmd.PipelineId) == "":
		return nil, "key command on a started channel requires a GTID checkpoint, pause the channel first"
	}
	for id, other := range n.state.Commands {
		if id != cmd.Id && other.PipelineId == cmd.PipelineId && other.Status == "running" && holdsPipeline(other.Action) {
			return nil, "another command is running on the pipeline"
		}
	}
	if _, pending := n.state.Pending[cmd.PipelineId]; !live && (pending || len(n.state.Windows[cmd.PipelineId]) > 0) {
		return nil, "pipeline still has a batch awaiting acknowledgement"
	}
	return pc, ""
}

// runKeySync reads or deletes the rows of the command, one batch at a time: a batch is extracted, published to
// the load node and waited for until the target committed it, before the next one is made. On a channel that is
// started it first takes the incremental source over, and in the end tells the source up to where it replays
// updates as inserts; the hold is given back by the owner when the command is done, whatever way it ends.
func (n *runtimeOwner) runKeySync(ctx context.Context, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, revision uint64, live bool) (keyRun, error) {
	var run keyRun
	processor, err := n.openEngine(pc)
	if err != nil {
		return run, err
	}
	defer processor.Close()
	body := func(runCtx context.Context, publisher transport.Lease) error {
		control, err := n.claimFullSync(runCtx, pc, revision, publisher, 0, false)
		if err != nil {
			return err
		}
		run.control = control
		repairDelete := cmd.Action == runtimev1alpha1.RepairDeleteKeys
		request := engine.KeyRequest{
			Schema: cmd.Schema, Table: cmd.Table, Columns: cmd.KeyColumns,
			Delete: cmd.Action == "delete-keys" || repairDelete, RepairDelete: repairDelete, Live: live,
		}
		for _, key := range cmd.Keys {
			request.Keys = append(request.Keys, key.GetValues())
		}
		run.KeyResult, err = processor.SyncKeys(runCtx, cmd.Id, request, func(raw *datav1alpha1.DataBatch) error {
			raw.FullSyncId, raw.PipelineId, raw.Revision = cmd.Id, cmd.PipelineId, revision
			batch, metric, err := workermodel.Extract(runCtx, processor, raw)
			if err != nil {
				return err
			}
			if err = n.reportFullSyncExtract(runCtx, cmd, metric, control); err != nil {
				return err
			}
			if len(batch.Events) == 0 {
				// Everything was dropped by the mapping or its script.
				return nil
			}
			batch.Stage, batch.FullSyncId = "transform", cmd.Id
			// The batch leaves the incremental checkpoint where it is.
			batch.Position = iproto.CloneMessage(control.Position)
			return n.submit(runCtx, requestMessage{kind: "outbound", batch: batch, revision: revision, control: control}).err
		})
		return err
	}
	leased := func(leaseCtx context.Context) error {
		if leasing, ok := n.bus.(transport.LeaseBus); ok {
			// The lease keeps the incremental source of the pipeline from reading while the command works.
			return leasing.WithLease(leaseCtx, "source."+pc.Pipeline.Id, body)
		}
		return body(leaseCtx, nil)
	}
	if !live {
		err := leased(ctx)
		return run, err
	}

	// The source is asked before the stream is held up, so that a command that cannot run does not cost it.
	if err = processor.CheckLiveKeySource(ctx); err != nil {
		return run, err
	}
	begun := time.Now()
	if err = n.holdSource(ctx, cmd); err != nil {
		return run, err
	}
	limited, cancel := context.WithTimeout(ctx, keyLiveLimit)
	err = leased(limited)
	if err != nil && limited.Err() != nil && ctx.Err() == nil {
		err = fmt.Errorf("key command did not finish within %s, the incremental source was released: %w", keyLiveLimit, err)
	}
	cancel()
	// What the command corrected, also if it failed half way, was read after the checkpoint.
	if run.High != "" {
		armed := n.submit(ctx, requestMessage{kind: "key-replay-window", command: cmd, high: run.High})
		switch {
		case armed.err != nil && err == nil:
			err = fmt.Errorf("the replay window of the corrected rows could not be kept: %w", armed.err)
		case armed.err != nil:
			slog.Warn("replay window of a key command was not kept", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.Any("error", armed.err))
		}
	}
	run.held = time.Since(begun)
	return run, err
}

// counted words a count of things, as "1 key" and "2 keys".
func counted(count uint64, one, many string) string {
	if count == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", count, many)
}

// keySyncSummary summarizes a key command for the operator.
func keySyncSummary(cmd *runtimev1alpha1.Command, result engine.KeyResult) string {
	if cmd.Action == "delete-keys" || cmd.Action == runtimev1alpha1.RepairDeleteKeys {
		return "deleted " + counted(result.Keys, "key", "keys") + " from the target"
	}
	summary := "synced " + counted(result.Keys, "key", "keys") + ": " + counted(result.Rows, "row", "rows") + " written to the target"
	if result.Missing > 0 {
		summary += ", " + counted(result.Missing, "key has", "keys have") + " no row in the source"
		if len(result.FirstMissing) > 0 {
			summary += " (" + strings.Join(result.FirstMissing, ", ")
			if result.Missing > uint64(len(result.FirstMissing)) {
				summary += ", ..."
			}
			summary += ")"
		}
	}
	return summary
}

// keySyncFailure words the failure of a key command for the report. A command that a configuration change
// cancelled says so, which is not a failure of its own.
func keySyncFailure(cmd *runtimev1alpha1.Command, err error, workerCtx context.Context) string {
	if workerCtx.Err() != nil && errors.Is(err, context.Canceled) {
		return "key command was interrupted by a configuration change; send it again"
	}
	return err.Error()
}

// isKeyCommand reports whether the command copies or deletes rows by their keys.
func isKeyCommand(action string) bool { return runtimev1alpha1.KeyAction(action) }

// holdsPipeline reports whether a running command of this action keeps the incremental source of its pipeline
// from starting: while one runs, the pipeline belongs to the command.
func holdsPipeline(action string) bool {
	return isFullSync(action) || isKeyCommand(action) || action == "reset-position" || action == "delete-position" || action == "restart"
}
