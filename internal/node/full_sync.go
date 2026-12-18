package node

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/source"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const maxFullSyncBatches = 1_000_000

// maxFullSyncAttempts bounds how many times a streaming full sync is rescanned
// after transient failures before the command is failed.
const maxFullSyncAttempts = 3

// errFullSyncConflictPolicy fails a streaming full sync whose pipeline cannot
// load a replayed row twice. It is permanent: rescanning cannot cure it.
var errFullSyncConflictPolicy = errors.New("streaming full sync requires conflict policy UPSERT")

// FullSyncManifest records the scan position and the last committed batch.
// +k8s:deepcopy-gen=true
type FullSyncManifest struct {
	ReportedAt time.Time              `json:"reported_at"`
	CommandID  string                 `json:"command_id"`
	PipelineID string                 `json:"pipeline_id"`
	AttemptID  string                 `json:"attempt_id"`
	Revision   uint64                 `json:"revision"`
	Epoch      uint64                 `json:"epoch"`
	Position   *corev1alpha1.Position `json:"position"`
	// High is the executed GTID set read once the last table was scanned; the
	// incremental stream replays (Position, High] as a rewritten window.
	High string `json:"high,omitempty"`
	// Fingerprint identifies the source tables the scan was planned over and
	// Cursor is where the last committed batch ended. Both are set by a
	// segmented scan; a STREAMING manifest without a fingerprint is not resumable.
	Fingerprint string                            `json:"fingerprint,omitempty"`
	Cursor      *engine.SegmentCursor             `json:"cursor,omitempty"`
	Progress    *runtimev1alpha1.FullSyncProgress `json:"progress"`
	// SnapshotGeneration stays with a resumable scan when its selector lease changes.
	SnapshotGeneration uint64 `json:"snapshot_generation,omitempty"`
	// ReplayResume records whether this bounded replay durably admits its batches.
	ReplayResume bool                `json:"replay_resume,omitempty"`
	Admissions   []FullSyncAdmission `json:"admissions,omitempty"`
}

func (n *runtimeOwner) validateFullSyncState() error {
	for id, state := range n.state.FullSync {
		cmd, exists := n.state.Commands[id]
		pc, assigned := n.pipeline(state.PipelineID, 0)
		progress := iproto.CloneMessage(state.Progress)
		if !exists || !assigned || id != state.CommandID || cmd.PipelineId != state.PipelineID || !isFullSync(cmd.Action) || cmd.Status != "running" || !metav1.ValidID(state.AttemptID) || progress.Attempt == 0 || progress.TotalBatches > maxFullSyncBatches || progress.CompletedBatches > progress.TotalBatches || progress.LoadedRows > progress.ScannedRows || state.Epoch != pc.Pipeline.Parameters.PositionEpoch {
			return errors.New("invalid persisted full sync ownership or progress")
		}
		if err := state.validateAdmissions(cmd, pc); err != nil {
			return err
		}
		if materializedFullSync(cmd, pc) && !validStagedFullSync(state) {
			return errors.New("invalid persisted consistent snapshot staging")
		}
		if progress.Stage == "REPLAYING" && cmd.FullSyncCompletion != "" && validFullSyncReplay(state) {
			continue
		}
		if progress.Stage != "STREAMING" {
			return errors.New("invalid persisted full sync stage")
		}
	}
	return nil
}

func (n *runtimeOwner) handleFullSyncRequest(ctx context.Context, request requestMessage) bool {
	if !strings.HasPrefix(request.kind, "full-sync-") {
		return false
	}
	id := request.command.Id
	state, exists := n.state.FullSync[id]
	state.Progress = iproto.CloneMessage(state.Progress)
	state.Position = iproto.CloneMessage(state.Position)
	request.fullSync.Progress = iproto.CloneMessage(request.fullSync.Progress)
	cmd, known := n.state.Commands[id]
	if !known || !isFullSync(cmd.Action) || cmd.Status != "running" {
		request.respond(responseMessage{err: errors.New("full sync command is no longer running")})
		return true
	}
	pc, found := n.pipeline(cmd.PipelineId, 0)
	if !found || strings.EqualFold(pc.Channel.Status, "START") || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) || !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "BINLOG") {
		request.respond(responseMessage{err: errors.New("full sync requires an assigned paused or stopped BINLOG pipeline")})
		return true
	}
	materialized := materializedFullSync(cmd, pc)
	var err error
	switch request.kind {
	case "full-sync-lookup":
		request.respond(responseMessage{fullSync: state})
		return true
	case "full-sync-begin":
		if state.Progress.Attempt == ^uint64(0) {
			err = errors.New("full sync scan attempt exhausted")
			break
		}
		// Retire the predecessor's fenced publications. A resumable scan keeps
		// its separately saved admissions and dispatches them under the new claim.
		n.discardFullSyncBatch(cmd.PipelineId, id)
		attempt := state.Progress.Attempt + 1
		var released []store.Item
		if state.Progress.GetStage() == "REPLAYING" {
			if cmd.FullSyncCompletion == "" || !n.acceptsRevision(cmd.PipelineId, state.Revision) || !validFullSyncReplay(state) {
				err = errors.New("persisted full sync replay cannot resume under the current configuration")
				break
			}
			state.Progress.Attempt = attempt
			state.Progress.ReplayRead = state.Progress.ReplayApplied.DeepCopy()
			if len(state.Admissions) != 0 {
				state.Progress.ReplayRead = state.Admissions[len(state.Admissions)-1].ReplayPosition.DeepCopy()
			}
			state.Progress.BlockingBatchId = ""
		} else if materialized && state.High != "" {
			if !n.acceptsRevision(cmd.PipelineId, state.Revision) || !validStagedFullSync(state) {
				err = errors.New("sealed consistent snapshot cannot resume under the current configuration")
				break
			}
			// The sequence namespace and every batch identity belong to this view.
			state.Progress.Attempt = attempt
		} else if !materialized && n.acceptsRevision(cmd.PipelineId, state.Revision) && state.resumable(exists, id, cmd.PipelineId, state.Revision, pc.Pipeline.Parameters.PositionEpoch) {
			// Unread rows get fresh batch IDs after the retained admissions drain.
			state.AttemptID = metav1.NewID()
			state.Progress.Attempt = attempt
			state.Progress.Stage = "STREAMING"
		} else {
			released = state.releaseAdmissions()
			if materialized {
				released = append(released, state.retireFullSyncStaging()...)
			}
			state = FullSyncManifest{CommandID: id, PipelineID: cmd.PipelineId, AttemptID: metav1.NewID(), Revision: n.state.Config.Revision, Epoch: pc.Pipeline.Parameters.PositionEpoch, SnapshotGeneration: state.SnapshotGeneration, Progress: &runtimev1alpha1.FullSyncProgress{Stage: "STREAMING", Attempt: attempt}}
		}
		n.state.FullSync[id] = state
		err = n.saveWith(released...)
	case "full-sync-restart":
		if !exists || state.Progress.Stage != "STREAMING" || state.AttemptID != request.fullSync.AttemptID ||
			materialized && (state.Progress.CompletedBatches != 0 || len(state.Admissions) != 0) {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		// The saved baseline or cursor cannot be used any more: forget the job
		// and let the next attempt start a new one. Rows already loaded stay
		// valid under UPSERT.
		n.discardFullSyncBatch(cmd.PipelineId, id)
		released := state.releaseAdmissions()
		if materialized {
			released = append(released, state.retireFullSyncStaging()...)
		}
		state = FullSyncManifest{CommandID: id, PipelineID: cmd.PipelineId, AttemptID: state.AttemptID, Revision: state.Revision, Epoch: state.Epoch, SnapshotGeneration: state.SnapshotGeneration, Progress: &runtimev1alpha1.FullSyncProgress{Stage: "STREAMING", Attempt: state.Progress.Attempt}}
		n.state.FullSync[id] = state
		err = n.saveWith(released...)
	case "full-sync-started":
		if !exists || state.Progress.Stage != "STREAMING" || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		if request.fullSync.Position.GetFile() == "" && request.fullSync.Position.GetGtid() == "" {
			err = errors.New("full sync snapshot position is empty")
			break
		}
		if state.Position.GetFile() != "" || state.Position.GetGtid() != "" {
			// A resumed job keeps the baseline of its first run.
			if !state.Position.Equal(request.fullSync.Position) || state.Fingerprint != request.fullSync.Fingerprint || state.SnapshotGeneration != request.fullSync.SnapshotGeneration {
				err = errors.New("full sync baseline does not match the saved job")
			}
			break
		}
		if request.fullSync.Fingerprint == "" {
			err = errors.New("full sync table fingerprint is empty")
			break
		}
		state.Position = iproto.CloneMessage(request.fullSync.Position)
		state.Fingerprint = request.fullSync.Fingerprint
		state.SnapshotGeneration = request.fullSync.SnapshotGeneration
		state.Progress.EstimatedRows = request.fullSync.Progress.EstimatedRows
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-stage", "full-sync-seal", "full-sync-promote":
		if !exists || !materialized {
			err = errors.New("staged consistent snapshot command is unavailable")
			break
		}
		var batch *datav1alpha1.DataBatch
		state, batch, err = n.handleFullSyncStaging(request, cmd, pc, state)
		if request.kind == "full-sync-promote" {
			request.respond(responseMessage{fullSync: state, batch: batch, err: err})
			return true
		}
	case "full-sync-admit":
		if materialized && state.Progress.Stage == "STREAMING" {
			err = errors.New("consistent snapshot batches must be admitted from the sealed store")
			break
		}
		err = n.admitFullSyncBatch(request, cmd, pc, state)
		if err == nil {
			state = n.state.FullSync[id]
		}
	case "full-sync-emitted":
		if !exists || state.Progress.Stage != "STREAMING" || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		// A parallel scan saves the cursor of its oldest committed batch while
		// younger batches of the same command stay in the window, so Pending then
		// points at one of them; the flight already proved the older commit.
		windowed := false
		if entries := n.state.Windows[cmd.PipelineId]; len(entries) > 0 {
			windowed = entries[0].Batch.FullSyncId == id
		}
		if _, pending := n.state.Pending[cmd.PipelineId]; pending && !windowed {
			err = errors.New("full sync batch is not yet committed")
			break
		}
		rows := request.fullSync.Progress.ScannedRows
		cursor := request.fullSync.Cursor
		var released []store.Item
		if state.SnapshotGeneration != 0 {
			if len(state.Admissions) == 0 || state.Admissions[0].BatchID != request.fullSyncBatchID || n.pendingBatch(request.fullSyncBatchID) {
				err = errors.New("full sync commit does not match the oldest admission")
				break
			}
			admission := state.Admissions[0]
			rows, cursor = admission.Rows, admission.Cursor
			state.Admissions = state.Admissions[1:]
			released = []store.Item{discardFullSyncAdmission(id, admission.BatchID)}
		}
		if !materialized && (state.Progress.TotalBatches >= maxFullSyncBatches || rows > ^uint64(0)-state.Progress.ScannedRows) {
			err = errors.New("full sync exceeds one million batch limit")
			break
		}
		if materialized && (state.High == "" || state.Progress.CompletedBatches >= state.Progress.TotalBatches ||
			rows > state.Progress.ScannedRows-state.Progress.LoadedRows) {
			err = errors.New("full sync commit exceeds the sealed snapshot")
			break
		}
		if !validSegmentAdvance(state.Cursor, cursor) {
			err = errors.New("full sync cursor did not advance in order")
			break
		}
		state.Cursor = cursor.DeepCopy()
		state.Progress.CompletedBatches++
		state.Progress.LoadedRows += rows
		if !materialized {
			// Legacy streaming scans and loads in lockstep.
			state.Progress.TotalBatches++
			state.Progress.ScannedRows += rows
		}
		n.state.FullSync[id] = state
		err = n.saveWith(released...)
	case "full-sync-progress":
		if !exists || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		// Row counts follow committed batches; only the table count comes from the scan.
		if state.Progress.Tables == request.fullSync.Progress.Tables {
			break // Still run the normal command-report schedule below.
		}
		state.Progress.Tables = request.fullSync.Progress.Tables
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-drained":
		if !exists || state.AttemptID != request.fullSync.AttemptID || request.fullSync.Position.GetGtid() == "" || pc.Pipeline.Parameters.FullsyncMode != "consistent_snapshot" {
			err = errors.New("invalid full sync cutover")
			break
		}
		state.Position = request.fullSync.Position.DeepCopy()
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-replay-start", "full-sync-replay-read", "full-sync-replay-applied":
		if !exists || cmd.FullSyncCompletion == "" || state.AttemptID != request.fullSync.AttemptID || (request.kind == "full-sync-replay-start" && len(state.Admissions) != 0) {
			err = errors.New("full sync replay was superseded")
			break
		}
		var released []store.Item
		switch request.kind {
		case "full-sync-replay-start":
			if materialized && (state.High == "" || request.fullSync.High != state.High) {
				err = errors.New("bounded replay must use the sealed consistent snapshot high water mark")
				break
			}
			state.ReplayResume = request.control.GetInitialized() && request.control.GetGeneration() != 0 && fullSyncReplayReceipts(pc)
			if materialized && !state.ReplayResume {
				err = errors.New("sealed consistent snapshot replay requires atomic target receipts and an active claim")
			}
		case "full-sync-replay-read":
			if state.ReplayResume {
				err = errors.New("full sync replay position must be saved with its batch")
			}
		case "full-sync-replay-applied":
			if state.ReplayResume {
				current := n.state.Controls[cmd.PipelineId]
				if !current.GetInitialized() || current.GetGeneration() != request.control.GetGeneration() || current.GetLeadership() != request.control.GetLeadership() || current.GetEpoch() != request.control.GetEpoch() || len(state.Admissions) == 0 {
					err = errors.New("full sync replay has no active admission to commit")
					break
				}
				admission := state.Admissions[0]
				if admission.BatchID != request.fullSyncBatchID || !admission.Extracted || !admission.ReplayPosition.Equal(request.fullSync.Position) || n.pendingBatch(admission.BatchID) {
					err = errors.New("full sync replay commit does not match the oldest admission")
					break
				}
				state.Admissions = state.Admissions[1:]
				released = []store.Item{discardFullSyncAdmission(id, admission.BatchID)}
			}
		}
		if err != nil {
			break
		}
		if err = updateFullSyncReplay(&state, request.kind, request.fullSync); err == nil {
			n.state.FullSync[id] = state
			err = n.saveWith(released...)
		}
	case "full-sync-finish":
		if !exists || state.AttemptID != request.fullSync.AttemptID || !snapshotFullyLoaded(state.Progress) || len(state.Admissions) != 0 {
			err = errors.New("full sync is not fully committed")
			break
		}
		bounded := cmd.FullSyncCompletion != ""
		position := state.Position
		if bounded {
			position = state.Progress.ReplayApplied
			if state.Progress.Stage != "REPLAYING" || !validFullSyncReplay(state) || !positionAtLeast(position, &corev1alpha1.Position{Gtid: state.High}) {
				err = errors.New("full sync replay has not committed through the recorded GTID")
				break
			}
		} else if state.Progress.Stage != "STREAMING" {
			err = errors.New("full sync scan is incomplete")
			break
		}
		if !n.state.Positions[cmd.PipelineId].Equal(position) {
			err = errors.New("full sync checkpoint has not been committed")
			break
		}
		job, stageErr := n.stageReceiptJobDone(pc, cmd.Id, request.control)
		if stageErr != nil {
			err = stageErr
			break
		}
		state.Progress.Stage = "COMPLETED"
		state.Progress.BlockingBatchId = ""
		cmd.Status = "completed"
		cmd.Position = iproto.CloneMessage(position)
		cmd.Message = "full sync completed; start channel to continue from snapshot binlog position"
		if bounded {
			cmd.Message = "full sync completed through the recorded GTID high water mark"
		}
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		delete(n.state.FullSync, id)
		if !bounded && request.fullSync.High != "" {
			n.state.ReplayWindows[cmd.PipelineId] = request.fullSync.High
		} else {
			delete(n.state.ReplayWindows, cmd.PipelineId)
		}
		cmd.FullSync = state.Progress
		n.state.Commands[id] = iproto.CloneMessage(cmd)
		err = n.saveReceiptJobDone(job)
	case "full-sync-failed":
		blocked := n.fullSyncBlockingBatch(cmd)
		n.discardFullSyncBatch(cmd.PipelineId, id)
		if state.Progress == nil {
			state.Progress = &runtimev1alpha1.FullSyncProgress{}
		}
		state.Progress.Stage = "FAILED"
		state.Progress.Attempt = max(1, state.Progress.Attempt)
		if state.Progress.ReplayGoal != "" {
			state.Progress.BlockingBatchId = blocked
		}
		cmd.Status = "failed"
		cmd.Message = request.command.Message
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		cmd.FullSync = state.Progress
		n.state.Commands[id] = iproto.CloneMessage(cmd)
		delete(n.state.FullSync, id)
		released := state.releaseAdmissions()
		if materialized {
			released = append(released, state.retireFullSyncStaging()...)
		}
		err = n.saveWith(released...)
	case "full-sync-retry":
		if cmd.Message != request.command.Message {
			slog.Warn("full sync retry scheduled", slog.String("command_id", id), slog.String("pipeline_id", cmd.PipelineId), slog.String("reason", request.command.Message))
		}
		cmd.Message = request.command.Message
		n.state.Commands[id] = iproto.CloneMessage(cmd)
		err = n.save()
	default:
		err = errors.New("unknown full sync owner request")
	}
	if err == nil {
		if cmd.Status == "running" {
			progress := iproto.CloneMessage(state.Progress)
			if progress.Stage == "REPLAYING" {
				progress.BlockingBatchId = n.fullSyncBlockingBatch(cmd)
			}
			cmd.FullSync = progress
			n.state.Commands[id] = iproto.CloneMessage(cmd)
		}
		if cmd.Status != "running" || request.kind == "full-sync-begin" || request.kind == "full-sync-started" || request.kind == "full-sync-replay-start" || time.Since(state.ReportedAt) >= time.Second {
			state.ReportedAt = time.Now().UTC()
			if _, active := n.state.FullSync[id]; active {
				n.state.FullSync[id] = state
			}
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		}
	}
	request.respond(responseMessage{fullSync: state, err: err})
	return true
}

// resumable reports whether the manifest of a failed attempt can be
// continued rather than replaced: it must belong to this command, pipeline,
// configuration revision and position epoch, and must hold a baseline with the
// table fingerprint a segmented scan wrote.
func (state FullSyncManifest) resumable(exists bool, commandID, pipelineID string, revision, epoch uint64) bool {
	return exists && state.Progress.Stage == "STREAMING" && state.CommandID == commandID && state.PipelineID == pipelineID &&
		state.Revision == revision && state.Epoch == epoch && state.Fingerprint != "" &&
		(state.Position.GetFile() != "" || state.Position.GetGtid() != "")
}

func (n *runtimeOwner) resumeFullSync(ctx context.Context) {
	for _, cmd := range n.state.Commands {
		if cmd.Status == "running" && isFullSync(cmd.Action) {
			n.startFullSync(ctx, cmd)
		}
	}
}

func (n *runtimeOwner) startFullSync(ctx context.Context, cmd *runtimev1alpha1.Command) {
	cmd = iproto.CloneMessage(cmd)
	key := "command/" + cmd.Id
	if _, exists := n.workers[key]; exists {
		return
	}
	pc, found := n.pipeline(cmd.PipelineId, 0)
	if !found || strings.EqualFold(pc.Channel.Status, "START") || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) || !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "BINLOG") {
		cmd.Status = "failed"
		cmd.Message = "full sync requires an assigned paused or stopped BINLOG pipeline"
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		cmd.FullSync = &runtimev1alpha1.FullSyncProgress{Stage: "FAILED", Attempt: 1}
		n.state.Commands[cmd.Id] = iproto.CloneMessage(cmd)
		if n.save() == nil {
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		}
		return
	}
	owned := pc.DeepCopy()
	pc = iproto.CloneMessage(owned)
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	n.workers[key] = worker{cancel: cancel, done: done}
	revision := n.state.Config.Revision
	n.wg.Go(func() {
		defer close(done)
		defer cancel()
		// Failures are counted per worker run: a node restart is not a failed
		// attempt and starts the budget over. An attempt that committed batches
		// made progress, so only consecutive attempts without any count. Attempts
		// that failed because a peer or the coordinator was unreachable are not
		// counted at all; they are retried with a growing delay.
		failures, waiting := 0, 0
		for workerCtx.Err() == nil {
			var err error
			before := n.submit(workerCtx, requestMessage{kind: "full-sync-lookup", command: cmd}).fullSync.Progress
			if !found {
				err = errors.New("full sync pipeline is unavailable")
			} else if leasing, ok := n.bus.(transport.LeaseBus); ok {
				err = leasing.WithLease(workerCtx, "source."+pc.Pipeline.Id, func(leaseCtx context.Context, publisher transport.Lease) error {
					return n.runFullSync(leaseCtx, cmd, pc, revision, publisher)
				})
			} else {
				err = n.runFullSync(workerCtx, cmd, pc, revision, nil)
			}
			if workerCtx.Err() != nil || err == nil {
				return
			}
			cmd.Message = err.Error()
			state := n.submit(workerCtx, requestMessage{kind: "full-sync-lookup", command: cmd})
			var retry bool
			progress := state.fullSync.Progress
			advanced := progress.GetCompletedBatches() > before.GetCompletedBatches() || !progress.GetReplayApplied().Equal(before.GetReplayApplied())
			failures, waiting, retry = nextFullSyncAttempt(failures, waiting, err, state.err == nil && advanced)
			if found && pc.Pipeline.Parameters.FullsyncMode == "consistent_snapshot" && !materializedFullSync(cmd, pc) &&
				state.fullSync.Position.GetGtid() != "" && progress.GetStage() != "REPLAYING" {
				retry = false
			}
			if state.err == nil {
				if retry {
					slog.Warn("full sync scan attempt failed", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.Int("failures", failures), slog.Int("waiting", waiting), slog.Any("error", err))
				} else {
					if n.submit(workerCtx, requestMessage{kind: "full-sync-failed", command: cmd}).err == nil {
						return
					}
				}
			}
			n.submit(workerCtx, requestMessage{kind: "full-sync-retry", command: cmd})
			timer := time.NewTimer(fullSyncRetryDelay(waiting))
			select {
			case <-workerCtx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	})
}

// discardFullSyncBatch drops the unacknowledged batch a superseded or abandoned
// full sync attempt left in flight (one pending batch or a whole window), so
// the next attempt may publish. Only the node owner calls it, and it never
// touches an incremental batch.
func (n *runtimeOwner) discardFullSyncBatch(pipelineID, commandID string) {
	superseded := func(id string) {
		if waiting := n.waits[id]; waiting != nil {
			delete(n.waits, id)
			select {
			case waiting <- responseMessage{err: errors.New("full sync scan attempt was superseded")}:
			default:
			}
		}
		n.completeBatchPublications(id)
	}
	if entries := n.state.Windows[pipelineID]; len(entries) > 0 && entries[0].Batch.FullSyncId == commandID {
		// A full sync window holds only that command's batches.
		for _, entry := range entries {
			superseded(entry.Batch.Id)
		}
		delete(n.state.Windows, pipelineID)
		delete(n.state.Pending, pipelineID)
		return
	}
	pending, exists := n.state.Pending[pipelineID]
	if !exists || pending.FullSyncId != commandID {
		return
	}
	delete(n.state.Pending, pipelineID)
	superseded(pending.Id)
}

// runFullSync streams a bounded window of batches and saves the cursor after
// each target commit. A resumable scan reuses the persisted bodies and IDs of
// its in-flight batches before reading any more rows.
func (n *runtimeOwner) runFullSync(ctx context.Context, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease) (resultErr error) {
	if !strings.EqualFold(pc.Pipeline.Parameters.ConflictPolicy, "UPSERT") {
		return errFullSyncConflictPolicy
	}
	begun := n.submit(ctx, requestMessage{kind: "full-sync-begin", command: cmd})
	if begun.err != nil {
		return begun.err
	}
	state := begun.fullSync
	control, err := n.claimFullSync(ctx, pc, revision, publisher, state.SnapshotGeneration, cmd.SnapshotResume)
	if err != nil {
		return err
	}
	var snapshotGeneration uint64
	if cmd.GetSnapshotResume() {
		snapshotGeneration = control.GetSnapshotGeneration()
		if snapshotGeneration == 0 {
			return errors.New("resumable full sync requires a fenced snapshot generation")
		}
	}
	leaseCtx := ctx
	ctx, stopCheckpoint, _ := source.MaintainCheckpoint(ctx, publisher, pc.Pipeline.Id, func(checkpointCtx context.Context) error {
		return n.compactCheckpoint(checkpointCtx, pc, revision, publisher.(checkpointLease), control)
	})
	defer func() {
		if err := stopCheckpoint(); err != nil {
			resultErr = err
		}
	}()
	processor, err := n.openEngine(pc, engine.WithStore(n.store))
	if err != nil {
		return err
	}
	defer processor.Close()
	var resume *engine.SegmentResume
	if state.Position.GetFile() != "" || state.Position.GetGtid() != "" {
		resume = &engine.SegmentResume{Base: iproto.CloneMessage(state.Position), Fingerprint: state.Fingerprint}
		if state.Cursor != nil {
			resume.Cursor = *state.Cursor.DeepCopy()
		}
		slog.Info("full sync resumes", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.Uint64("table", resume.Cursor.Table), slog.Uint64("batches", state.Progress.TotalBatches))
	}
	ctx, failScan := context.WithCancelCause(ctx)
	defer failScan(nil)
	var capture *pendingCapture
	defer func() {
		if capture != nil {
			if err := capture.finish(); err != nil {
				resultErr = err
			}
		}
	}()
	var window *source.Window
	if fullSyncWindow(pc, control) > 1 {
		window = source.NewWindow(ctx, failScan, source.Config{Pipeline: pc, Revision: revision, Factory: n.openSource}, n.sourceCallbacks(), control,
			func(ctx context.Context, _ source.Processor, _ *datav1alpha1.DataBatch, metric *telemetryv1alpha1.Metric) error {
				return n.reportFullSyncExtract(ctx, cmd, metric, control)
			})
		defer window.Close()
	}
	emit := func(raw *datav1alpha1.DataBatch, committed func(context.Context) error) error {
		if window != nil {
			return window.Submit(ctx, raw, 0, committed)
		}
		batch := raw
		if raw.Stage != "transform" {
			var err error
			batch, err = n.extractFullSyncBatch(ctx, cmd, processor, control, raw)
			if err != nil {
				return err
			}
		}
		if err := n.submit(ctx, requestMessage{kind: "outbound", batch: batch, revision: revision, control: control}).err; err != nil {
			return err
		}
		if committed != nil {
			return committed(ctx)
		}
		return nil
	}
	finish := func(position *corev1alpha1.Position, legacyHigh string) error {
		if err := n.publishFullSyncBarrier(ctx, leaseCtx, stopCheckpoint, cmd, pc, revision, publisher, control, window, state.AttemptID, position); err != nil {
			return err
		}
		return retryReceiptJobCompletion(leaseCtx, func() error {
			return n.submit(leaseCtx, requestMessage{kind: "full-sync-finish", command: cmd, control: control, fullSync: FullSyncManifest{AttemptID: state.AttemptID, High: legacyHigh}}).err
		})
	}
	replay := func(state FullSyncManifest) error {
		position, err := n.replayFullSync(ctx, cmd, pc, control, state, processor, window, emit)
		if err != nil {
			return err
		}
		return finish(position, "")
	}
	startReplay := func(high string) error {
		started := n.submit(ctx, requestMessage{kind: "full-sync-replay-start", command: cmd, control: control, fullSync: FullSyncManifest{AttemptID: state.AttemptID, High: high}})
		if started.err != nil {
			return started.err
		}
		return replay(started.fullSync)
	}
	bounded := cmd.FullSyncCompletion != ""
	if bounded && state.Progress.Stage == "REPLAYING" {
		return replay(state)
	}
	checkpointSegment := func(batchID string, next *engine.SegmentCursor, rows uint64) func(context.Context) error {
		emitted := FullSyncManifest{AttemptID: state.AttemptID}
		if batchID == "" {
			emitted.Cursor = next.DeepCopy()
			emitted.Progress = &runtimev1alpha1.FullSyncProgress{ScannedRows: rows}
		}
		return func(ctx context.Context) error {
			return n.submit(ctx, requestMessage{kind: "full-sync-emitted", command: cmd, fullSync: emitted, fullSyncBatchID: batchID}).err
		}
	}
	if materializedFullSync(cmd, pc) {
		sealed, err := n.materializeFullSync(ctx, cmd, state, processor, control, window == nil)
		if err != nil {
			return err
		}
		if err := n.publishMaterializedFullSync(ctx, cmd, sealed, control, window, emit,
			func(batchID string) func(context.Context) error { return checkpointSegment(batchID, nil, 0) }); err != nil {
			return err
		}
		return startReplay(sealed.High)
	}
	result, err := processor.SegmentedSnapshot(ctx, state.AttemptID, resume, func(base *corev1alpha1.Position, fingerprint string, estimatedRows uint64) error {
		started := FullSyncManifest{AttemptID: state.AttemptID, Position: base, Fingerprint: fingerprint, SnapshotGeneration: snapshotGeneration,
			Progress: &runtimev1alpha1.FullSyncProgress{EstimatedRows: estimatedRows}}
		if err := n.submit(ctx, requestMessage{kind: "full-sync-started", command: cmd, fullSync: started}).err; err != nil {
			return err
		}
		if len(state.Admissions) > 0 {
			if resume == nil {
				return errors.New("full sync admissions lack a snapshot baseline")
			}
			for _, admission := range state.Admissions {
				raw, err := n.restoreFullSyncBatch(ctx, state, admission, control, window == nil)
				if err != nil {
					return err
				}
				if err := emit(raw, checkpointSegment(admission.BatchID, nil, 0)); err != nil {
					return err
				}
			}
			if window != nil {
				if err := window.Drain(ctx); err != nil {
					return err
				}
			}
			resume.Cursor = *state.Admissions[len(state.Admissions)-1].Cursor.DeepCopy()
		}
		if !bounded && pc.Pipeline.Parameters.FullsyncMode == "consistent_snapshot" {
			var err error
			capture, err = n.capturePending(ctx, failScan, pc, cmd.Id, base)
			return err
		}
		return nil
	}, func(raw *datav1alpha1.DataBatch, next engine.SegmentCursor) error {
		// Count the rows read, even when Lua filters some of them out.
		prepareFullSyncBatch(raw, state, control)
		if snapshotGeneration == 0 {
			return emit(raw, checkpointSegment("", &next, uint64(len(raw.Events))))
		}
		raw.SnapshotGeneration = snapshotGeneration
		if err := n.submit(ctx, requestMessage{kind: "full-sync-admit", command: cmd, batch: raw, control: control,
			fullSync: FullSyncManifest{AttemptID: state.AttemptID, Cursor: &next}}).err; err != nil {
			return err
		}
		return emit(raw, checkpointSegment(raw.Id, nil, 0))
	}, func(tables, _ uint64) error {
		progress := state
		progress.Progress = &runtimev1alpha1.FullSyncProgress{Tables: tables}
		return n.submit(ctx, requestMessage{kind: "full-sync-progress", command: cmd, fullSync: progress}).err
	})
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if errors.Is(err, engine.ErrSegmentRestart) {
		// The saved baseline or cursor is unusable: forget the job so the next
		// attempt starts a new one.
		if restart := n.submit(ctx, requestMessage{kind: "full-sync-restart", command: cmd, fullSync: state}).err; restart != nil {
			return errors.Join(err, restart)
		}
	}
	if err != nil {
		return err
	}
	if bounded && result.High == "" {
		// A consistent view does not need overlapping row rewrites, but the
		// command still records a finite target before waiting for the scan.
		current, err := processor.CurrentPosition(ctx)
		if err != nil {
			return err
		}
		result.High = current.GetGtid()
	}
	if window != nil {
		if err := window.Drain(ctx); err != nil {
			return err
		}
	}
	if bounded {
		return startReplay(result.High)
	}
	if capture != nil {
		if err := capture.finish(); err != nil {
			return err
		}
		last, err := capture.drain(ctx, result.Base, func(raw *datav1alpha1.DataBatch) error {
			prepareFullSyncBatch(raw, state, control)
			return emit(raw, nil)
		})
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if err != nil {
			return err
		}
		if window != nil {
			if err := window.Drain(ctx); err != nil {
				return err
			}
		}
		if err = n.submit(ctx, requestMessage{kind: "full-sync-drained", command: cmd, fullSync: FullSyncManifest{AttemptID: state.AttemptID, Position: last}}).err; err != nil {
			return err
		}
		result.Base = last
	}
	if err := finish(result.Base, result.High); err != nil {
		return err
	}
	if capture != nil {
		if err = capture.queue.ClearPending(leaseCtx, capture.job); err != nil {
			slog.Warn("pending cleanup failed", slog.Any("err", err))
		}
	}
	return nil
}

// reportFullSyncExtract reports the extract stage of one full sync batch, as
// the incremental selector does, so the metrics page shows every stage.
func (n *runtimeOwner) reportFullSyncExtract(ctx context.Context, cmd *runtimev1alpha1.Command, metric *telemetryv1alpha1.Metric, control *runtimev1alpha1.PipelineControl) error {
	status := &telemetryv1alpha1.NodeStatus{PipelineId: cmd.PipelineId, Stage: "extract", Status: "running", Position: iproto.CloneMessage(control.Position)}
	return n.submit(ctx, requestMessage{kind: "telemetry", metric: metric, status: status, control: control}).err
}

// prepareFullSyncBatch parks the incremental checkpoint at the claim position.
func prepareFullSyncBatch(batch *datav1alpha1.DataBatch, state FullSyncManifest, control *runtimev1alpha1.PipelineControl) {
	batch.FullSyncId, batch.PipelineId, batch.Revision = state.CommandID, state.PipelineID, state.Revision
	batch.Position = iproto.CloneMessage(control.Position)
}

func (n *runtimeOwner) restoreFullSyncBatch(ctx context.Context, state FullSyncManifest, admission FullSyncAdmission, control *runtimev1alpha1.PipelineControl, serial bool) (*datav1alpha1.DataBatch, error) {
	batch, err := n.loadFullSyncAdmission(state, admission)
	if err != nil {
		return nil, err
	}
	prepareFullSyncBatch(batch, state, control)
	if serial && admission.Extracted {
		workermodel.Trace(ctx, batch, "extract", "replayed", time.Time{}, 0, nil, nil)
	}
	return batch, nil
}

func (n *runtimeOwner) extractFullSyncBatch(ctx context.Context, cmd *runtimev1alpha1.Command, processor *engine.Engine, control *runtimev1alpha1.PipelineControl, raw *datav1alpha1.DataBatch) (*datav1alpha1.DataBatch, error) {
	batch, metric, err := workermodel.Extract(ctx, processor, raw)
	if err != nil {
		return nil, err
	}
	if err := n.reportFullSyncExtract(ctx, cmd, metric, control); err != nil {
		return nil, err
	}
	batch.Stage = "transform"
	return batch, nil
}

// publishFullSyncBarrier advances and compacts the incremental checkpoint
// once the target has acknowledged every scan and replay batch.
func (n *runtimeOwner) publishFullSyncBarrier(ctx, leaseCtx context.Context, stopCheckpoint func() error, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease, control *runtimev1alpha1.PipelineControl, window *source.Window, attemptID string, position *corev1alpha1.Position) error {
	barrier := &datav1alpha1.DataBatch{Id: fullSyncBarrierID(attemptID), PipelineId: pc.Pipeline.Id, FullSyncId: cmd.Id, Position: iproto.CloneMessage(position), At: metav1.Timestamp(time.Now().UTC())}
	if window != nil && pc.TargetOrdered {
		if err := window.Submit(ctx, barrier, 0, nil); err != nil {
			return err
		}
		if err := window.Drain(ctx); err != nil {
			return err
		}
	} else if err := n.submit(ctx, requestMessage{kind: "outbound", batch: barrier, revision: revision, control: control}).err; err != nil {
		return err
	}
	if err := stopCheckpoint(); err != nil {
		return err
	}
	if checkpoint, ok := publisher.(checkpointLease); ok {
		if err := n.compactCheckpoint(leaseCtx, pc, revision, checkpoint, control); err != nil {
			return err
		}
	}
	return nil
}

func (n *runtimeOwner) claimFullSync(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease, snapshotGeneration uint64, resumeSnapshot bool) (*runtimev1alpha1.PipelineControl, error) {
	if publisher == nil {
		result := n.submit(ctx, requestMessage{kind: "lookup", pipeline: pc.Pipeline.Id})
		return result.control, result.err
	}
	var floor uint64
	if checkpoint, ok := publisher.(checkpointLease); ok {
		var err error
		floor, err = n.recoverCheckpoint(ctx, pc, revision, checkpoint)
		if err != nil {
			return &runtimev1alpha1.PipelineControl{}, err
		}
	}
	current := n.controlBarrier(ctx, pc, revision, publisher)
	if current.err != nil {
		return &runtimev1alpha1.PipelineControl{}, current.err
	}
	if snapshotFenceRetired(current.control, snapshotGeneration) {
		return &runtimev1alpha1.PipelineControl{}, errSnapshotFenceRetired
	}
	floor = max(floor, current.control.Generation)
	return n.claimSelectorSnapshot(ctx, pc, revision, publisher, current.control.Position, floor, snapshotGeneration, resumeSnapshot)
}

func isFullSync(action string) bool { return action == "full-sync" }

// validSegmentAdvance checks that a committed batch moves the cursor forward in
// scan order: within one table by exactly one batch, otherwise to a later table.
func validSegmentAdvance(current, next *engine.SegmentCursor) bool {
	if next == nil {
		return false
	}
	if current == nil {
		current = &engine.SegmentCursor{}
	}
	switch {
	case next.Table == current.Table:
		return next.BatchIndex == current.BatchIndex+1
	default:
		return next.Table > current.Table
	}
}

// fullSyncInfrastructureError reports whether err says that the coordination or
// transport layer could not be reached, or was too slow, as opposed to the scan
// itself failing. Such a failure ends when the layer is back; it is no sign that
// the scan cannot finish, so it does not use up the attempts.
func fullSyncInfrastructureError(err error) bool {
	return errors.Is(err, transport.ErrLeaseHeld) || errors.Is(err, transport.ErrLeaseLost) || errors.Is(err, transport.ErrUnroutable) ||
		errors.Is(err, transport.ErrNack) || errors.Is(err, transport.ErrClosed) || errors.Is(err, transport.ErrUnavailable) ||
		errors.Is(err, context.DeadlineExceeded)
}

// nextFullSyncAttempt tracks scan errors separately from infrastructure outages. A committed
// batch resets the failure streak. Waiting for an unavailable peer does not consume the scan
// retry budget.
func nextFullSyncAttempt(failures, waiting int, err error, progressed bool) (nextFailures, nextWaiting int, retry bool) {
	if progressed {
		failures, waiting = 0, 0
	}
	if fullSyncInfrastructureError(err) {
		waiting++
	} else {
		failures++
		waiting = 0
	}
	return failures, waiting, fullSyncRetryable(err) && failures < maxFullSyncAttempts
}

// fullSyncRetryDelay starts at one second and doubles during infrastructure outages, up to
// 30 seconds.
func fullSyncRetryDelay(waiting int) time.Duration {
	if waiting <= 0 {
		return time.Second
	}
	return min(time.Second<<min(waiting-1, 5), 30*time.Second)
}

// fullSyncRetryable reports whether a fresh scan attempt can succeed after err.
func fullSyncRetryable(err error) bool {
	return !errors.Is(err, store.ErrPendingFull) && engine.Classify(err) != "BINLOG_PURGED" && !engine.IsPermanentSnapshotError(err) && !errors.Is(err, errFullSyncConflictPolicy) &&
		!errors.Is(err, errSnapshotFenceRetired) && !errors.Is(err, transport.ErrMessageTooLarge) && !errors.Is(err, errFullSyncStageLost)
}

// fullSyncWindow returns how many batches one scan attempt may keep in flight.
// A pipeline without a leased selector claim publishes one batch at a time.
func fullSyncWindow(pc *runtimev1alpha1.PipelineConfig, control *runtimev1alpha1.PipelineControl) int {
	if !control.GetInitialized() {
		return 1
	}
	return int(max(1, pc.Pipeline.Parameters.Parallelism))
}
