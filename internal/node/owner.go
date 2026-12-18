// Package node owns durable pipeline runtime state and coordinates its execution components.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/fileinventory"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/publication"
	"xdts.io/mysql/internal/node/source"
	stagetask "xdts.io/mysql/internal/node/stage"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/pkg/queue"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// RuntimeState holds durable state owned exclusively by one runtime module.
// +k8s:deepcopy-gen=true
type RuntimeState struct {
	LoadFailureBatch   string                               `json:"load_failure_batch,omitempty"`
	PendingConfigID    string                               `json:"pending_config_id,omitempty"`
	MetricEpoch        string                               `json:"metric_epoch"`
	MetricStreams      map[string]*telemetryv1alpha1.Metric `json:"metric_streams"`
	MetricReservations map[string]*telemetryv1alpha1.Metric `json:"metric_reservations"`
	FullSync           map[string]FullSyncManifest          `json:"full_sync,omitempty"`
	// ReplayWindows maps a pipeline to the GTID set closing its post full sync replay window.
	ReplayWindows    map[string]string                           `json:"replay_windows,omitempty"`
	Windows          map[string][]PendingWindowBatch             `json:"windows"`
	Controls         map[string]*runtimev1alpha1.PipelineControl `json:"controls"`
	DeferredControls map[string][]byte                           `json:"deferred_controls"`
	Stages           map[string]journal.Record                   `json:"stages"`
	OrderedReady     map[string]map[uint64]OrderedReadyBatch     `json:"ordered_ready,omitempty"`
	Config           *runtimev1alpha1.RuntimeConfig              `json:"config"`
	History          map[uint64]*runtimev1alpha1.RuntimeConfig   `json:"history"`
	Positions        map[string]*corev1alpha1.Position           `json:"positions"`
	Pending          map[string]*datav1alpha1.DataBatch          `json:"pending"`
	Commands         map[string]*runtimev1alpha1.Command         `json:"commands"`
	// Keep frequently changing report jobs after pending data. This preserves
	// chunk boundaries for large immutable batches during heartbeat updates.
	Outbox map[string]journal.Publication `json:"outbox"`
}

type requestMessage struct {
	configuration    configurationProgress
	failure          error
	deferredIDs      []string
	fullSync         FullSyncManifest
	fullSyncBatchID  string
	fullSyncSequence uint64
	checkpointBodies [][]byte
	accepted         chan responseMessage
	controlWait      chan responseMessage
	controlExpiresAt time.Time
	control          *runtimev1alpha1.PipelineControl
	stageKey         string
	stageRecord      journal.Record
	kind             string
	envelope         *runtimev1alpha1.Envelope
	batch            *datav1alpha1.DataBatch
	pipeline         string
	high             string
	revision         uint64
	metric           *telemetryv1alpha1.Metric
	status           *telemetryv1alpha1.NodeStatus
	command          *runtimev1alpha1.Command
	verify           *runtimev1alpha1.VerifyResult
	log              *telemetryv1alpha1.LogRecord
	publication      publication.Result
	ackEnvelope      *runtimev1alpha1.Envelope
	ackToken         string
	reply            chan responseMessage
}
type responseMessage struct {
	configuration     pipelineConfigurationProgress
	applied           bool
	fullSync          FullSyncManifest
	batch             *datav1alpha1.DataBatch
	generationFloor   uint64
	window            []*datav1alpha1.DataBatch
	control           *runtimev1alpha1.PipelineControl
	receiptCompletion *runtimev1alpha1.PipelineControl
	stageKey          string
	stageRecord       journal.Record
	cfg               *runtimev1alpha1.PipelineConfig
	configRevision    uint64
	replayHigh        string
	position          *corev1alpha1.Position
	pending           *datav1alpha1.DataBatch
	checkpointMarker  []byte
	stopped           <-chan struct{}
	err               error
}
type worker struct {
	cancel context.CancelFunc
	// stopReading interrupts Select while letting admitted extractions finish.
	stopReading context.CancelFunc
	done        <-chan struct{}
	// exit says how a source worker ended. The worker writes it before it closes done;
	// the owner reads it only once done is closed.
	exit *sourceExit
}

// sourceExit reports the outcome of a source worker.
type sourceExit struct {
	// failed is set when the worker stopped with an error that was not its own
	// cancellation.
	failed bool
	// ran is how long the worker ran.
	ran time.Duration
}

// runtimeOwner serializes durable state updates in its event loop.
// Network callbacks and workers exchange independent values with its owner.
type runtimeOwner struct {
	requests *queue.Queue[requestMessage]
	// commandLimit is how many commands that are done the owner keeps; zero is retainedCommands.
	commandLimit     int
	executionContext context.Context
	requestStop      context.CancelFunc
	ownerDone        chan struct{}
	pipelineID       string
	configHandler    func(context.Context, *runtimev1alpha1.Envelope, *runtimev1alpha1.RuntimeConfig) error
	onStart          func(context.Context) error
	onTick           func(context.Context)
	onRequest        func(context.Context, requestMessage) bool
	executionFailure error
	startupDone      chan struct{}
	pipelineWorkers  int64

	cleaningFullSync     atomic.Bool
	fullSyncCleanupAfter time.Time

	topologyInFlight    bool
	topologyCheckedAt   time.Time
	startedAt           time.Time
	config              *corev1alpha1.NodeBootstrap
	store               store.Interface
	journal             *journal.Journal
	encoder             *publication.Encoder
	sender              *publication.Sender
	stages              *stagetask.Executor
	orderedLoadWake     map[string]chan struct{}
	bus                 transport.Bus
	state               RuntimeState
	persisted           RuntimeState
	receiptCompletions  map[string]*runtimev1alpha1.PipelineControl
	docsPersisted       bool
	ackReports          []ackReport
	ackReportBytes      int
	claimReports        []claimReport
	claimReportBytes    int
	observationIDs      map[string]bool
	lastObservationDone time.Time
	logs                *queue.Queue[*telemetryv1alpha1.LogRecord]
	logLoss             logLoss
	workers             map[string]worker
	sourceRestarts      sourceRestarts
	retiring            []worker
	waits               map[string]chan responseMessage
	wg                  sync.WaitGroup
	publishJobs         *queue.Queue[journal.Publication]
	publishResults      *queue.Queue[publication.Result]
	publishing          map[string]bool
	publishingSizes     map[string]int
	publishingBytes     int
	// deferred collects publications staged while batchSaves merges several
	// state changes into one durable save.
	deferring                bool
	deferred                 []journal.Publication
	publicationMetadataCache []publicationMetadata
	publicationMetadataBytes int
	publishedAt              map[string]time.Time
	unroutableSince          map[string]time.Time
	transition               *runtimev1alpha1.Envelope
	transitionReady          bool
	stopping                 map[string]bool
	selected                 map[string]*runtimev1alpha1.PipelineControl
	claims                   map[string]*runtimev1alpha1.PipelineControl
	// deferredInfo is what is known of each deferred control without decoding it
	// again. It is derived from state.DeferredControls, see deferred_controls.go.
	deferredInfo map[string]deferredControl
	// deferredDropped counts the deferred controls dropped since the last time that
	// was logged, at deferredDropLogged.
	deferredDropped    int
	deferredDropLogged time.Time
	// reportFailures counts, by kind, the reports that could not be kept and were not logged
	// yet, see noteReportFailure.
	reportFailures map[string]*reportFailure
	// keyHolds maps a pipeline whose incremental source a key command has taken over to that command. It belongs
	// to the owner and is not kept: a command that is running when the node stops is failed when it starts again,
	// and nothing holds a pipeline then.
	keyHolds map[string]string
	// verifySlot is shared by the owners of the pipelines of a node, see verifySlot. An owner that is given none
	// makes its own when the first stage comes.
	verifySlot *verifySlot
	// verifies maps the commands of the stages of a consistency check that the owner has taken to the time they
	// run out. It belongs to the owner and is not kept: see rememberVerify.
	verifies map[string]time.Time
}

func (r requestMessage) respond(result responseMessage) {
	result = result.owned()
	select {
	case r.reply <- result:
	default:
	}
}
func (n *runtimeOwner) save() error { return n.saveWith() }

// saveWith persists the owner state together with extra store items in one
// atomic commit. A failure rolls the in-memory state back to the durable one.
func (n *runtimeOwner) saveWith(extra ...store.Item) error {
	n.pruneCommands()
	if err := n.persistState(extra...); err != nil {
		restored, cloneErr := n.persisted.rollbackSnapshot()
		if cloneErr == nil {
			n.state = restored
		}
		return err
	}
	persisted, err := n.state.rollbackSnapshot()
	if err != nil {
		return err
	}
	n.persisted = persisted
	return nil
}

func (n *runtimeOwner) handleRequest(ctx context.Context, request requestMessage) {
	request = request.withDefaults()
	if n.onRequest != nil && n.onRequest(ctx, request) {
		return
	}
	if n.handleFullSyncRequest(ctx, request) {
		return
	}
	if n.handleKeyRequest(ctx, request) {
		return
	}
	if n.handleVerifyRequest(ctx, request) {
		return
	}
	if n.handleWindowRequest(ctx, request) {
		return
	}
	if n.handleControlRequest(ctx, request) {
		return
	}
	if n.handleStageRequest(ctx, request) {
		return
	}
	switch request.kind {
	case "topology-result":
		n.topologyInFlight = false
		request.respond(responseMessage{})
	case "message":
		request.respond(responseMessage{err: n.handleEnvelope(ctx, request.envelope)})
	case "lookup", "stage-config", "receipt-gc":
		pc, ok := n.pipeline(request.pipeline, request.revision)
		if !ok {
			request.respond(responseMessage{err: errors.New("unknown pipeline configuration revision")})
			return
		}
		if request.kind == "stage-config" {
			request.respond(responseMessage{cfg: pc, control: n.state.Controls[request.pipeline]})
			return
		}
		if request.kind == "receipt-gc" {
			result := responseMessage{cfg: pc, configRevision: n.state.Config.Revision, control: n.persisted.Controls[request.pipeline]}
			if stagetask.CommandReceiptGCEnabled(pc) {
				result.receiptCompletion, result.err = n.receiptJobDone(request.pipeline)
			}
			request.respond(result)
			return
		}
		pending := n.state.Pending[request.pipeline]
		window := make([]*datav1alpha1.DataBatch, 0, len(n.state.Windows[request.pipeline]))
		for _, entry := range n.state.Windows[request.pipeline] {
			window = append(window, entry.Batch)
		}
		request.respond(responseMessage{cfg: pc, position: n.state.Positions[request.pipeline], pending: pending, control: fileinventory.CopyControl(n.state.Controls[request.pipeline]), window: window, replayHigh: n.state.ReplayWindows[request.pipeline]})
	case "outbound":
		if !n.acceptsRevision(request.batch.GetPipelineId(), request.revision) {
			request.respond(responseMessage{err: errors.New("source configuration was superseded")})
			return
		}
		batch := request.batch.DeepCopy()
		batch.Origin = n.config.GetId()
		batch.Revision = request.revision
		batch.Stage = "transform"
		pcNow, found := n.pipeline(batch.PipelineId, 0)
		if !found {
			request.respond(responseMessage{err: errors.New("unknown pipeline")})
			return
		}
		batch.Epoch = pcNow.Pipeline.Parameters.PositionEpoch
		if c := iproto.CloneMessage(n.state.Controls[batch.PipelineId]); c.Initialized {
			if c.Generation != request.control.Generation || c.Leadership != request.control.Leadership || c.Epoch != request.control.Epoch {
				request.respond(responseMessage{err: errors.New("source leadership was superseded")})
				return
			}
			batch.Generation = c.Generation
			batch.Leadership = c.Leadership
		}
		if pending, exists := n.state.Pending[batch.PipelineId]; exists {
			if pending.Epoch == batch.Epoch && pending.Id != batch.Id {
				request.respond(responseMessage{err: errors.New("pipeline already has a pending batch")})
				return
			}
			if pending.Epoch == batch.Epoch {
				if pending.Stage == "extract" {
					batch.Revision = pending.Revision
				} else {
					batch = iproto.CloneMessage(pending)
				}
				if batch.FullSyncId != "" {
					batch.Revision = request.revision
				}
				batch.Stage = "transform"
				batch.Generation = iproto.MessageOrEmpty(n.state.Controls[batch.PipelineId]).Generation
				batch.Leadership = iproto.MessageOrEmpty(n.state.Controls[batch.PipelineId]).Leadership
				batch.Origin = n.config.GetId()
			}
		}
		if pcNow.Pipeline.Parameters.Parallelism <= 1 || !strings.EqualFold(pcNow.Channel.Status, "START") {
			// Stopped pipelines replay retained work serially, without a new
			// source read or the parallel prepared-batch load gate.
			batch.Windowed = false
		}
		batch.WindowSequence = 0 // Forward always waits for each Load before advancing.
		pc, ok := n.pipeline(batch.PipelineId, batch.Revision)
		if !ok {
			request.respond(responseMessage{err: errors.New("unknown source pipeline")})
			return
		}
		archive, items, err := n.prepareFullSyncExtract(pc, batch)
		if err != nil {
			request.respond(responseMessage{err: err})
			return
		}
		// Validate once before admitting a batch to durable state. Heartbeat
		// snapshots then encode the owner's already validated typed batch.
		envelope, err := n.encoder.Envelope(runtimev1alpha1.KindData, batch.PipelineId, batch.Revision, batch)
		if err != nil {
			request.respond(responseMessage{err: err})
			return
		}
		started := time.Now()
		job, _, err := n.stagePublication(iproto.PipelineDataRoute(batch.PipelineId), envelope, pc.Token, batch.Id)
		if err == nil {
			n.state.Pending[batch.PipelineId] = batch
			// A stopped selector may be draining a raw reservation left by
			// a cancelled extractor. Persist its Lua result for any retry.
			if entries := n.state.Windows[batch.PipelineId]; len(entries) > 0 && entries[0].Batch.Id == batch.Id {
				entries[0] = PendingWindowBatch{Batch: batch}
			}
			if len(items) > 0 {
				n.state.FullSync[archive.CommandID] = archive
			}
			err = n.saveWith(items...)
		}
		workermodel.Trace(ctx, batch, "dispatch", "queued", started, 0, nil, err)
		if err != nil {
			request.respond(responseMessage{err: err})
			return
		}
		n.waits[batch.Id] = request.reply
		n.enqueue(job)
	case "telemetry":
		request.respond(responseMessage{err: n.reportTelemetry(request)})
	case "published":
		request.respond(responseMessage{err: n.applyPublicationResults([]publication.Result{request.publication})})
	case "data-ack":
		err := n.persistPublication(iproto.NodeRoute(request.pipeline, runtimev1alpha1.KindDataAck), request.ackEnvelope, request.ackToken, "")
		request.respond(responseMessage{err: err})
	case "config-ready":
		if n.transition != nil && n.transition.Revision == request.revision {
			n.retiring = nil // This revision joined every superseded worker.
			n.executionFailure = n.startWorkers(ctx)
			if err := n.executionFailure; err != nil {
				n.wg.Go(func() {
					timer := time.NewTimer(time.Second)
					defer timer.Stop()
					select {
					case <-ctx.Done():
						return
					case <-timer.C:
						n.submit(ctx, requestMessage{kind: "config-ready", revision: request.revision})
					}
				})
				request.respond(responseMessage{err: err})
				return
			}
			n.transitionReady = true
			n.finishConfigTransition(ctx)
		}
		request.respond(responseMessage{})
	case "error":
		if strings.EqualFold(request.status.Stage, "select") {
			delete(n.selected, request.status.PipelineId)
		}
		request.status.NodeId = n.config.GetId()
		if metav1.Time(request.status.At).IsZero() {
			request.status.At = metav1.Timestamp(time.Now().UTC())
		}
		if request.status.Position.GetFile() == "" && request.status.Position.GetGtid() == "" {
			request.status.Position = iproto.CloneMessage(n.state.Positions[request.status.PipelineId])
		}
		fields := request.log.Fields
		if fields == nil {
			fields = make(map[string]string)
		}
		fields["reason"] = request.status.Message
		fields["stage"] = strings.ToUpper(request.status.Stage)
		fields["config_revision"] = strconv.FormatUint(n.state.Config.Revision, 10)
		control := iproto.CloneMessage(n.state.Controls[request.status.PipelineId])
		fields["epoch"] = strconv.FormatUint(control.Epoch, 10)
		fields["generation"] = strconv.FormatUint(control.Generation, 10)
		fields["occurred_at"] = metav1.Time(request.status.At).Format(time.RFC3339Nano)
		fields["binlog_file"] = request.status.Position.GetFile()
		fields["binlog_offset"] = strconv.FormatUint(uint64(request.status.Position.GetOffset()), 10)
		if request.status.Position.GetGtid() != "" {
			fields["gtid"] = request.status.Position.GetGtid()
		}
		if pc, exists := n.pipeline(request.status.PipelineId, request.revision); exists {
			fields["channel_id"] = pc.Channel.Id
			fields["retry_limit"] = strconv.Itoa(int(pc.Pipeline.Parameters.RetryLimit))
			var pairIDs, sourceIDs, targetIDs []string
			for _, pair := range pc.Pairs {
				pairIDs = append(pairIDs, pair.Pair.Id)
				if !slices.Contains(sourceIDs, pair.Source.Id) {
					sourceIDs = append(sourceIDs, pair.Source.Id)
				}
				if !slices.Contains(targetIDs, pair.Target.Id) {
					targetIDs = append(targetIDs, pair.Target.Id)
				}
			}
			fields["pair_ids"], fields["source_ids"], fields["target_ids"] = strings.Join(pairIDs, ","), strings.Join(sourceIDs, ","), strings.Join(targetIDs, ",")
		}
		if request.metric.Failed > 0 {
			_ = n.reportTelemetry(requestMessage{metric: request.metric, status: request.status})
		} else {
			n.report(ctx, runtimev1alpha1.KindStatus, request.status.PipelineId, request.status)
		}
		n.report(ctx, runtimev1alpha1.KindLog, request.status.PipelineId, &telemetryv1alpha1.LogRecord{Id: metav1.NewID(), NodeId: n.config.GetId(), PipelineId: request.status.PipelineId, Level: "ERROR", Message: "pipeline worker failed", Fields: fields, At: request.status.At})
		slog.Error("pipeline worker failed", slog.String("pipeline_id", request.status.PipelineId), slog.String("stage", fields["stage"]), slog.String("reason", request.status.Message), slog.Any("details", fields))
		request.respond(responseMessage{})
	case "command-complete":
		var job journal.Publication
		if isKeyCommand(request.command.Action) && request.command.Status == "completed" {
			pc, _ := n.pipeline(request.command.PipelineId, 0)
			var err error
			job, err = n.stageReceiptJobDone(pc, request.command.Id, request.control)
			if err != nil {
				request.respond(responseMessage{err: err})
				return
			}
		}
		if isKeyCommand(request.command.Action) && request.command.Status == "failed" {
			// A batch that a failed key command left in flight must not keep the pipeline from starting.
			n.discardFullSyncBatch(request.command.PipelineId, request.command.Id)
		}
		n.state.Commands[request.command.Id] = commandForState(request.command)
		if isFullSync(request.command.Action) && request.command.Status == "completed" && !request.command.Position.IsZero() {
			n.state.Positions[request.command.PipelineId] = iproto.CloneMessage(request.command.Position)
		}
		err := n.saveReceiptJobDone(job)
		if err == nil || job.ID == "" {
			delete(n.workers, "command/"+request.command.Id)
			n.releaseKeyHold(request.command)
		}
		if err == nil {
			n.report(ctx, runtimev1alpha1.KindCommandAck, request.command.PipelineId, request.command)
		} else {
			logCommandNotKept(request.command, err)
		}
		request.respond(responseMessage{err: err})
	case "restart-ready":
		delete(n.stopping, request.command.PipelineId)
		cmd := iproto.CloneMessage(request.command)
		cmd.Status = "completed"
		if err := n.startWorkers(ctx); err != nil {
			cmd.Status = "failed"
			cmd.Message = "worker restart failed"
		}
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		n.state.Commands[cmd.Id] = iproto.CloneMessage(cmd)
		if err := n.save(); err == nil {
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		} else {
			logCommandNotKept(cmd, err)
		}
		request.respond(responseMessage{})
	default:
		request.respond(responseMessage{err: errors.New("unknown node owner request")})
	}
}

// pipeline returns the configuration that a pipeline has at a revision, or now when the revision is
// zero. An older revision is answered with the version that was in force at it, see
// configuration_history.go.
func (n *runtimeOwner) pipeline(id string, revision uint64) (*runtimev1alpha1.PipelineConfig, bool) {
	current := n.state.Config
	switch {
	case revision == 0 || revision == current.Revision:
		for _, pc := range current.Pipelines {
			if pc.Pipeline.Id == id {
				return iproto.CloneMessage(pc), true
			}
		}
	case revision < current.Revision:
		if pc, exists := n.historicalPipeline(id, revision); exists {
			return iproto.CloneMessage(pc), true
		}
	}
	return &runtimev1alpha1.PipelineConfig{}, false
}

func (n *runtimeOwner) handleEnvelope(ctx context.Context, envelope *runtimev1alpha1.Envelope) error {
	if envelope.Kind == runtimev1alpha1.KindData {
		return n.handlePreparedBatch(ctx, envelope)
	}
	if envelope.Kind == runtimev1alpha1.KindControl {
		return n.handleControlEnvelope(ctx, envelope)
	}
	if envelope.Kind == runtimev1alpha1.KindDataAck {
		pc, ok := n.pipeline(envelope.PipelineId, envelope.Revision)
		if !ok || !envelope.Verify(pc.Token) || !slices.Contains(pc.Pipeline.LoadNodes, envelope.NodeId) {
			return errors.New("invalid data acknowledgement")
		}
		var ack = &runtimev1alpha1.Ack{}
		if err := envelope.DecodePayload(ack); err != nil {
			return err
		}
		batch, exists := n.state.Pending[envelope.PipelineId]
		if !exists || batch.Id != ack.Id {
			return nil
		}
		// Leased selectors advance only on the replicated generation-fenced COMMIT.
		if batch.Generation != 0 {
			return nil
		}
		if !ack.Success {
			return errors.New("target rejected pending batch")
		}
		prior := iproto.CloneMessage(n.state.Positions[batch.PipelineId])
		if batch.Position.GetFile() != "" || batch.Position.GetGtid() != "" {
			n.state.Positions[batch.PipelineId] = iproto.CloneMessage(batch.Position)
		}
		delete(n.state.Pending, batch.PipelineId)
		n.completeBatchPublications(batch.Id)
		started := time.Now()
		err := n.save()
		workermodel.Trace(ctx, batch, "checkpoint", "saved", started, 0, nil, err)
		if err != nil {
			n.state.Pending[batch.PipelineId] = iproto.CloneMessage(batch)
			n.state.Positions[batch.PipelineId] = iproto.CloneMessage(prior)
			return err
		}
		if waiting := n.waits[batch.Id]; waiting != nil {
			select {
			case waiting <- responseMessage{}:
			default:
			}
			delete(n.waits, batch.Id)
		}
		n.report(ctx, runtimev1alpha1.KindStatus, batch.PipelineId, &telemetryv1alpha1.NodeStatus{NodeId: n.config.GetId(), PipelineId: batch.PipelineId, Stage: "select", Status: "running", Position: n.state.Positions[batch.PipelineId], At: metav1.Timestamp(time.Now().UTC())})
		return nil
	}
	// The checks below depend on nothing but the message, or on state that never
	// changes once recorded: a message that fails them can never be applied, so the
	// failure is permanent and the delivery is rejected instead of retried.
	if envelope.NodeId != n.config.GetId() || !envelope.Verify(n.config.GetMessageKey()) {
		return transport.Permanent(errors.New("invalid manager message authentication"))
	}
	switch envelope.Kind {
	case runtimev1alpha1.KindConfig:
		var cfg = &runtimev1alpha1.RuntimeConfig{}
		if err := envelope.DecodePayload(cfg); err != nil {
			return transport.Permanent(err)
		}
		if cfg.NodeId != n.config.GetId() || cfg.Revision != envelope.Revision {
			return transport.Permanent(errors.New("configuration identity mismatch"))
		}
		if err := n.validateRuntimeConfiguration(cfg); err != nil {
			return transport.Permanent(err)
		}
		if n.configHandler != nil {
			return n.configHandler(ctx, envelope, cfg)
		}
		if cfg.Revision < n.state.Config.Revision {
			return nil
		}
		if cfg.Revision > n.state.Config.Revision {
			if err := n.validateRuntimeConfiguration(cfg); err != nil {
				return transport.Permanent(err)
			}
			if err := n.checkHistory(cfg); err != nil {
				return err
			}
			old := iproto.CloneMessage(n.state.Config)
			old.History = nil
			n.recordHistory(old, cfg.History)
			cfg.History = nil
			n.state.Config = iproto.CloneMessage(cfg)
			n.resetEpochs(old, cfg)
			n.replayControls(ctx)
			if err := n.save(); err != nil {
				n.state.Config = iproto.CloneMessage(old)
				return err
			}
			// A later revision must also join workers retired by a previous
			// still-pending transition, before installing replacement callbacks.
			oldWorkers := append([]worker(nil), n.retiring...)
			for _, w := range n.workers {
				oldWorkers = append(oldWorkers, w)
				w.cancel()
			}
			n.retiring = oldWorkers
			n.workers = make(map[string]worker)
			n.transition = envelope
			n.transitionReady = false
			n.wg.Go(func() {
				for _, w := range oldWorkers {
					select {
					case <-w.done:
					case <-ctx.Done():
						return
					}
				}
				n.submit(ctx, requestMessage{kind: "config-ready", revision: cfg.Revision})
			})
			return nil
		}
		if n.transition != nil {
			return nil
		}
		n.report(ctx, runtimev1alpha1.KindConfigAck, "", &runtimev1alpha1.Ack{Id: envelope.Id, Revision: cfg.Revision, Success: true})
		return nil
	case runtimev1alpha1.KindCommand:
		var cmd = &runtimev1alpha1.Command{}
		if err := envelope.DecodePayload(cmd); err != nil {
			return transport.Permanent(err)
		}
		if cmd.NodeId != n.config.GetId() || !metav1.ValidID(cmd.Id) {
			return transport.Permanent(errors.New("invalid node command identity"))
		}
		if !validNodeCommandAction(cmd.Action) {
			return transport.Permanent(errors.New("unsupported node command"))
		}
		if runtimev1alpha1.VerifyAction(cmd.Action) {
			// A stage of a consistency check only reads, and leaves no record in the state: see verify.go.
			return n.startVerify(ctx, envelope.Revision, cmd)
		}
		if previous, exists := n.state.Commands[cmd.Id]; exists {
			if previous.Status != "running" || previous.FullSync != nil {
				n.report(ctx, runtimev1alpha1.KindCommandAck, previous.PipelineId, previous)
			}
			return nil
		}
		if err := n.validateSourceCommand(cmd); err != nil {
			return err
		}
		cmd.Status = "running"
		n.state.Commands[cmd.Id] = commandForState(cmd)
		if err := n.save(); err != nil {
			return err
		}
		if n.transition != nil {
			if isFullSync(cmd.Action) {
				// The command is durable. resumeFullSync starts it after the
				// configuration transition has joined the previous workers.
				return nil
			}
			cmd.Status = "failed"
			cmd.Message = "configuration transition is still draining workers"
			cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
			n.state.Commands[cmd.Id] = commandForState(cmd)
			if err := n.save(); err != nil {
				return err
			}
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
			return nil
		}
		switch cmd.Action {
		case "restart":
			if cmd.PipelineId != "" && n.stopping[cmd.PipelineId] {
				cmd.Status = "failed"
				cmd.Message = "pipeline restart is already in progress"
				break
			}
			oldWorkers := make([]worker, 0, 2)
			n.stopping[cmd.PipelineId] = true
			for _, prefix := range []string{"source/", "pipeline/"} {
				if w, exists := n.workers[prefix+cmd.PipelineId]; exists {
					oldWorkers = append(oldWorkers, w)
					w.cancel()
					delete(n.workers, prefix+cmd.PipelineId)
				}
			}
			n.wg.Go(func() {
				for _, w := range oldWorkers {
					select {
					case <-w.done:
					case <-ctx.Done():
						return
					}
				}
				n.submit(ctx, requestMessage{kind: "restart-ready", command: cmd})
			})
			return nil
		case "cancel-full-sync":
			var target *runtimev1alpha1.Command
			for _, candidate := range n.state.Commands {
				if candidate.PipelineId == cmd.PipelineId && candidate.Status == "running" && isFullSync(candidate.Action) {
					target = iproto.CloneMessage(candidate)
				}
			}
			if target == nil {
				cmd.Status = "failed"
				cmd.Message = "no running full sync to cancel"
				break
			}
			var running worker
			key := "command/" + target.Id
			if w, exists := n.workers[key]; exists {
				running = w
				w.cancel()
				delete(n.workers, key)
			}
			target.Message = "full sync cancelled by command " + cmd.Id
			n.wg.Go(func() {
				if running.done != nil {
					select {
					case <-running.done:
					case <-ctx.Done():
						return
					}
				}
				done := cmd
				if err := n.submit(ctx, requestMessage{kind: "full-sync-failed", command: target}).err; err != nil {
					done = iproto.CloneMessage(cmd)
					done.Status = "failed"
					done.Message = err.Error()
				} else {
					done = iproto.CloneMessage(cmd)
					done.Status = "completed"
				}
				done.CompletedAt = metav1.Timestamp(time.Now().UTC())
				n.submit(ctx, requestMessage{kind: "command-complete", command: done})
			})
			return nil
		case "reset-position":
			pc, exists := n.pipeline(cmd.PipelineId, 0)
			if !exists {
				return errors.New("unknown command pipeline")
			}
			if cmd.Position.IsZero() || !cmd.Position.Equal(pc.Pipeline.Parameters.StartPosition) || pc.Pipeline.Parameters.PositionEpoch == 0 || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) {
				cmd.Status, cmd.Message = "failed", "reset requires the current configured start position"
			} else if strings.EqualFold(pc.Channel.Status, "START") || n.transition != nil {
				cmd.Status = "failed"
				cmd.Message = "pause or stop channel before resetting position"
			} else if _, pending := n.state.Pending[cmd.PipelineId]; pending {
				cmd.Status = "failed"
				cmd.Message = "cannot reset position while batch awaits acknowledgement"
			} else if iproto.MessageOrEmpty(n.state.Controls[cmd.PipelineId]).Initialized {
				cmd.Status = "failed"
				cmd.Message = "reset requires a new configuration position epoch"
			} else {
				n.state.Positions[cmd.PipelineId] = iproto.CloneMessage(cmd.Position)
				cmd.Status = "completed"
			}
		case "delete-position":
			pc, exists := n.pipeline(cmd.PipelineId, 0)
			if !exists {
				return errors.New("unknown command pipeline")
			}
			if envelope.Revision != n.state.Config.Revision {
				cmd.Status = "failed"
				cmd.Message = "delete-position command configuration is stale"
			} else if !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) {
				cmd.Status = "failed"
				cmd.Message = "node is not assigned as selector"
			} else if pc.Pipeline.Parameters.PositionEpoch == 0 || !pc.Pipeline.Parameters.StartPosition.IsZero() {
				cmd.Status = "failed"
				cmd.Message = "delete-position requires a new empty position epoch"
			} else if !strings.EqualFold(pc.Channel.Status, "STOP") || n.transition != nil {
				cmd.Status = "failed"
				cmd.Message = "stop channel before deleting position"
			} else if _, pending := n.state.Pending[cmd.PipelineId]; pending {
				cmd.Status = "failed"
				cmd.Message = "cannot delete position while batch awaits acknowledgement"
			} else if _, control := n.state.Controls[cmd.PipelineId]; control {
				cmd.Status = "failed"
				cmd.Message = "cannot delete position while control state remains"
			} else if window, retained := n.state.Windows[cmd.PipelineId]; retained && len(window) > 0 {
				cmd.Status = "failed"
				cmd.Message = "cannot delete position while retained windows remain"
			} else if n.stopping[cmd.PipelineId] {
				cmd.Status = "failed"
				cmd.Message = "cannot delete position while pipeline is draining"
			} else if len(n.retiring) > 0 {
				cmd.Status = "failed"
				cmd.Message = "cannot delete position while workers are draining"
			} else if !cmd.Position.IsZero() {
				cmd.Status = "failed"
				cmd.Message = "delete-position does not accept a binlog position"
			} else {
				delete(n.state.Positions, cmd.PipelineId)
				delete(n.state.ReplayWindows, cmd.PipelineId)
				cmd.Status = "completed"
			}
		case "full-sync":
			n.startFullSync(ctx, cmd)
			return nil
		case "sync-keys", "delete-keys", runtimev1alpha1.RepairDeleteKeys:
			n.startKeySync(ctx, cmd)
			return nil
		case "read-position", "key-tables", "key-columns", "test-source", "list-databases", "list-tables", "list-columns":
			n.startCommand(ctx, cmd)
			return nil
		default:
			cmd.Status = "failed"
			cmd.Message = "unsupported node command"
		}
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		n.state.Commands[cmd.Id] = iproto.CloneMessage(cmd)
		if err := n.save(); err != nil {
			return err
		}
		n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		return nil
	default:
		return transport.Permanent(errors.New("unsupported node message"))
	}
}

func (n *runtimeOwner) isSource(pc *runtimev1alpha1.PipelineConfig) bool {
	if n.stopping[pc.Pipeline.Id] || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) {
		return false
	}
	if _, held := n.keyHolds[pc.Pipeline.Id]; held {
		// A key command has taken the source over, and the channel being started does not give it back: the
		// pipeline belongs to the command until it is done.
		return false
	}
	if !strings.EqualFold(pc.Channel.Status, "START") {
		if !strings.EqualFold(pc.Channel.Status, "STOP") && !strings.EqualFold(pc.Channel.Status, "PAUSE") {
			return false
		}
		batch, pending := n.state.Pending[pc.Pipeline.Id]
		if !pending && len(n.state.Windows[pc.Pipeline.Id]) == 0 {
			return false
		}
		if batch.FullSyncId != "" {
			return false
		}
		for _, entry := range n.state.Windows[pc.Pipeline.Id] {
			if entry.Batch.FullSyncId != "" {
				return false
			}
		}
		for _, command := range n.state.Commands {
			if command.PipelineId == pc.Pipeline.Id && command.Status == "running" && holdsPipeline(command.Action) {
				return false
			}
		}
	}
	if _, ok := n.bus.(transport.LeaseBus); ok {
		return true
	}
	return len(pc.Pipeline.SelectNodes) > 0 && pc.Pipeline.SelectNodes[0] == n.config.GetId()
}

func (n *runtimeOwner) startWorkers(ctx context.Context) error {
	for _, pc := range n.state.Config.Pipelines {
		if n.stopping[pc.Pipeline.Id] {
			continue
		}
		// The target subscription declares the durable Pipeline data queue before
		// the source starts publishing batches.
		if len(pc.Pipeline.LoadNodes) > 0 && pc.Pipeline.LoadNodes[0] == n.config.GetId() {
			if err := n.startPipelineQueue(ctx, pc); err != nil {
				return err
			}
		}
		if n.isSource(pc) {
			if _, exists := n.workers["source/"+pc.Pipeline.Id]; !exists {
				// This is a start, not a restart of a worker that failed: a new
				// configuration or a command to restart gives it a fresh start.
				n.sourceRestarts.forget(pc.Pipeline.Id)
				n.startSource(ctx, pc)
			}
		}
	}
	n.resumeFullSync(ctx)
	return nil
}

func (n *runtimeOwner) openSource(pc *runtimev1alpha1.PipelineConfig) (source.Processor, error) {
	return engine.New(pc, engine.WithStore(n.store))
}

func (n *runtimeOwner) startSource(ctx context.Context, pc *runtimev1alpha1.PipelineConfig) {
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	exit := &sourceExit{}
	readCtx, stopReading := context.WithCancel(workerCtx)
	n.workers["source/"+pc.Pipeline.Id] = worker{cancel: cancel, stopReading: stopReading, done: done, exit: exit}
	revision := n.state.Config.Revision
	task, err := source.New(source.Config{Pipeline: pc, Revision: revision, Factory: n.openSource, ReadContext: readCtx}, n.sourceCallbacks(), n.bus)
	reportFailure := n.workerError
	pipeline, sourceID := pc.Pipeline.Id, workermodel.SourceID(pc)
	n.wg.Go(func() {
		defer close(done)
		defer cancel()
		begun := time.Now()
		defer func() { exit.ran = time.Since(begun) }()
		if err != nil {
			exit.failed = true
			reportFailure(workerCtx, pipeline, "select", err, workermodel.Failure{Revision: revision, SourceID: sourceID})
			return
		}
		exit.failed = task.Run(workerCtx) != nil && workerCtx.Err() == nil
	})
}

func (n *runtimeOwner) publish(ctx context.Context, route string, envelope *runtimev1alpha1.Envelope, token string) error {
	job, err := n.encoder.Job(envelope, route, token, "")
	if err != nil {
		return err
	}
	return n.sender.Publish(ctx, job.Route, job.Body)
}
func (n *runtimeOwner) report(ctx context.Context, kind, pipeline string, payload proto.Message) {
	envelope, err := n.reportEnvelope(kind, pipeline, payload)
	if err == nil && envelope.Id != "" {
		err = n.persistReport(envelope)
	}
	if err != nil {
		n.noteReportFailure(kind, pipeline, err)
	}
}

func (n *runtimeOwner) reportEnvelope(kind, pipeline string, payload proto.Message) (*runtimev1alpha1.Envelope, error) {
	switch value := payload.(type) {
	case *telemetryv1alpha1.NodeStatus:
		value = iproto.CloneMessage(value)
		value.NodeId = n.config.GetId()
		if metav1.Time(value.At).IsZero() {
			value.At = metav1.Timestamp(time.Now().UTC())
		}
		control := iproto.CloneMessage(n.state.Controls[pipeline])
		value.Epoch, value.Generation, value.Leadership = control.Epoch, control.Generation, control.Leadership
		if pc, exists := n.pipeline(pipeline, 0); exists {
			value.Epoch = pc.Pipeline.Parameters.PositionEpoch
		}
		value.Stage = strings.ToUpper(value.Stage)
		value.Status = strings.ToUpper(value.Status)
		payload = iproto.CloneMessage(value)
	case *telemetryv1alpha1.LogRecord:
		value = iproto.CloneMessage(value)
		value.NodeId, value.PipelineId = n.config.GetId(), pipeline
		value.Level = strings.ToUpper(value.Level)
		payload = iproto.CloneMessage(value)
	case *runtimev1alpha1.Command:
		if value.Status == "running" && (value.FullSync == nil || value.FullSync.Attempt == 0) {
			return &runtimev1alpha1.Envelope{}, nil
		}
		payload = &runtimev1alpha1.Ack{Id: value.Id, Revision: n.state.Config.Revision, Success: value.Status == "completed", Message: value.Message, Position: value.Position, Metadata: value.Metadata, FullSync: value.FullSync}
	}
	return n.encoder.Envelope(kind, pipeline, n.state.Config.Revision, payload)
}

// reportPublication normalizes a report under the owner before encoding its immutable body.
func (n *runtimeOwner) reportPublication(kind, pipeline string, payload proto.Message) (journal.Publication, error) {
	envelope, err := n.reportEnvelope(kind, pipeline, payload)
	if err != nil {
		return journal.Publication{}, err
	}
	return n.encoder.Job(envelope, iproto.ManagerRoute(kind, n.config.GetId()), n.config.GetMessageKey(), "")
}

func (n *runtimeOwner) persistPublication(route string, envelope *runtimev1alpha1.Envelope, token, batchID string) error {
	job, added, err := n.stagePublication(route, envelope, token, batchID)
	if err != nil {
		return err
	}
	if added && n.deferring {
		n.deferred = append(n.deferred, job)
		return nil
	}
	if added {
		if err = n.save(); err != nil {
			delete(n.state.Outbox, job.ID)
			return err
		}
	}
	n.enqueue(job)
	return nil
}

// batchSaves runs fn with publication saves deferred, then commits the state
// changes and every publication fn staged in one durable save. Publications
// are enqueued only after that save, as persistPublication does. fn's error is
// returned after the save so that state fn already changed is not lost.
// mustSave forces the save even when fn staged no publication.
func (n *runtimeOwner) batchSaves(mustSave bool, fn func() error) error {
	if n.deferring {
		return fn()
	}
	n.deferring = true
	err := fn()
	n.deferring = false
	jobs := n.deferred
	n.deferred = nil
	if len(jobs) == 0 && !mustSave {
		return err // Nothing was staged, so there is nothing new to persist.
	}
	if saveErr := n.save(); saveErr != nil {
		for _, job := range jobs {
			delete(n.state.Outbox, job.ID)
		}
		return saveErr
	}
	for _, job := range jobs {
		n.enqueue(job)
	}
	return err
}

// stagePublication admits a publication to the owner's outbox without writing a
// snapshot. added reports whether the outbox changed and still needs a save; the
// caller must save before enqueueing the returned job.
func (n *runtimeOwner) stagePublication(route string, envelope *runtimev1alpha1.Envelope, token, batchID string) (job journal.Publication, added bool, err error) {
	if batchID != "" {
		var incoming publicationMetadata
		decoded := false
		for _, existing := range n.state.Outbox {
			if existing.BatchID == batchID && existing.Route == route {
				if !decoded {
					incoming, err = publicationMetadataFromEnvelope(envelope)
					if err != nil {
						return journal.Publication{}, false, err
					}
					decoded = true
				}
				metadata, _, err := n.metadataForPublication(existing)
				if err != nil {
					return journal.Publication{}, false, err
				}
				if metadata.sameDelivery(incoming) {
					return existing, false, nil
				}
			}
		}
	}
	job, err = n.encoder.Job(envelope, route, token, batchID)
	if err != nil {
		return journal.Publication{}, false, err
	}
	class := outboxClass(route)
	if n.outboxCount(class) >= outboxLimit(class) {
		return journal.Publication{}, false, errors.New("node report outbox is full")
	}
	n.state.Outbox[job.ID] = job
	return job, true, nil
}
func (n *runtimeOwner) enqueue(job journal.Publication) {
	if n.publishing[job.ID] {
		return
	}
	// A mandatory, durably received delivery remains in the durable outbox
	// until remote COMMIT. Repeating it while SQL is busy only adds duplicate
	// work. Failed/unknown sends retry; bounded source waits and a new claim
	// recover discarded deliveries, and restart replays the durable outbox.
	if job.BatchID != "" && !n.publishedAt[job.ID].IsZero() {
		return
	}
	if n.publishingBytes+len(job.Body) > 2*runtimev1alpha1.MaxWireSize {
		return
	}
	if n.publishJobs.Push(job) == nil {
		n.publishing[job.ID] = true
		n.publishingSizes[job.ID] = len(job.Body)
		n.publishingBytes += len(job.Body)
	}
}
func (n *runtimeOwner) hello(ctx context.Context) {
	n.report(ctx, runtimev1alpha1.KindHello, "", n.helloPayload())
}

func (n *runtimeOwner) helloPayload() *runtimev1alpha1.Hello {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	workers := int64(0)
	for _, w := range n.workers {
		select {
		case <-w.done:
		default:
			workers++
		}
	}
	capabilities := []string{
		runtimev1alpha1.CapabilityVerify, runtimev1alpha1.CapabilityVerifyRepair,
		runtimev1alpha1.CapabilityVerifyRepairDelete,
		runtimev1alpha1.CapabilityPipelineConfiguration, runtimev1alpha1.CapabilityTargetOrderedSETL,
		runtimev1alpha1.CapabilityBoundedFullSync, runtimev1alpha1.CapabilitySnapshotResume,
		runtimev1alpha1.CapabilitySnapshotResumeLua,
		runtimev1alpha1.CapabilityAtomicLoadReceipt,
		runtimev1alpha1.CapabilityAtomicReceiptGC,
		runtimev1alpha1.CapabilityAtomicCommandReceiptGC,
	}
	if _, ok := n.store.(store.KeyRangeLister); ok {
		if _, ok := n.store.(store.Transactor); ok {
			capabilities = append(capabilities, runtimev1alpha1.CapabilityConsistentSnapshotResume)
		}
	}
	return &runtimev1alpha1.Hello{Name: n.config.GetName(), Revision: n.state.Config.Revision, Version: "xdts-go-v1", System: &corev1alpha1.SystemInfo{Os: runtime.GOOS, Architecture: runtime.GOARCH, Cpus: int64(runtime.NumCPU()), Goroutines: int64(runtime.NumGoroutine()), HeapAlloc: memory.HeapAlloc, HeapSys: memory.HeapSys, UptimeSeconds: int64(time.Since(n.startedAt).Seconds()), Workers: workers + n.pipelineWorkers, Version: "xdts-go-v1", Capabilities: capabilities}}
}

func (n *runtimeOwner) workerError(ctx context.Context, pipeline, stage string, failure error, work workermodel.Failure) {
	if ctx.Err() != nil || failure == nil {
		return
	}
	message, fields := engine.ErrorDetails(failure)
	workerID := stage + "/" + pipeline
	if stage == "select" {
		workerID = "source/" + pipeline
	}
	fields["worker_id"] = workerID
	fields["revision"] = strconv.FormatUint(work.Revision, 10)
	if work.BatchID != "" {
		fields["batch_id"] = work.BatchID
		fields["event_count"] = strconv.Itoa(work.EventCount)
	}
	if work.SourceID != "" {
		fields["source_id"] = work.SourceID
	}
	fields["attempts"] = strconv.Itoa(work.Attempts)
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	n.submit(bounded, requestMessage{kind: "error", revision: work.Revision, metric: work.Metric, status: &telemetryv1alpha1.NodeStatus{PipelineId: pipeline, Stage: stage, Status: "error", Message: message, Position: work.Position, At: metav1.Timestamp(time.Now().UTC())}, log: &telemetryv1alpha1.LogRecord{Fields: fields}})
}

func (n *runtimeOwner) startCommand(ctx context.Context, cmd *runtimev1alpha1.Command) {
	workerCtx, workerCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	n.workers["command/"+cmd.Id] = worker{cancel: workerCancel, done: done}
	pc, exists := n.pipeline(cmd.PipelineId, 0)
	if runtimev1alpha1.PipelineInspection(cmd.Action) {
		exists = exists && slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId())
	} else if cmd.Action == "test-source" || strings.HasPrefix(cmd.Action, "list-") {
		pc = &runtimev1alpha1.PipelineConfig{
			Pipeline: &corev1alpha1.Pipeline{Id: "test-source", Parameters: &corev1alpha1.PipelineParameters{}},
			Channel:  &corev1alpha1.Channel{},
			Pairs: []*runtimev1alpha1.PairConfig{{
				Pair: &corev1alpha1.DataMediaPair{
					Id:          "test-source",
					SourceTable: &corev1alpha1.TableConfig{Schema: "*", Name: "*"},
					TargetTable: &corev1alpha1.TableConfig{Schema: "*", Name: "*"},
				},
				Source: cmd.SourceConfig,
				Target: cmd.SourceConfig,
			}},
		}
		exists = true
	}
	inspector, err := source.NewInspector(cmd, pc, exists, nil)
	complete := func(result *runtimev1alpha1.Command) {
		n.submit(ctx, requestMessage{kind: "command-complete", command: result})
	}
	n.wg.Go(func() {
		defer close(done)
		defer workerCancel()
		var result = &runtimev1alpha1.Command{}
		if err != nil {
			result = iproto.CloneMessage(cmd)
			result.Status, result.Message = "failed", err.Error()
			result.CompletedAt = metav1.Timestamp(time.Now().UTC())
		} else {
			result = inspector.Run(workerCtx)
		}
		complete(result)
	})
}

// newRuntimeOwner loads and validates durable state before starting any workers.
func newRuntimeOwner(cfg *corev1alpha1.NodeBootstrap, persistence store.Interface, bus transport.Bus) (*runtimeOwner, error) {
	if !metav1.ValidID(cfg.GetId()) || len(cfg.GetMessageKey()) < 16 || cfg.HeartbeatIntervalDuration() <= 0 {
		return nil, errors.New("invalid node bootstrap configuration")
	}
	if persistence == nil || bus == nil {
		return nil, errors.New("node dependencies are required")
	}
	n := &runtimeOwner{requests: queue.New[requestMessage](128), startupDone: make(chan struct{}), ownerDone: make(chan struct{}), config: cfg, store: persistence, journal: journal.New(persistence), bus: bus, logs: queue.New[*telemetryv1alpha1.LogRecord](1024), workers: make(map[string]worker), waits: make(map[string]chan responseMessage), publishJobs: queue.New[journal.Publication](128), publishing: make(map[string]bool), stopping: make(map[string]bool), keyHolds: make(map[string]string)}
	n.encoder = publication.NewEncoder(cfg.GetId())
	n.sender = publication.NewSender(bus)
	stages, stageErr := stagetask.New(stagetask.Config{NodeID: cfg.GetId(), Factory: engineFactory(persistence)}, n.stageCallbacks(), n.encoder, n.sender)
	if stageErr != nil {
		return nil, stageErr
	}
	n.stages = stages
	n.startedAt = time.Now()
	n.selected = make(map[string]*runtimev1alpha1.PipelineControl)
	n.claims = make(map[string]*runtimev1alpha1.PipelineControl)
	n.publishedAt = make(map[string]time.Time)
	n.ackReports = make([]ackReport, 0, maxAckReports)
	n.claimReports = make([]claimReport, 0, maxClaimReports)
	n.observationIDs = make(map[string]bool)
	n.publishingSizes = make(map[string]int)
	n.publishResults = queue.New[publication.Result](publication.MaxResults)
	var snapshot nodeSnapshot
	if _, err := persistence.Load("node", &snapshot); err != nil {
		return nil, err
	}
	n.state = snapshot.state
	if snapshot.docs != nil {
		if err := n.loadSplitState(); err != nil {
			return nil, err
		}
		if err := n.loadBatchDocs(snapshot.docs); err != nil {
			return nil, err
		}
		n.docsPersisted = true
	}
	if n.state.Config == nil {
		n.state.Config = &runtimev1alpha1.RuntimeConfig{}
	}
	if n.state.Config.NodeId != "" && n.state.Config.NodeId != cfg.GetId() {
		return nil, errors.New("persisted node identity differs from bootstrap")
	}
	if err := n.validateRuntimeConfiguration(n.state.Config); err != nil {
		return nil, fmt.Errorf("persisted node configuration is invalid: %w", err)
	}
	for revision, historical := range n.state.History {
		if err := n.validateRuntimeConfiguration(historical); err != nil {
			return nil, fmt.Errorf("persisted node configuration history revision %d is invalid: %w", revision, err)
		}
	}
	if n.state.Controls == nil {
		n.state.Controls = make(map[string]*runtimev1alpha1.PipelineControl)
	}
	if n.state.Windows == nil {
		n.state.Windows = make(map[string][]PendingWindowBatch)
	}
	if n.state.DeferredControls == nil {
		n.state.DeferredControls = make(map[string][]byte)
	}
	if n.state.Stages == nil {
		n.state.Stages = make(map[string]journal.Record)
	}
	if n.state.History == nil {
		n.state.History = make(map[uint64]*runtimev1alpha1.RuntimeConfig)
	}
	n.compactHistory()
	if n.state.Positions == nil {
		n.state.Positions = make(map[string]*corev1alpha1.Position)
	}
	if n.state.Pending == nil {
		n.state.Pending = make(map[string]*datav1alpha1.DataBatch)
	}
	if n.state.Commands == nil {
		n.state.Commands = make(map[string]*runtimev1alpha1.Command)
	}
	if n.state.FullSync == nil {
		n.state.FullSync = make(map[string]FullSyncManifest)
	}
	if n.state.ReplayWindows == nil {
		n.state.ReplayWindows = make(map[string]string)
	}
	if n.state.Outbox == nil {
		n.state.Outbox = make(map[string]journal.Publication)
	}
	if err := n.initializeMetricCounters(); err != nil {
		return nil, err
	}
	if err := n.validateFullSyncState(); err != nil {
		return nil, err
	}
	pruned := n.pruneCommands()
	for id, cmd := range n.state.Commands {
		cmd = iproto.CloneMessage(cmd)
		if !validNodeCommandAction(cmd.Action) {
			return nil, errors.New("unsupported persisted node command")
		}
		if cmd.SourceConfig != nil {
			return nil, errors.New("persisted command contains source credentials")
		}
		if cmd.Status == "running" && !isFullSync(cmd.Action) {
			cmd.Status = "failed"
			cmd.Message = "node restarted during command execution"
			cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
			// A key command that ends here is done like any other: its keys are not kept.
			n.state.Commands[id] = commandForState(cmd)
		}
	}
	if err := n.initializeStageJournal(); err != nil {
		return nil, err
	}
	persisted, err := n.state.rollbackSnapshot()
	if err != nil {
		return nil, err
	}
	n.persisted = persisted
	if pruned {
		if err := n.save(); err != nil {
			return nil, err
		}
	}
	return n, nil
}
