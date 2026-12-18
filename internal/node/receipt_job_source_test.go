package node

import (
	"errors"
	"testing"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/store"
	core "xdts.io/mysql/proto/core/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

type receiptJobTestStore struct {
	*store.SQLite
	fail bool
}

func (s *receiptJobTestStore) Apply(items []store.Item) error {
	if s.fail {
		return errors.New("test save failure")
	}
	return s.SQLite.Apply(items)
}

func TestFullSyncStagesReceiptProofWithSuccessfulCompletion(t *testing.T) {
	db := &receiptJobTestStore{SQLite: testStorage(t)}
	restore := func() *runtimeOwner {
		t.Helper()
		n, err := newRuntimeOwner(bootstrap(), db, &testBus{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := restore()
	pc := pipelineConfig()
	pc.Channel.Status = "STOP"
	pc.Pairs[0].Target.Properties = map[string]string{
		database.AtomicReceiptSchemaProperty:    "xdts_meta",
		database.AtomicReceiptGCProperty:        "true",
		database.AtomicCommandReceiptGCProperty: "true",
	}
	pipelineID := pc.Pipeline.Id
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	position := &core.Position{File: "bin.000001", Offset: 100}
	cmd := &runtime.Command{Id: "full-copy", PipelineId: pipelineID, Action: "full-sync", Status: "running"}
	n.state.Commands[cmd.Id] = cmd.DeepCopy()
	n.state.FullSync[cmd.Id] = FullSyncManifest{AttemptID: "scan", CommandID: cmd.Id, PipelineID: pipelineID, Revision: 1, Position: position.DeepCopy(),
		Progress: &runtime.FullSyncProgress{Attempt: 1, Stage: "STREAMING", ScannedRows: 4, LoadedRows: 4, TotalBatches: 2, CompletedBatches: 2}}
	claim := &runtime.PipelineControl{PipelineId: pipelineID, SourceId: pc.Pipeline.SourceId, Generation: 3, Leadership: "scan-leader", Initialized: true}
	n.state.Positions[pipelineID] = position
	if err := n.save(); err != nil {
		t.Fatal(err)
	}
	finish := func() error {
		reply := make(chan responseMessage, 1)
		n.handleFullSyncRequest(t.Context(), requestMessage{kind: "full-sync-finish", command: cmd, reply: reply, control: claim, fullSync: FullSyncManifest{AttemptID: "scan"}})
		return (<-reply).err
	}
	db.fail = true
	if _, retry := errors.AsType[*receiptJobCompletionError](finish()); !retry {
		t.Fatal("saving completion did not return a retryable failure")
	}
	n = restore()
	if n.state.Commands[cmd.Id].Status != "running" || len(n.state.Outbox) != 0 {
		t.Fatal("receipt proof escaped a failed completion save")
	}
	db.fail = false
	if err := finish(); err != nil {
		t.Fatal(err)
	}
	n = restore()
	if n.state.Commands[cmd.Id].Status != "completed" || len(n.state.FullSync) != 0 {
		t.Fatal("successful command state was not saved")
	}
	proofs := 0
	for _, job := range n.state.Outbox {
		if job.Route != iproto.ControlRoute(pipelineID) {
			continue
		}
		envelope, err := runtime.DecodeEnvelope(job.Body)
		if err != nil {
			t.Fatal(err)
		}
		proof := envelope.GetControl()
		if job.BatchID != "" || envelope.GetRevision() != 1 || !envelope.Verify(pc.GetToken()) || proof.GetKind() != iproto.ControlReceiptJobDone || proof.GetCorrelationId() != cmd.Id || proof.GetGeneration() != claim.GetGeneration() || proof.GetLeadership() != claim.GetLeadership() || !proof.GetInitialized() {
			t.Fatalf("invalid durable proof: %v", envelope)
		}
		proofs++
	}
	if proofs != 1 {
		t.Fatalf("durable proof count = %d, want 1", proofs)
	}
}
