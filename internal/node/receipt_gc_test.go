package node

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/iproto"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestAtomicReceiptReplayUsesDurableCheckpoint(t *testing.T) {
	control := &runtime.PipelineControl{
		PipelineId: "pipeline", BatchId: "confirmed", Epoch: 2, Generation: 3,
		Leadership: "leader", Initialized: true, Position: &core.Position{File: "bin.000003", Offset: 20},
	}
	n := &runtimeOwner{
		persisted: RuntimeState{Controls: map[string]*runtime.PipelineControl{"pipeline": control}},
		state:     RuntimeState{Controls: map[string]*runtime.PipelineControl{"pipeline": control.DeepCopy()}},
	}
	n.state.Controls["pipeline"].Position.Offset = 40
	for _, test := range []struct {
		id         string
		offset     uint32
		generation uint64
		want       bool
	}{
		{id: "confirmed", offset: 20, generation: 3, want: false},
		{id: "older", offset: 18, generation: 3, want: false},
		{id: "same-position", offset: 20, generation: 3, want: true},
		{id: "pending", offset: 24, generation: 3, want: true},
		{id: "superseded", offset: 30, generation: 2, want: false},
	} {
		t.Run(test.id, func(t *testing.T) {
			batch := &data.DataBatch{
				Id: test.id, PipelineId: control.PipelineId, Epoch: control.Epoch,
				Generation: test.generation, Leadership: control.Leadership,
				Position: &core.Position{File: control.Position.File, Offset: test.offset},
			}
			if got := n.checkReceiptLoad(batch); got != test.want {
				t.Fatalf("load eligibility = %t, want %t", got, test.want)
			}
		})
	}
}

func TestCatchupReceiptLoadIsFencedByItsTrueGTIDAndDurableBarrier(t *testing.T) {
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"
	checkpoint := &runtime.PipelineControl{PipelineId: "pipe", SourceId: "source", Generation: 2, Leadership: "lease",
		Initialized: true, BatchId: "replay", Position: &core.Position{Gtid: sid + ":1-5"}}
	n := &runtimeOwner{
		persisted:          RuntimeState{Controls: map[string]*runtime.PipelineControl{"pipe": checkpoint}},
		state:              RuntimeState{Controls: map[string]*runtime.PipelineControl{"pipe": checkpoint.DeepCopy()}},
		receiptCompletions: map[string]*runtime.PipelineControl{"pipe": nil},
	}
	gtid := sid + ":6"
	transaction := fmt.Sprintf("%x", sha256.Sum256([]byte("pipe\x00source\x00"+gtid)))
	batch := &data.DataBatch{Id: "replay", FullSyncId: "command", PipelineId: "pipe", Generation: checkpoint.Generation,
		Leadership: checkpoint.Leadership, Position: checkpoint.Position.DeepCopy(),
		Events: []*data.RowEvent{{SourceGtid: gtid, TransactionId: transaction}}}
	assertReady := func(want bool) {
		t.Helper()
		if ready, err := n.checkCommandReceiptLoad(batch); ready != want || err != nil {
			t.Fatalf("catch-up load eligibility = %t, %v, want %t", ready, err, want)
		}
	}
	n.state.Controls["pipe"].Position.Gtid = sid + ":1-6"
	assertReady(true) // The owner has not persisted a newer checkpoint yet.
	checkpoint.Position.Gtid = sid + ":1-5:7"
	assertReady(true)
	checkpoint.Position.Gtid = sid + ":1-6"
	assertReady(false) // The durable checkpoint allows collection without command GC.
}

func TestCommandReceiptCompletionFencesOnlyTheDurablyClosedJob(t *testing.T) {
	db := testStorage(t)
	boot := bootstrap()
	boot.Id = "target"
	pc := pipelineConfig()
	pc.Pairs[0].Target.Properties = map[string]string{
		database.AtomicReceiptSchemaProperty:    "xdts_meta",
		database.AtomicReceiptGCProperty:        "true",
		database.AtomicCommandReceiptGCProperty: "true",
	}
	checkpoint := &runtime.PipelineControl{
		PipelineId: pc.Pipeline.Id, SourceId: pc.Pairs[0].Source.Id,
		Generation: 4, SnapshotGeneration: 2, Leadership: "leader", Initialized: true,
	}
	open := func() *runtimeOwner {
		t.Helper()
		n, err := newRuntimeOwner(boot, db, &testBus{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := open()
	if err := n.installConfiguration(&runtime.RuntimeConfig{NodeId: boot.Id, Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}); err != nil {
		t.Fatal(err)
	}
	n.state.Controls[checkpoint.PipelineId] = checkpoint
	if err := n.save(); err != nil {
		t.Fatal(err)
	}
	proof := checkpoint.DeepCopy()
	proof.Id, proof.Kind, proof.CorrelationId = "completion", iproto.ControlReceiptJobDone, "command"
	send := func(nodeID string) error {
		t.Helper()
		envelope, err := runtime.NewEnvelope(runtime.KindControl, nodeID, proof.PipelineId, 1, proof)
		if err != nil {
			t.Fatal(err)
		}
		if err := envelope.Sign(pc.Token); err != nil {
			t.Fatal(err)
		}
		return n.handleControlEnvelope(t.Context(), envelope)
	}
	batch := &data.DataBatch{Id: "chunk", PipelineId: checkpoint.PipelineId, Generation: checkpoint.Generation,
		SnapshotGeneration: checkpoint.SnapshotGeneration, Leadership: checkpoint.Leadership, FullSyncId: proof.CorrelationId}
	assertReady := func(want bool) {
		t.Helper()
		if ready, err := n.checkCommandReceiptLoad(batch); ready != want || err != nil {
			t.Fatalf("command load eligibility = %t, %v, want %t", ready, err, want)
		}
	}
	assertReady(true)
	batch.SnapshotGeneration = 3
	if ready, err := n.checkCommandReceiptLoad(batch); ready || err == nil {
		t.Fatalf("snapshot from another run is ready = %t, err = %v", ready, err)
	}
	batch.SnapshotGeneration = 0 // Catch-up transactions share the command and active claim.
	assertReady(true)
	batch.SnapshotGeneration = checkpoint.SnapshotGeneration
	if err := send(boot.Id); err == nil {
		t.Fatal("a Load node was allowed to close the source command")
	}
	assertReady(true)
	proof.SnapshotGeneration = 3
	if err := send(pc.Pipeline.SelectNodes[0]); err == nil {
		t.Fatal("a completion from another snapshot was allowed to close the source command")
	}
	assertReady(true)
	proof.SnapshotGeneration = checkpoint.SnapshotGeneration
	if err := send(pc.Pipeline.SelectNodes[0]); err != nil {
		t.Fatal(err)
	}
	n = open()
	assertReady(false)
	batch.FullSyncId = "other-command"
	assertReady(true)
	batch.Generation--
	assertReady(false)
}
