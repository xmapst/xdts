package node

import (
	"testing"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/stage"
	"xdts.io/mysql/internal/transport"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func TestOrderedLoadRestoresPreparedWindowAndStopsAtGaps(t *testing.T) {
	db := testStorage(t)
	boot := bootstrap()
	boot.Id = "target"
	pc := pipelineConfig()
	pc.TargetOrdered = true
	pipeline := pc.Pipeline.Id
	restore := func() *runtimeOwner {
		t.Helper()
		n, err := newRuntimeOwner(boot, db, &testBus{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := restore()
	if err := n.installConfiguration(&runtime.RuntimeConfig{NodeId: boot.Id, Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}); err != nil {
		t.Fatal(err)
	}
	control := &runtime.PipelineControl{PipelineId: pipeline, SourceId: "src", Generation: 1, Leadership: "leader", Initialized: true}
	n.state.Controls[pipeline] = control.DeepCopy()
	position := &core.Position{File: "bin.000001", Offset: 24}
	prepare := func(id string, sequence uint64) (*data.DataBatch, error) {
		t.Helper()
		batch := &data.DataBatch{Id: id, PipelineId: pipeline, Origin: "source", Stage: "load", Windowed: true, WindowSequence: sequence, Revision: 1, Generation: 1, Leadership: "leader", Position: position}
		job, err := n.encoder.Build(runtime.KindData, pipeline, 1, batch, iproto.PipelineDataRoute(pipeline), pc.Token, id)
		if err != nil {
			t.Fatal(err)
		}
		_, err = n.saveOrderedTransform(requestMessage{
			batch: batch, stageKey: stage.Key(batch, "transform"),
			stageRecord: journal.Record{At: time.Now().UTC(), Jobs: []journal.Publication{job}},
			metric:      &telemetry.Metric{PipelineId: pipeline, Stage: "transform"},
			status:      &telemetry.NodeStatus{PipelineId: pipeline, Stage: "transform", Status: "running"},
		})
		return batch, err
	}
	second, err := prepare("second", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prepare("conflict", 2); !transport.IsPermanent(err) {
		t.Fatalf("conflicting transform returned %v", err)
	}
	n = restore()
	if result := n.nextOrderedLoad(pipeline, ""); result.err != nil || result.stageKey != "" {
		t.Fatalf("loader crossed an unprepared sequence: %+v", result)
	}
	first, err := prepare("first", 1)
	if err != nil {
		t.Fatal(err)
	}
	checkNext := func(want *data.DataBatch) string {
		t.Helper()
		result := n.nextOrderedLoad(pipeline, "")
		if result.err != nil || len(result.stageRecord.Jobs) != 1 {
			t.Fatalf("loader did not return %s: %v", want.Id, result.err)
		}
		envelope, err := runtime.DecodeEnvelope(result.stageRecord.Jobs[0].Body)
		if err != nil || envelope.GetData().GetId() != want.Id {
			t.Fatalf("loader returned wrong batch: %v", err)
		}
		if ok, err := n.checkOrderedLoad(want); !ok || err != nil {
			t.Fatalf("ordered load validation did not accept %s: %v", want.Id, err)
		}
		return result.stageKey
	}
	key := checkNext(first)
	if result := n.nextOrderedLoad(pipeline, key); result.err != nil || result.stageKey != key || len(result.stageRecord.Jobs) != 0 {
		t.Fatalf("loader advanced before receiving durable COMMIT: %+v", result)
	}
	commit := control.DeepCopy()
	commit.Id, commit.Kind, commit.BatchId, commit.Position, commit.WindowSequence = "commit-first", "COMMIT", first.Id, position, 1
	envelope, err := runtime.NewEnvelope(runtime.KindControl, boot.Id, pipeline, 1, commit)
	if err != nil {
		t.Fatal(err)
	}
	if err := envelope.Sign(pc.Token); err != nil {
		t.Fatal(err)
	}
	if err := n.handleControlEnvelope(t.Context(), envelope); err != nil {
		t.Fatal(err)
	}
	checkNext(second) // Equal binlog positions still have distinct sequence numbers.
	control.Generation, control.Leadership = 2, "new-leader"
	if !n.reconcileOrderedReady(control) || len(n.state.OrderedReady[pipeline]) != 0 {
		t.Fatalf("superseded prepared work remained in the ordered index")
	}
}
