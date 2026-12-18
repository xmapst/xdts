package node

import (
	"slices"
	"testing"

	"xdts.io/mysql/internal/transport"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

// A partition may leave extracted batches in flight while the target's later
// acknowledgement arrives first. The source must keep the whole uncommitted
// prefix across process restarts, even after the first acknowledgement arrives.
func TestRecoveryFaultPartitionBacklogAndSourceRestart(t *testing.T) {
	db := testStorage(t)
	pc := pipelineConfig()
	pc.Pipeline.Parameters.Parallelism = 4
	control := &runtime.PipelineControl{PipelineId: "orders", SourceId: "src", Generation: 1, Leadership: "leader", Initialized: true,
		Position: &core.Position{File: "bin.000001", Offset: 4}}
	restart := func() *runtimeOwner {
		t.Helper()
		owner, err := newRuntimeOwner(bootstrap(), db, &testBus{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return owner
	}
	owner := restart()
	owner.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	owner.state.Controls["orders"] = control.DeepCopy()
	batches := []*data.DataBatch{
		{Id: "one", PipelineId: "orders", Stage: "extract", Position: &core.Position{File: "bin.000001", Offset: 10}},
		{Id: "two", PipelineId: "orders", Stage: "extract", Position: &core.Position{File: "bin.000001", Offset: 20}},
		{Id: "three", PipelineId: "orders", Stage: "extract", Position: &core.Position{File: "bin.000001", Offset: 30}},
	}
	reserve := func(batch *data.DataBatch) {
		t.Helper()
		result := owner.startWindowBatch(requestMessage{kind: "window-reserve", batch: batch.DeepCopy(), revision: 1, control: control, reply: make(chan responseMessage, 1)}.owned())
		if result.err != nil {
			t.Fatal(result.err)
		}
	}
	publish := func(batch *data.DataBatch) {
		t.Helper()
		out := batch.DeepCopy()
		out.Stage = "transform"
		result := owner.startWindowBatch(requestMessage{kind: "window-outbound", batch: out, revision: 1, control: control, reply: make(chan responseMessage, 1)}.owned())
		if result.err != nil {
			t.Fatal(result.err)
		}
		out.Stage, out.Revision, out.Windowed, out.Origin, out.Generation, out.Leadership = "ready", 1, true, "source", 1, "leader"
		env, err := runtime.NewEnvelope(runtime.KindData, "target", "orders", 1, out)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.Sign(pc.Token); err != nil {
			t.Fatal(err)
		}
		if err := owner.handleEnvelope(t.Context(), env); err != nil {
			t.Fatal(err)
		}
	}
	ack := func(batch *data.DataBatch) error {
		c := control.DeepCopy()
		c.Kind, c.Id, c.BatchId, c.Position = "COMMIT", "ack-"+batch.Id, batch.Id, batch.Position
		env, err := runtime.NewEnvelope(runtime.KindControl, "target", "orders", 1, c)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.Sign(pc.Token); err != nil {
			t.Fatal(err)
		}
		return owner.handleEnvelope(t.Context(), env)
	}
	check := func(offset uint32, pending ...string) {
		t.Helper()
		if got := owner.state.Controls["orders"].Position.Offset; got != offset {
			t.Fatalf("checkpoint offset %d, want %d", got, offset)
		}
		var ids []string
		for _, entry := range owner.state.Windows["orders"] {
			ids = append(ids, entry.Batch.Id)
		}
		if !slices.Equal(ids, pending) {
			t.Fatalf("pending window %v, want %v", ids, pending)
		}
	}
	for _, batch := range batches {
		reserve(batch)
	}
	// The link is down: no prepared bodies can reach the source yet.
	owner = restart()
	check(4, "one", "two", "three")
	publish(batches[1])
	publish(batches[2])
	owner = restart()
	check(4, "one", "two", "three")
	if err := ack(batches[1]); err == nil {
		t.Fatal("acknowledged a later batch across the partition")
	}
	check(4, "one", "two", "three")
	publish(batches[0])
	if err := ack(batches[0]); err != nil {
		t.Fatal(err)
	}
	owner = restart()
	check(10, "two", "three")
	if err := ack(batches[2]); err == nil {
		t.Fatal("checkpoint skipped the middle batch")
	}
	check(10, "two", "three")
	if err := ack(batches[1]); err != nil {
		t.Fatal(err)
	}
	owner = restart()
	check(20, "three")
	if err := ack(batches[2]); err != nil {
		t.Fatal(err)
	}
	owner = restart()
	check(30)
	if err := ack(batches[0]); err != nil && !transport.IsPermanent(err) {
		t.Fatalf("duplicate stale acknowledgement: %v", err)
	}
	check(30)
}
