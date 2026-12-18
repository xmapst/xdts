package node

import (
	"testing"

	core "xdts.io/mysql/proto/core/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestFullSyncReplayRestartsFromAppliedPosition(t *testing.T) {
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"
	position := func(suffix string, offset uint32) *core.Position {
		return &core.Position{File: "bin.000001", Offset: offset, Gtid: sid + suffix}
	}
	base, applied, goal := position(":1", 4), position(":1-2", 8), position(":1-3", 12)
	db := testStorage(t)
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
	pipeline := pc.Pipeline.Id
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	cmd := &runtime.Command{Id: "full-copy", PipelineId: pipeline, Action: "full-sync", Status: "running", FullSyncCompletion: runtime.FullSyncKeepPaused}
	n.state.Commands[cmd.Id] = cmd
	n.state.FullSync[cmd.Id] = FullSyncManifest{AttemptID: "scan", CommandID: cmd.Id, PipelineID: pipeline, Revision: 1, Position: base,
		Progress: &runtime.FullSyncProgress{Attempt: 1, Stage: "STREAMING", ScannedRows: 10, LoadedRows: 10, TotalBatches: 2, CompletedBatches: 2}}
	request := func(kind string, pos *core.Position, high string) responseMessage {
		t.Helper()
		reply := make(chan responseMessage, 1)
		if !n.handleFullSyncRequest(t.Context(), requestMessage{kind: kind, command: cmd, reply: reply, fullSync: FullSyncManifest{AttemptID: "scan", Position: pos, High: high}}) {
			t.Fatalf("full sync did not handle %s", kind)
		}
		return <-reply
	}
	must := func(kind string, pos *core.Position, high string) FullSyncManifest {
		t.Helper()
		result := request(kind, pos, high)
		if result.err != nil {
			t.Fatalf("%s: %v", kind, result.err)
		}
		return result.fullSync
	}
	must("full-sync-replay-start", nil, goal.Gtid)
	must("full-sync-replay-read", goal, "")
	must("full-sync-replay-applied", applied, "")
	n = restore()
	resumed := must("full-sync-begin", nil, "")
	if p := resumed.Progress; resumed.AttemptID != "scan" || resumed.High != goal.Gtid || !p.ReplayRead.Equal(applied) || !p.ReplayApplied.Equal(applied) || p.Attempt != 2 || p.Stage != "REPLAYING" {
		t.Fatalf("invalid resumed replay: %v", p)
	}
	if result := request("full-sync-finish", nil, ""); result.err == nil {
		t.Fatal("completed before reaching high water mark")
	}
	must("full-sync-replay-read", goal, "")
	must("full-sync-replay-applied", goal, "")
	if result := request("full-sync-finish", nil, ""); result.err == nil {
		t.Fatal("completed before the checkpoint barrier was committed")
	}
	n.state.Positions[pipeline] = goal
	must("full-sync-finish", nil, "")
	n = restore()
	done := n.state.Commands[cmd.Id]
	if done.Status != "completed" || !done.Position.Equal(goal) || done.FullSync.Stage != "COMPLETED" || len(n.state.FullSync) != 0 || len(n.state.ReplayWindows) != 0 {
		t.Fatalf("invalid saved completion: %v", done)
	}
}
