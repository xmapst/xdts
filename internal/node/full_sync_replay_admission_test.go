package node

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/engine/database"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestFullSyncReplayAdmissionTracksReadAndCommit(t *testing.T) {
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"
	position := func(gtid string, offset uint32) *core.Position {
		return &core.Position{File: "bin.000001", Offset: offset, Gtid: sid + ":" + gtid}
	}
	base, read, goal := position("1", 8), position("1-2", 12), position("1-3", 16)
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
	pc.Pairs[0].Target.Properties = map[string]string{database.AtomicReceiptSchemaProperty: "xdts_meta"}
	pc.Pairs[0].Pair.ScriptId = "filter"
	pc.Pairs[0].Script = &core.Script{Id: "filter", Script: "function process(row) return false end"}
	pipeline := pc.Pipeline.Id
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	parked := &core.Position{File: "bin.000001", Offset: 4}
	claim := &runtime.PipelineControl{PipelineId: pipeline, SourceId: pc.Pipeline.SourceId, Generation: 3, SnapshotGeneration: 1, Leadership: "replay-lease", Initialized: true, Position: parked}
	n.state.Controls[pipeline] = claim
	n.state.Positions[pipeline] = parked
	cmd := &runtime.Command{Id: "full-copy", PipelineId: pipeline, Action: "full-sync", Status: "running", FullSyncCompletion: runtime.FullSyncKeepPaused, SnapshotResume: true}
	n.state.Commands[cmd.Id] = cmd
	n.state.FullSync[cmd.Id] = FullSyncManifest{AttemptID: "scan", CommandID: cmd.Id, PipelineID: pipeline, Revision: 1, Position: base,
		High: goal.Gtid, SnapshotGeneration: 1, ReplayResume: true,
		Progress: &runtime.FullSyncProgress{Attempt: 1, Stage: "REPLAYING", ReplayGoal: goal.Gtid, ReplayApplied: base, ReplayRead: base}}
	if err := n.save(); err != nil {
		t.Fatal(err)
	}
	raw := &data.DataBatch{Id: "transaction", PipelineId: pipeline, FullSyncId: cmd.Id, Revision: 1, Position: parked,
		Events: []*data.RowEvent{{Kind: "insert", TransactionId: "transaction-gtid"}}}
	call := func(request requestMessage, next *core.Position) error {
		t.Helper()
		request.command, request.reply = cmd, make(chan responseMessage, 1)
		request.fullSync = FullSyncManifest{AttemptID: "scan", Position: next}
		n.handleRequest(t.Context(), request.owned())
		return (<-request.reply).err
	}
	admit := func(batch *data.DataBatch, next *core.Position) error {
		t.Helper()
		return call(requestMessage{kind: "full-sync-admit", batch: batch, control: claim}, next)
	}
	commit := func(batch *data.DataBatch, next *core.Position, control *runtime.PipelineControl) error {
		t.Helper()
		return call(requestMessage{kind: "full-sync-replay-applied", control: control, fullSyncBatchID: batch.Id}, next)
	}
	publish := func(output *data.DataBatch) {
		t.Helper()
		output.Stage, output.Generation, output.Leadership = "transform", claim.Generation, claim.Leadership
		manifest, items, err := n.prepareFullSyncExtract(pc, output)
		if err != nil || len(items) != 1 {
			t.Fatalf("could not prepare replay publication: %v, %v", items, err)
		}
		n.state.FullSync[cmd.Id] = manifest
		if err := n.saveWith(items...); err != nil {
			t.Fatal(err)
		}
	}
	db.fail = true
	if err := admit(raw, read); err == nil {
		t.Fatal("replay admission unexpectedly persisted")
	}
	n = restore()
	state := n.state.FullSync[cmd.Id]
	if len(state.Admissions) != 0 || !state.Progress.ReplayRead.Equal(base) {
		t.Fatalf("failed admission changed the stored replay cursor: %v", state.Progress)
	}
	db.fail = false
	if err := admit(raw, read); err != nil {
		t.Fatal(err)
	}
	empty := &data.DataBatch{Id: "progress", PipelineId: pipeline, FullSyncId: cmd.Id, Revision: 1, Position: parked}
	if err := admit(empty, read); err == nil {
		t.Fatal("admitted a batch without GTID progress")
	}
	if err := admit(empty, goal); err != nil {
		t.Fatal(err)
	}
	n = restore()
	state = n.state.FullSync[cmd.Id]
	if len(state.Admissions) != 2 || !state.Progress.ReplayRead.Equal(goal) || !state.Progress.ReplayApplied.Equal(base) || !state.Admissions[0].ReplayPosition.Equal(read) {
		t.Fatalf("admissions and their read cursor did not restore together: %v", state.Progress)
	}
	if body, err := n.loadFullSyncAdmission(state, state.Admissions[0]); err != nil || !proto.Equal(body, raw) {
		t.Fatalf("stored replay batch lost its parked checkpoint or transaction identity: %v, %v", body, err)
	}
	if body, err := n.loadFullSyncAdmission(state, state.Admissions[1]); err != nil || !proto.Equal(body, empty) {
		t.Fatalf("empty replay checkpoint was not retained: %v, %v", body, err)
	}
	if err := commit(raw, read, claim); err == nil {
		t.Fatal("accepted a commit for a raw admission")
	}
	filtered := raw.DeepCopy()
	filtered.Events = nil
	publish(filtered)
	n = restore()
	state = n.state.FullSync[cmd.Id]
	if body, err := n.loadFullSyncAdmission(state, state.Admissions[0]); err != nil || body.GetStage() != "transform" || len(body.GetEvents()) != 0 || body.GetSnapshotGeneration() != 0 {
		t.Fatalf("published empty output did not survive restore: %v, %v", body, err)
	}
	if _, items, err := n.prepareFullSyncExtract(pc, filtered); err != nil || len(items) != 0 {
		t.Fatalf("could not reuse the saved empty output: %v, %v", items, err)
	}
	filtered.Events = raw.Events
	if _, _, err := n.prepareFullSyncExtract(pc, filtered); err == nil {
		t.Fatal("accepted different output for an already published replay batch")
	}
	barrier := filtered.DeepCopy()
	barrier.Id, barrier.Events, barrier.Position = fullSyncBarrierID(state.AttemptID), nil, goal
	if _, _, err := n.prepareFullSyncExtract(pc, barrier); err == nil {
		t.Fatal("accepted completion barrier before replay commits")
	}
	publish(empty.DeepCopy())
	if err := commit(empty, goal, claim); err == nil {
		t.Fatal("accepted a commit for a later admission")
	}
	stale := claim.DeepCopy()
	stale.Generation--
	if err := commit(raw, read, stale); err == nil {
		t.Fatal("accepted a commit from a stale claim")
	}
	n.state.Pending[pipeline] = raw
	if err := commit(raw, read, claim); err == nil {
		t.Fatal("accepted a commit for a pending batch")
	}
	delete(n.state.Pending, pipeline)
	db.fail = true
	if err := commit(raw, read, claim); err == nil {
		t.Fatal("replay commit unexpectedly persisted")
	}
	n = restore()
	state = n.state.FullSync[cmd.Id]
	if !state.Progress.ReplayApplied.Equal(base) || len(state.Admissions) != 2 {
		t.Fatalf("failed commit changed the stored replay cursor: %v", state.Progress)
	}
	if _, err := n.loadFullSyncAdmission(state, state.Admissions[0]); err != nil {
		t.Fatalf("failed commit removed the body: %v", err)
	}
	db.fail = false
	if err := commit(raw, read, claim); err != nil {
		t.Fatal(err)
	}
	n = restore()
	state = n.state.FullSync[cmd.Id]
	if !state.Progress.ReplayApplied.Equal(read) || !state.Progress.ReplayRead.Equal(goal) || len(state.Admissions) != 1 || state.Admissions[0].BatchID != empty.Id {
		t.Fatalf("committing the first batch changed the wrong replay position: %v", state.Progress)
	}
	var discarded snapshotBatch
	if found, err := db.Load(fullSyncAdmissionKey(cmd.Id, raw.Id), &discarded); found || err != nil {
		t.Fatalf("committed batch body retained: found = %v, err = %v", found, err)
	}
	if err := commit(empty, goal, claim); err != nil {
		t.Fatal(err)
	}
	n = restore()
	state = n.state.FullSync[cmd.Id]
	if !state.Progress.ReplayApplied.Equal(goal) || len(state.Admissions) != 0 {
		t.Fatalf("last commit did not drain replay: %v", state.Progress)
	}
	if _, items, err := n.prepareFullSyncExtract(pc, barrier); err != nil || len(items) != 0 {
		t.Fatalf("could not publish the completion barrier after all commits: %v, %v", items, err)
	}
}

func TestFullSyncReplaySerialExtractFiltersUnencodableInput(t *testing.T) {
	pc := pipelineConfig()
	pc.Channel.Status = "STOP"
	pc.Pipeline.Parameters.Parallelism = 1
	pair := pc.Pairs[0]
	pair.Target.Properties = map[string]string{database.AtomicReceiptSchemaProperty: "xdts_meta"}
	pair.Pair.ScriptId = "filter"
	pair.Script = &core.Script{Id: "filter", Script: "function process(row) return false end"}
	pipeline := pc.Pipeline.Id
	db := testStorage(t)
	n, err := newRuntimeOwner(bootstrap(), db, &testBus{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98:"
	base, goal := &core.Position{Gtid: sid + "1"}, &core.Position{Gtid: sid + "1-2"}
	claim := &runtime.PipelineControl{PipelineId: pipeline, SourceId: pc.Pipeline.SourceId, Position: base, Generation: 1, Leadership: "serial-lease", Initialized: true}
	n.state.Controls[pipeline] = claim
	cmd := &runtime.Command{Id: "full-copy", PipelineId: pipeline, Action: "full-sync", Status: "running", FullSyncCompletion: runtime.FullSyncKeepPaused}
	n.state.Commands[cmd.Id] = cmd
	n.state.FullSync[cmd.Id] = FullSyncManifest{AttemptID: "scan", CommandID: cmd.Id, PipelineID: pipeline, Revision: 1, Position: base, High: goal.Gtid, ReplayResume: true,
		Progress: &runtime.FullSyncProgress{Attempt: 1, Stage: "REPLAYING", ReplayGoal: goal.Gtid, ReplayApplied: base, ReplayRead: base}}
	raw := &data.DataBatch{Id: "transaction", PipelineId: pipeline, FullSyncId: cmd.Id, Revision: 1, Position: base,
		Events: []*data.RowEvent{{Kind: "insert", PairId: pair.Pair.Id, Schema: "shop", Table: "orders", Columns: []string{"id", "payload"}, Keys: []string{"id"},
			After: map[string]*value.SQLValue{
				"id":      {Value: &value.SQLValue_SignedValue{SignedValue: 1}},
				"payload": {Value: &value.SQLValue_StringValue{StringValue: "\xff"}},
			}}}}
	if _, err := encodeSnapshotBatch(raw); err == nil {
		t.Fatal("test fixture encodes before Lua filters the row")
	}
	processor, err := engine.New(pc)
	if err != nil {
		t.Fatal(err)
	}
	defer processor.Close()
	extracted, _, err := processor.ExtractBatch(t.Context(), raw)
	if err != nil || len(extracted.GetEvents()) != 0 {
		t.Fatalf("could not filter the unencodable row with Lua: %v, %v", extracted, err)
	}
	extracted.Stage = "transform"
	reply := make(chan responseMessage, 1)
	n.handleRequest(t.Context(), requestMessage{kind: "full-sync-admit", command: cmd, control: claim, batch: extracted, reply: reply,
		fullSync: FullSyncManifest{AttemptID: "scan", Position: goal}}.owned())
	if err := (<-reply).err; err != nil {
		t.Fatal(err)
	}
	n, err = newRuntimeOwner(bootstrap(), db, &testBus{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	state := n.state.FullSync[cmd.Id]
	if len(state.Admissions) != 1 || !state.Admissions[0].Extracted || !state.Progress.ReplayRead.Equal(goal) {
		t.Fatalf("serial Extract output and replay cursor did not restore together: %v", state.Progress)
	}
	if saved, err := n.loadFullSyncAdmission(state, state.Admissions[0]); err != nil || !proto.Equal(saved, extracted) {
		t.Fatalf("serial replay did not retain the empty Extract output: %v, %v", saved, err)
	}
}
