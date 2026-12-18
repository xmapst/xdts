package node

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestFullSyncAdmissionsSurviveNewClaimAndRetireWithCursor(t *testing.T) {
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
	pc.Pairs[0].Pair.ScriptId = "edit-rows"
	pc.Pairs[0].Script = &core.Script{Id: "edit-rows", Script: "function process(row) return true end"}
	pipeline := pc.Pipeline.Id
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	position := &core.Position{File: "bin.000001", Offset: 100}
	claim := &runtime.PipelineControl{PipelineId: pipeline, SourceId: pc.Pipeline.SourceId, Generation: 3, SnapshotGeneration: 3,
		Leadership: "first-lease", Initialized: true, Position: position}
	n.state.Controls[pipeline] = claim
	n.state.Positions[pipeline] = position
	cmd := &runtime.Command{Id: "full-copy", PipelineId: pipeline, Action: "full-sync", Status: "running", SnapshotResume: true}
	n.state.Commands[cmd.Id] = cmd.DeepCopy()
	call := func(req requestMessage) responseMessage {
		t.Helper()
		req.command = cmd
		req.reply = make(chan responseMessage, 1)
		n.handleRequest(t.Context(), req.owned())
		return <-req.reply
	}
	check := func(req requestMessage) responseMessage {
		t.Helper()
		result := call(req)
		if result.err != nil {
			t.Fatal(result.err)
		}
		return result
	}
	begin := check(requestMessage{kind: "full-sync-begin"}).fullSync
	check(requestMessage{kind: "full-sync-started", fullSync: FullSyncManifest{AttemptID: begin.AttemptID,
		Position: position, Fingerprint: "table-fingerprint", SnapshotGeneration: 3}})
	batch := func(id string) *data.DataBatch {
		return &data.DataBatch{Id: id, PipelineId: pipeline, FullSyncId: cmd.Id, Revision: 1,
			Position: position, SnapshotGeneration: 3, Events: []*data.RowEvent{{Kind: "insert"}}}
	}
	first, second := batch("first"), batch("second")
	admit := func(raw *data.DataBatch, index uint64) requestMessage {
		return requestMessage{kind: "full-sync-admit", control: claim, batch: raw,
			fullSync: FullSyncManifest{AttemptID: begin.AttemptID, Cursor: &engine.SegmentCursor{BatchIndex: index, Key: []string{raw.Id}}}}
	}
	db.fail = true
	if result := call(admit(first, 1)); result.err == nil || len(n.state.FullSync[cmd.Id].Admissions) != 0 {
		t.Fatalf("admission survived a failed write: %v", result.err)
	}
	db.fail = false
	check(admit(first, 1))
	check(admit(second, 2))
	updated, err := value.NewSQLValue("first Lua output")
	if err != nil {
		t.Fatal(err)
	}
	firstExtract, secondExtract := first.DeepCopy(), second.DeepCopy()
	firstExtract.Events[0].After = map[string]*value.SQLValue{"payload": updated}
	secondExtract.Events = nil // A whole chunk can be filtered before Transform.
	for index, output := range []*data.DataBatch{firstExtract, secondExtract} {
		output.Stage, output.Revision, output.Origin = "transform", 2, "source"
		output.Generation, output.Leadership = claim.Generation, claim.Leadership
		output.WindowSequence, output.Windowed = uint64(index+1), true
	}
	commitArchive := func(output *data.DataBatch, index int) error {
		t.Helper()
		manifest, items, err := n.prepareFullSyncExtract(pc, output)
		if err != nil {
			return err
		}
		if len(items) != 1 || !manifest.Admissions[index].Extracted || n.state.FullSync[cmd.Id].Admissions[index].Extracted {
			t.Fatal("prepared archive should update only the returned manifest and batch document")
		}
		n.state.FullSync[cmd.Id] = manifest
		return n.saveWith(items...)
	}
	db.fail = true
	if err := commitArchive(firstExtract, 0); err == nil {
		t.Fatal("extract archive survived a failed write")
	}
	n = restore()
	manifest := n.state.FullSync[cmd.Id]
	savedRaw, err := n.loadFullSyncAdmission(manifest, manifest.Admissions[0])
	if err != nil || manifest.Admissions[0].Extracted || !proto.Equal(savedRaw, first) {
		t.Fatalf("failed extract archive replaced its raw input: %v, %v", savedRaw, err)
	}
	db.fail = false
	if err := commitArchive(firstExtract, 0); err != nil {
		t.Fatal(err)
	}
	if err := commitArchive(secondExtract, 1); err != nil {
		t.Fatal(err)
	}
	n = restore()
	resumed := check(requestMessage{kind: "full-sync-begin"}).fullSync
	if resumed.AttemptID == begin.AttemptID || resumed.SnapshotGeneration != claim.Generation || len(resumed.Admissions) != 2 || resumed.Cursor != nil {
		t.Fatalf("resume lost its uncommitted prefix: %+v", resumed)
	}
	newClaim := claim.DeepCopy()
	newClaim.Generation++
	newClaim.Leadership = "second-lease"
	n.state.Controls[pipeline] = newClaim
	if err := n.save(); err != nil {
		t.Fatal(err)
	}
	for i, output := range []*data.DataBatch{firstExtract, secondExtract} {
		stored, err := n.loadFullSyncAdmission(resumed, resumed.Admissions[i])
		if err != nil || !resumed.Admissions[i].Extracted || resumed.Admissions[i].Rows != 1 || stored.Stage != "transform" || stored.Id != output.Id || stored.Revision != 1 ||
			stored.Generation != 0 || stored.Leadership != "" || stored.WindowSequence != 0 || stored.Windowed || stored.Origin != "" {
			t.Fatalf("saved admission %d changed after restart: %v, %v", i, stored, err)
		}
		output.Generation, output.Leadership = newClaim.Generation, newClaim.Leadership
		if _, items, err := n.prepareFullSyncExtract(pc, output); err != nil || len(items) != 0 {
			t.Fatalf("could not reuse first Lua output across claims: %v, %v", items, err)
		}
	}
	firstExtract.Events[0].After = nil
	if _, _, err := n.prepareFullSyncExtract(pc, firstExtract); err == nil {
		t.Fatal("accepted a different Lua output for the already published batch")
	}
	commit := func(id string) requestMessage {
		return requestMessage{kind: "full-sync-emitted", fullSyncBatchID: id,
			fullSync: FullSyncManifest{AttemptID: resumed.AttemptID}}
	}
	if call(commit(second.Id)).err == nil {
		t.Fatal("accepted a commit for a later admission")
	}
	db.fail = true
	if call(commit(first.Id)).err == nil {
		t.Fatal("commit unexpectedly persisted")
	}
	n = restore()
	if state := n.state.FullSync[cmd.Id]; state.Cursor != nil || len(state.Admissions) != 2 {
		t.Fatalf("failed cursor write changed durable admissions: %+v", state)
	}
	db.fail = false
	check(commit(first.Id))
	n = restore()
	state := n.state.FullSync[cmd.Id]
	if state.Cursor == nil || state.Cursor.BatchIndex != 1 || state.Progress.LoadedRows != 1 || len(state.Admissions) != 1 || state.Admissions[0].BatchID != second.Id {
		t.Fatalf("ordered commit did not save cursor and trim the admissions: %+v", state)
	}
	var discarded snapshotBatch
	if found, err := db.Load(fullSyncAdmissionKey(cmd.Id, first.Id), &discarded); found || err != nil {
		t.Fatalf("committed batch body retained: found = %v, err = %v", found, err)
	}
	check(requestMessage{kind: "full-sync-restart", fullSync: FullSyncManifest{AttemptID: resumed.AttemptID}})
	state = n.state.FullSync[cmd.Id]
	if state.SnapshotGeneration != claim.Generation || len(state.Admissions) != 0 || state.Cursor != nil {
		t.Fatalf("rejected snapshot baseline did not reset the scan: %+v", state)
	}
	if found, err := db.Load(fullSyncAdmissionKey(cmd.Id, second.Id), &discarded); found || err != nil {
		t.Fatalf("discarded batch body retained: found = %v, err = %v", found, err)
	}
}
