package node

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestFullSyncSavesExtractOutputWithFirstPublication(t *testing.T) {
	for _, dispatch := range []string{"outbound", "window-outbound"} {
		t.Run(dispatch, func(t *testing.T) {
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
			pc.Pairs[0].Pair.ScriptId = "filter"
			pc.Pairs[0].Script = &core.Script{Id: "filter", Script: "function process(row) return false end"}
			pc.TargetOrdered = dispatch == "window-outbound"
			if !pc.TargetOrdered {
				pc.Pipeline.Parameters.Parallelism = 1
			}
			pipeline := pc.Pipeline.Id
			n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
			position := &core.Position{File: "bin.000001", Offset: 12}
			claim := &runtime.PipelineControl{PipelineId: pipeline, SourceId: pc.Pipeline.SourceId, Generation: 1, SnapshotGeneration: 1,
				Leadership: "first-lease", Position: position, Initialized: true}
			n.state.Controls[pipeline] = claim
			cmd := &runtime.Command{Id: "full-copy", PipelineId: pipeline, Action: "full-sync", Status: "running", SnapshotResume: true}
			n.state.Commands[cmd.Id] = cmd
			run := func(r requestMessage) responseMessage {
				t.Helper()
				r.command, r.control, r.revision = cmd, claim, 1
				r.reply = make(chan responseMessage, 1)
				n.handleRequest(t.Context(), r.owned())
				select {
				case response := <-r.reply:
					return response
				default:
					return responseMessage{} // A queued data batch waits for target COMMIT.
				}
			}
			check := func(r requestMessage) responseMessage {
				t.Helper()
				response := run(r)
				if response.err != nil {
					t.Fatal(response.err)
				}
				return response
			}
			started := check(requestMessage{kind: "full-sync-begin"}).fullSync
			started.Position, started.Fingerprint, started.SnapshotGeneration = position, "tables", claim.Generation
			check(requestMessage{kind: "full-sync-started", fullSync: started})
			raw := &data.DataBatch{Id: "chunk", PipelineId: pipeline, FullSyncId: cmd.Id, Revision: 1, SnapshotGeneration: 1,
				Position: position, Events: []*data.RowEvent{{Kind: "insert"}}}
			started.Cursor = &engine.SegmentCursor{BatchIndex: 1, Key: []string{"1"}}
			check(requestMessage{kind: "full-sync-admit", batch: raw, fullSync: started})
			if pc.TargetOrdered {
				reserved := raw.DeepCopy()
				reserved.Stage = "extract"
				check(requestMessage{kind: "window-reserve", batch: reserved})
			}
			filtered := raw.DeepCopy()
			filtered.Events, filtered.Stage = nil, "transform"
			db.fail = true
			if result := run(requestMessage{kind: dispatch, batch: filtered}); result.err == nil {
				t.Fatal("publication unexpectedly persisted")
			}
			n = restore()
			state := n.state.FullSync[cmd.Id]
			body, err := n.loadFullSyncAdmission(state, state.Admissions[0])
			if err != nil || state.Admissions[0].Extracted || !proto.Equal(body, raw) {
				t.Fatalf("failed publication did not retain the raw admission: %v, %v", body, err)
			}
			for _, job := range n.state.Outbox {
				if job.BatchID == raw.Id {
					t.Fatal("publication escaped failed save")
				}
			}
			db.fail = false
			check(requestMessage{kind: dispatch, batch: filtered})
			n = restore()
			state = n.state.FullSync[cmd.Id]
			body, err = n.loadFullSyncAdmission(state, state.Admissions[0])
			if err != nil || !state.Admissions[0].Extracted || state.Admissions[0].Rows != 1 || !proto.Equal(body, filtered) {
				t.Fatalf("published batch lost its empty Extract output or original row count: %v, %v", body, err)
			}
			check(requestMessage{kind: "full-sync-begin"})
			claim.Generation, claim.Leadership = 2, "second-lease"
			n.state.Controls[pipeline] = claim
			if err := n.save(); err != nil {
				t.Fatal(err)
			}
			if pc.TargetOrdered {
				check(requestMessage{kind: "window-reserve", batch: body})
			}
			check(requestMessage{kind: dispatch, batch: body})
			for _, job := range n.state.Outbox {
				if job.BatchID != raw.Id {
					continue
				}
				envelope, err := runtime.DecodeEnvelope(job.Body)
				if err != nil {
					t.Fatal(err)
				}
				batch := envelope.GetData()
				if batch.GetId() != raw.Id || batch.GetGeneration() != 2 || batch.GetLeadership() != claim.Leadership || batch.GetSnapshotGeneration() != 1 || len(batch.GetEvents()) != 0 {
					t.Fatalf("unexpected reissued batch: %v", batch)
				}
				return
			}
			t.Fatal("reissued publication missing")
		})
	}
}
