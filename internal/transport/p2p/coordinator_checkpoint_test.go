package p2p

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestControlsResumeAfterCheckpointCompaction(t *testing.T) {
	const (
		pipeline = "orders"
		endpoint = "tls://127.0.0.1:7777"
		token    = "test-pipeline-token"
	)
	box, err := openInbox(filepath.Join(t.TempDir(), "inbox.db"), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = box.close() })
	coordinator := &Coordinator{db: box.db}
	if err := box.db.WithORM(t.Context(), coordinator.migrate); err != nil {
		t.Fatal(err)
	}

	call := func(peer Principal, request coordinateRequest) coordinateResponse {
		t.Helper()
		request.Session = strings.Repeat("1", 64)
		response, err := coordinator.execute(t.Context(), peer, request)
		if err != nil {
			t.Fatalf("%s %s: %v", peer.ID, request.Action, err)
		}
		return response
	}
	register := func(peer Principal) {
		t.Helper()
		call(peer, coordinateRequest{Action: "register", Endpoint: peer.Endpoint, Secret: strings.Repeat("2", 64)})
	}
	source := Principal{ID: "source", Endpoint: endpoint, Pipelines: []string{pipeline}, SelectPipelines: []string{pipeline}, LeasePipelines: []string{pipeline}}
	target := Principal{ID: "target", Endpoint: endpoint, Pipelines: []string{pipeline}, LoadPipelines: []string{pipeline}}
	keeper := Principal{ID: "keeper", Endpoint: endpoint, Pipelines: []string{pipeline}}
	returning := target
	returning.ID = "returning"
	register(source)
	register(target)
	lease := call(source, coordinateRequest{
		Action: "acquire", Lease: leaseToken{Name: "source." + pipeline, ID: strings.Repeat("3", 64)},
	}).Lease
	body := func(peer Principal, kind string, batchSequence uint64) []byte {
		t.Helper()
		batchIDs := [...]string{"", "first", "second", "third"}
		control := &runtimev1alpha1.PipelineControl{
			Id: metav1.NewID(), Kind: kind, PipelineId: pipeline, SourceId: "mysql-source",
			Generation: lease.Generation, Leadership: "leader", Initialized: true,
			WindowSequence: batchSequence, BatchId: batchIDs[batchSequence],
		}
		envelope, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindControl, peer.ID, pipeline, 1, control)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := envelope.Encode(token)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	appendControl := func(peer Principal, encoded []byte, fence leaseToken) {
		t.Helper()
		call(peer, coordinateRequest{Action: "resolve", Route: "control." + pipeline, Body: encoded, Size: int64(len(encoded)), Digest: digest(encoded), Lease: fence})
	}
	compact := func(batchSequence uint64) []byte {
		t.Helper()
		response := call(source, coordinateRequest{Action: "recover", Name: pipeline, Lease: lease, PageBytes: maxRecoverPageBytes})
		signedState := body(source, "STATE", batchSequence)
		call(source, coordinateRequest{Action: "compact", Name: pipeline, Lease: lease, Through: response.Through, Body: signedState})
		return signedState
	}
	controls := func(peer Principal, cursors map[string]uint64) []controlRecord {
		t.Helper()
		return call(peer, coordinateRequest{Action: "controls", Name: pipeline, Cursors: cursors}).Records
	}

	appendControl(source, body(source, "CLAIM", 0), lease)
	compact(0)
	controls(target, nil) // Capture the target's seed at sequence 1.
	register(returning)
	controls(returning, nil)
	call(returning, coordinateRequest{Action: "unregister"})
	appendControl(target, body(target, "COMMIT", 1), leaseToken{})
	controls(source, map[string]uint64{pipeline: 2})
	controls(target, map[string]uint64{pipeline: 2})
	keeperSeed := compact(1)
	register(keeper)
	barrier := body(keeper, "BARRIER", 0)
	appendControl(keeper, barrier, leaseToken{}) // Capture the keeper's seed before its first read.
	coveredCommit := body(target, "COMMIT", 2)
	appendControl(target, coveredCommit, leaseToken{})
	controls(source, map[string]uint64{pipeline: 4})
	latest := compact(2)
	tailCommit := body(target, "COMMIT", 3)
	appendControl(target, tailCommit, leaseToken{})
	tailBarrier := body(source, "BARRIER", 0)
	appendControl(source, tailBarrier, leaseToken{})
	register(returning)

	for _, test := range []struct {
		name  string
		peer  Principal
		acked map[string]uint64
		first uint64
		want  [][]byte
	}{
		{"saved cursor below floor", target, map[string]uint64{pipeline: 1}, 4, [][]byte{latest, tailCommit, tailBarrier}},
		{"old seed below floor", target, nil, 4, [][]byte{latest, tailCommit, tailBarrier}},
		{"cursor at floor", target, map[string]uint64{pipeline: 2}, 3, [][]byte{barrier, coveredCommit, tailCommit, tailBarrier}},
		{"seed at floor", keeper, nil, 2, [][]byte{keeperSeed, barrier, coveredCommit, tailCommit, tailBarrier}},
		{"checkpoint already applied", target, map[string]uint64{pipeline: 4}, 5, [][]byte{tailCommit, tailBarrier}},
		{"re-registered reader", returning, map[string]uint64{pipeline: 1}, 4, [][]byte{latest, tailCommit, tailBarrier}},
	} {
		records := controls(test.peer, test.acked)
		if len(records) != len(test.want) {
			t.Errorf("%s: received %d records, want %d", test.name, len(records), len(test.want))
			continue
		}
		for i, record := range records {
			if sequence := test.first + uint64(i); record.Pipeline != pipeline || record.Sequence != sequence || !bytes.Equal(record.Body, test.want[i]) {
				t.Errorf("%s: record %d has pipeline %q and sequence %d, want original signed record %s/%d", test.name, i, record.Pipeline, record.Sequence, pipeline, sequence)
			}
		}
	}
}
