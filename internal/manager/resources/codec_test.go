package resources

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestVersionedNodeRelayPolicy(t *testing.T) {
	catalog := NewCatalog()
	node := &corev1alpha1.Node{Id: "node", Name: "Node", RelayPolicy: "required", Relays: []string{"relay-a", "relay-b"}}
	doc, err := catalog.Encode("nodes", node)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"relayPolicy":"required"`)) || !bytes.Contains(body, []byte(`"relays":["relay-a","relay-b"]`)) {
		t.Fatalf("relay configuration missing from node spec: %s", body)
	}
	input, err := catalog.Decode(&runtimev1alpha1.Request{Resource: "nodes", Action: "update", Id: node.Id, Body: body})
	if err != nil {
		t.Fatal(err)
	}
	got := input.Value.(*corev1alpha1.Node)
	if got.GetRelayPolicy() != node.RelayPolicy || !slices.Equal(got.GetRelays(), node.Relays) {
		t.Fatalf("decoded relay policy %q and relays %v", got.GetRelayPolicy(), got.GetRelays())
	}
}

func TestCommandIdentityIsAssignedByManager(t *testing.T) {
	catalog := NewCatalog()
	command := &runtimev1alpha1.Command{Id: "command-1", NodeId: "node-1", Action: "test-source", Status: "PENDING"}
	doc, err := catalog.Encode("commands", command)
	if err != nil {
		t.Fatal(err)
	}
	if got := doc.(*apiv1alpha1.Command).GetId(); got != command.Id {
		t.Fatalf("command ID = %q, want %q", got, command.Id)
	}
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Decode(&runtimev1alpha1.Request{Resource: "commands", Action: "create", Body: body}); err == nil {
		t.Fatal("command create accepted a supplied ID")
	}
	doc.(*apiv1alpha1.Command).Id = ""
	body, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	input, err := catalog.Decode(&runtimev1alpha1.Request{Resource: "commands", Action: "create", Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if input.Name != command.NodeId || input.Value.(*runtimev1alpha1.Command).GetId() != "" {
		t.Fatalf("unexpected command input: %+v", input)
	}
}

func TestBoundedFullSyncVersionedCommand(t *testing.T) {
	catalog := NewCatalog()
	command := &runtimev1alpha1.Command{
		NodeId: "source", PipelineId: "pipeline", Action: "full-sync", FullSyncCompletion: runtimev1alpha1.FullSyncStartIncremental,
	}
	doc, err := catalog.Encode("commands", command)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"fullSyncCompletion":"START_INCREMENTAL"`)) {
		t.Fatalf("completion action missing from API command: %s", body)
	}
	input, err := catalog.Decode(&runtimev1alpha1.Request{Resource: "commands", Action: "create", Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if got := input.Value.(*runtimev1alpha1.Command).GetFullSyncCompletion(); got != command.FullSyncCompletion {
		t.Fatalf("decoded completion = %q, want %q", got, command.FullSyncCompletion)
	}
	const sid = "5a0d2f0e-5ec0-4e69-8e1b-138244ad5abc:"
	command.FullSync = &runtimev1alpha1.FullSyncProgress{
		Stage: "REPLAYING", Attempt: 1, ReplayGoal: sid + "1-20", BlockingBatchId: "load-20",
		ReplayRead: &corev1alpha1.Position{Gtid: sid + "1-20"}, ReplayApplied: &corev1alpha1.Position{Gtid: sid + "1-19"},
	}
	doc, err = catalog.Encode("commands", command)
	if err != nil {
		t.Fatal(err)
	}
	progress := doc.(*apiv1alpha1.Command).GetStatus().GetFullSync()
	if progress.GetReplayGoal() != command.FullSync.ReplayGoal || progress.GetReplayRead().GetGtid() != command.FullSync.ReplayRead.Gtid ||
		progress.GetReplayApplied().GetGtid() != command.FullSync.ReplayApplied.Gtid || progress.GetBlockingBatchId() != command.FullSync.BlockingBatchId {
		t.Fatalf("replay progress missing from API command: %v", progress)
	}
}
