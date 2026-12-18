package manager

import (
	"encoding/json"
	"net/http"
	"testing"

	"google.golang.org/protobuf/proto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestScopedRestartPreservesPositionConfiguration(t *testing.T) {
	m := boundedFullSyncManager(t)
	before := m.state.Snapshot.Pipelines[0].DeepCopy()
	body, err := json.Marshal(&runtimev1alpha1.Command{Action: "restart", PipelineId: before.Id})
	if err != nil {
		t.Fatal(err)
	}
	response, changed := m.handleCommandRequest(&runtimev1alpha1.Request{Resource: "nodes/commands", Method: http.MethodPost, Id: "src", Body: body})
	if response.Status != http.StatusAccepted || !changed {
		t.Fatalf("scoped restart rejected: %v", response)
	}
	if !proto.Equal(before, m.state.Snapshot.Pipelines[0]) {
		t.Fatal("restart changed pipeline position configuration")
	}
	if len(m.state.Outbox) == 0 {
		t.Fatal("restart command was not queued")
	}
}

func TestRestartCannotCarryPositionOrRecoveryArguments(t *testing.T) {
	for _, tc := range []struct {
		name    string
		command *runtimev1alpha1.Command
	}{
		{"position", &runtimev1alpha1.Command{Action: "restart", PipelineId: "pipeline", Position: &corev1alpha1.Position{File: "bin.000001", Offset: 99}}},
		{"source", &runtimev1alpha1.Command{Action: "restart", PipelineId: "pipeline", SourceId: "other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := boundedFullSyncManager(t)
			body, err := json.Marshal(tc.command)
			if err != nil {
				t.Fatal(err)
			}
			response, changed := m.handleCommandRequest(&runtimev1alpha1.Request{Resource: "nodes/commands", Method: http.MethodPost, Id: "src", Body: body})
			if response.Status != http.StatusBadRequest || changed {
				t.Fatalf("unsafe restart accepted: response=%v changed=%v", response, changed)
			}
		})
	}
}

func TestScopedRestartExcludesDuplicateOnTheSameNode(t *testing.T) {
	m := boundedFullSyncManager(t)
	body, err := json.Marshal(&runtimev1alpha1.Command{Action: "restart", PipelineId: m.state.Snapshot.Pipelines[0].Id})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		node string
		want int32
	}{
		{"src", http.StatusAccepted},
		{"src", http.StatusConflict},
		{"dst", http.StatusAccepted},
	} {
		response, changed := m.handleCommandRequest(&runtimev1alpha1.Request{Resource: "nodes/commands", Method: http.MethodPost, Id: tc.node, Body: body})
		if response.Status != tc.want || changed != (tc.want == http.StatusAccepted) {
			t.Fatalf("restart on %s returned %v, want status %d", tc.node, response, tc.want)
		}
	}
}
