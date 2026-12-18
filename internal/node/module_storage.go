package node

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type moduleLayout struct {
	Version int    `json:"version"`
	NodeID  string `json:"node_id"`
}

type pipelineIndex struct {
	IDs []string `json:"ids"`
}

func (state RuntimeState) pipelineIDs() []string {
	set := make(map[string]bool)
	add := func(id string) {
		if id != "" {
			set[id] = true
		}
	}
	for _, pc := range state.Config.GetPipelines() {
		add(pc.GetPipeline().GetId())
	}
	for _, cfg := range state.History {
		for _, pc := range cfg.GetPipelines() {
			add(pc.GetPipeline().GetId())
		}
	}
	for id := range state.Positions {
		add(id)
	}
	for id := range state.Pending {
		add(id)
	}
	for id := range state.Windows {
		add(id)
	}
	for id := range state.Controls {
		add(id)
	}
	for id := range state.ReplayWindows {
		add(id)
	}
	for _, manifest := range state.FullSync {
		add(manifest.PipelineID)
	}
	for _, metric := range state.MetricReservations {
		add(metric.PipelineId)
	}
	for _, body := range state.DeferredControls {
		if envelope, err := runtimev1alpha1.DecodeEnvelope(body); err == nil {
			add(envelope.PipelineId)
		}
	}
	for _, cmd := range state.Commands {
		add(cmd.PipelineId)
	}
	for _, job := range state.Outbox {
		if envelope, err := runtimev1alpha1.DecodeEnvelope(job.Body); err == nil {
			add(envelope.PipelineId)
		}
	}
	for _, metric := range state.MetricStreams {
		add(metric.PipelineId)
	}
	for key := range state.Stages {
		add(strings.SplitN(key, "/", 2)[0])
	}
	ids := make([]string, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func pipelineConfiguration(cfg *runtimev1alpha1.RuntimeConfig, id string) *runtimev1alpha1.RuntimeConfig {
	owned := &runtimev1alpha1.RuntimeConfig{NodeId: cfg.GetNodeId(), Revision: cfg.GetRevision()}
	for _, pc := range cfg.GetPipelines() {
		if pc.GetPipeline().GetId() == id {
			owned.Pipelines = append(owned.Pipelines, pc.DeepCopy())
		}
	}
	for _, source := range cfg.GetSources() {
		owned.Sources = append(owned.Sources, source.DeepCopy())
	}
	for _, history := range cfg.GetHistory() {
		if history.GetConfig().GetPipeline().GetId() == id {
			owned.History = append(owned.History, history.DeepCopy())
		}
	}
	return owned
}

func inspectionCommand(action string) bool {
	switch action {
	case "test-source", "list-databases", "list-tables", "list-columns":
		return true
	default:
		return false
	}
}

func pipelineStore(storage store.Interface, id string) (*store.Scope, error) {
	if !metav1.ValidID(id) {
		return nil, errors.New("invalid pipeline storage identity")
	}
	return store.NewScope(storage, "node/pipelines/"+id)
}

// prepareModuleStorage initializes the control store before publishing the module index.
func prepareModuleStorage(cfg *corev1alpha1.NodeBootstrap, storage store.Interface, bus transport.Bus, sqlBudget *database.Budget) error {
	var layout moduleLayout
	found, err := storage.Load("node/module-layout", &layout)
	if err != nil {
		return err
	}
	if found {
		if layout.Version != 1 || layout.NodeID != cfg.GetId() {
			return errors.New("invalid node module storage identity")
		}
		return nil
	}
	transaction, ok := storage.(store.Transactor)
	if !ok {
		return errors.New("node modules require transactional storage")
	}
	var root json.RawMessage
	if found, err := storage.Load("node", &root); err != nil {
		return err
	} else if found {
		return errors.New("unsupported node storage layout")
	}
	controlStore, err := store.NewScope(storage, "node/control")
	if err != nil {
		return err
	}
	owner, err := newRuntimeOwner(cfg, controlStore, bus, sqlBudget)
	if err != nil {
		return err
	}
	owner.state.Config.NodeId = cfg.GetId()
	if err := owner.save(); err != nil {
		return err
	}
	return transaction.Apply([]store.Item{
		{Key: "node/supervisor/index", Value: pipelineIndex{}},
		{Key: "node/module-layout", Value: moduleLayout{Version: 1, NodeID: cfg.GetId()}},
	})
}
