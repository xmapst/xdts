package node

import (
	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/node/source"
	stagetask "xdts.io/mysql/internal/node/stage"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (n *runtimeOwner) openEngine(pc *runtimev1alpha1.PipelineConfig, options ...engine.Option) (*engine.Engine, error) {
	return engine.New(pc, append([]engine.Option{engine.WithSQLBudget(n.sqlBudget)}, options...)...)
}

func (n *runtimeOwner) openSource(pc *runtimev1alpha1.PipelineConfig) (source.Processor, error) {
	return n.openEngine(pc, engine.WithStore(n.store))
}

func (n *runtimeOwner) openInspector(pc *runtimev1alpha1.PipelineConfig) (source.InspectorProcessor, error) {
	return n.openEngine(pc)
}

// stageEngineFactory makes the engines that transform and load a pipeline's batches.
// Retention deletes local load records once the pipeline checkpoint passes them.
// The checkpoint is ordered as the node orders it everywhere else, see positionAtLeast.
func (n *runtimeOwner) stageEngineFactory() func(*runtimev1alpha1.PipelineConfig) (stagetask.Processor, error) {
	retention := engine.NewRetention(n.store, positionAtLeast)
	options := []engine.Option{engine.WithStore(n.store), engine.WithRetention(retention)}
	if n.config.GetTransactionWriteBurst() {
		options = append(options, engine.WithTransactionWriteBurst())
	}
	return func(pc *runtimev1alpha1.PipelineConfig) (stagetask.Processor, error) {
		return n.openEngine(pc, options...)
	}
}
