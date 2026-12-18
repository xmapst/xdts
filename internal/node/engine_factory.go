package node

import (
	"os"

	"xdts.io/mysql/internal/engine"
	stagetask "xdts.io/mysql/internal/node/stage"
	"xdts.io/mysql/internal/store"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// engineFactory makes the engines that transform and load a pipeline's batches.
// Retention deletes local load records once the pipeline checkpoint passes them.
// The checkpoint is ordered as the node orders it everywhere else, see positionAtLeast.
func engineFactory(persistence store.Interface) func(*runtimev1alpha1.PipelineConfig) (stagetask.Processor, error) {
	retention := engine.NewRetention(persistence, positionAtLeast)
	options := []engine.Option{engine.WithStore(persistence), engine.WithRetention(retention)}
	if os.Getenv("DTS_NODE_TRANSACTION_WRITE_BURST") == "true" {
		options = append(options, engine.WithTransactionWriteBurst())
	}
	return func(pc *runtimev1alpha1.PipelineConfig) (stagetask.Processor, error) {
		return engine.New(pc, options...)
	}
}
