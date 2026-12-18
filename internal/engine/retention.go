package engine

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// retentionKind and manifestKind are the kinds of the two documents that retention keeps next to
	// the records themselves: the index of the batches whose records are kept, and, for each of them,
	// the manifest of the records. Both are named like a record, engine/<kind>/<pipeline>/<name>.
	retentionKind      = "retention"
	retentionIndexName = "index"
	manifestKind       = "manifest"
	// retireItems bounds the deletions that one Retire makes, so that a node that finds a great many
	// batches behind the checkpoint, after a long outage, lets go of them over several batches and
	// does not hold up the one it is loading.
	retireItems = 16384
	// retireChunk is how many deletions one atomic write holds. A manifest that names more records
	// than this is let go of in several writes, and its entry stays in the index until the last.
	retireChunk = 2048
	// retentionWarnBatches is how many batches may wait for the checkpoint to pass them before the
	// node says that they do, and retentionWarnEvery the least time between two such warnings.
	retentionWarnBatches = 1024
	retentionWarnEvery   = time.Minute
)

// PositionOrder reports whether next is not before prior in the stream of the source that both
// positions are of. It is what the checkpoint of a pipeline is ordered by, and the engine is
// given it, since which position comes first is what the node that mirrors the checkpoint decides.
type PositionOrder func(next, prior *corev1alpha1.Position) bool

// retainedBatch is one batch whose records are kept: the batch, the epoch it was loaded in, and the
// position where it ended, which is what the checkpoint is compared with.
type retainedBatch struct {
	ID     string `json:"id"`
	Epoch  uint64 `json:"epoch"`
	File   string `json:"file,omitempty"`
	Offset uint32 `json:"offset,omitempty"`
	Gtid   string `json:"gtid,omitempty"`
	// LocalRetired avoids opening each manifest again while its MySQL keys wait for collection.
	LocalRetired bool `json:"local_retired,omitempty"`
}

func (b retainedBatch) position() *corev1alpha1.Position {
	return &corev1alpha1.Position{File: b.File, Offset: b.Offset, Gtid: b.Gtid}
}

// positioned reports whether the batch ended at a position that can be compared. One that did not
// is never passed by the checkpoint, only by an epoch after its own, or by being the committed batch.
func (b retainedBatch) positioned() bool { return b.File != "" || b.Gtid != "" }

func (b retainedBatch) same(other retainedBatch) bool {
	return b.ID == other.ID && b.Epoch == other.Epoch
}

// manifestName is the name of the manifest of the batch. A batch has the same ID in every epoch,
// since the ID comes from where the batch ended, so the epoch is part of the name.
func (b retainedBatch) manifestName() string { return strconv.FormatUint(b.Epoch, 10) + "_" + b.ID }

// retentionIndex lists the batches whose records are kept, in the order they were first loaded.
// It holds only what is needed to tell whether the checkpoint has passed a batch, so that it stays
// small: a pipeline loads no more batches ahead of its checkpoint than its source window allows.
type retentionIndex struct {
	Batches []retainedBatch `json:"batches"`
}

// batchManifest names the records that the load of a batch may save, by the identity that they are
// saved under: Rows are the identities of receipts and intents, DDL those of DDL journals and DDL
// skip records. Identities are hashes and cannot be turned back into what they were made of, so
// without the manifest nothing could tell, afterwards, which records belong to a batch.
type batchManifest struct {
	Rows   []string           `json:"rows,omitempty"`
	DDL    []string           `json:"ddl,omitempty"`
	Atomic []atomicReceiptRef `json:"atomic_receipts,omitempty"`
}

// add names the identities that the manifest does not name yet, and reports whether there were any.
func (m *batchManifest) add(rows, ddl []string, receipts []atomicReceiptRef) bool {
	named := make(map[string]struct{}, len(m.Rows)+len(m.DDL))
	for _, identity := range m.Rows {
		named[identity] = struct{}{}
	}
	for _, identity := range m.DDL {
		named[identity] = struct{}{}
	}
	changed := false
	for _, identity := range rows {
		if _, found := named[identity]; !found {
			named[identity] = struct{}{}
			m.Rows = append(m.Rows, identity)
			changed = true
		}
	}
	for _, identity := range ddl {
		if _, found := named[identity]; !found {
			named[identity] = struct{}{}
			m.DDL = append(m.DDL, identity)
			changed = true
		}
	}
	if len(receipts) > 0 {
		registered := make(map[atomicReceiptRef]bool, len(m.Atomic)+len(receipts))
		for _, ref := range m.Atomic {
			registered[ref] = true
		}
		for _, ref := range receipts {
			if !registered[ref] {
				registered[ref] = true
				m.Atomic = append(m.Atomic, ref)
				changed = true
			}
		}
	}
	return changed
}

// deletions are the deletions of every record that the manifest names. A record that was never
// saved is deleted all the same: a delete of a key that is not there succeeds.
func (m batchManifest) deletions(pipeline string) []store.Item {
	items := make([]store.Item, 0, 2*(len(m.Rows)+len(m.DDL)))
	for _, identity := range m.Rows {
		items = append(items,
			store.Item{Key: engineRecordKey("receipt", pipeline, identity), Delete: true},
			store.Item{Key: engineRecordKey("intent", pipeline, identity), Delete: true})
	}
	for _, identity := range m.DDL {
		items = append(items,
			store.Item{Key: engineRecordKey("ddl-journal", pipeline, identity), Delete: true},
			store.Item{Key: engineRecordKey("ddl-skip", pipeline, identity), Delete: true})
	}
	return items
}

// Retention tracks batch receipts and related records until the pipeline checkpoint passes
// them. Its lock protects the node-local index and manifests. The engine writes the records
// themselves.
type Retention struct {
	lock         sync.Mutex
	records      Store
	atomic       store.Transactor
	order        PositionOrder
	warnedAt     time.Time
	catchupScans map[string]string
}

// register names rows and ddl as records of batch, before any of them is saved. A batch that is
// there already, which is one that comes back, gets the identities it did not have and nothing
// else; with none to add nothing is written.
func (r *Retention) register(pipeline string, batch retainedBatch, rows, ddl []string, receipts []atomicReceiptRef) error {
	r.lock.Lock()
	defer r.lock.Unlock()
	indexKey := engineRecordKey(retentionKind, pipeline, retentionIndexName)
	var index retentionIndex
	if _, err := r.records.Load(indexKey, &index); err != nil {
		return err
	}
	manifestKey := engineRecordKey(manifestKind, pipeline, batch.manifestName())
	var manifest batchManifest
	indexAt := slices.IndexFunc(index.Batches, batch.same)
	known := indexAt >= 0
	if known {
		if _, err := r.records.Load(manifestKey, &manifest); err != nil {
			return err
		}
	}
	changed := manifest.add(rows, ddl, receipts)
	if known && !changed {
		return nil
	}
	items := []store.Item{{Key: manifestKey, Value: manifest}}
	if !known {
		index.Batches = append(index.Batches, batch)
		items = append(items, store.Item{Key: indexKey, Value: index})
	} else if index.Batches[indexAt].LocalRetired && len(manifest.Rows)+len(manifest.DDL) > 0 {
		index.Batches[indexAt].LocalRetired = false
		items = append(items, store.Item{Key: indexKey, Value: index})
	}
	return r.atomic.Apply(items)
}

// passed reports whether the records of batch are of no use any more, when the pipeline is at epoch
// and its checkpoint is checkpoint. That is so for a batch of an earlier epoch, whose identities no
// batch of this one has; for the batch that the checkpoint is the commit of; and for a batch that
// ended strictly before the checkpoint. A batch that ended at the same position as the checkpoint,
// and is not the one it was committed by, is not proven committed: an empty batch can end where the
// last one did.
func (r *Retention) passed(batch retainedBatch, epoch uint64, checkpoint *runtimev1alpha1.PipelineControl) bool {
	switch {
	case batch.Epoch < epoch:
		return true
	case batch.Epoch > epoch:
		return false
	case checkpoint == nil || !checkpoint.Initialized || checkpoint.Epoch != epoch:
		return false
	case batch.ID != "" && checkpoint.BatchId == batch.ID:
		return true
	case !batch.positioned():
		return false
	}
	ended := batch.position()
	return r.order(checkpoint.Position, ended) && !r.order(ended, checkpoint.Position)
}

// retire deletes the records of the batches that the checkpoint has passed, and returns how many
// batches and how many deletions that was. Each batch is let go of in steps that each leave the
// store consistent: the records go first, then, in one write, the manifest and the entry in the
// index. A failure, or a crash, between two steps leaves an entry that names records that are gone
// in part, and the next retire deletes what is left.
func (r *Retention) retire(ctx context.Context, pipeline string, epoch uint64, checkpoint *runtimev1alpha1.PipelineControl) (batches, deleted int, err error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	indexKey := engineRecordKey(retentionKind, pipeline, retentionIndexName)
	var index retentionIndex
	found, err := r.records.Load(indexKey, &index)
	if err != nil || !found {
		return 0, 0, err
	}
	r.warn(pipeline, len(index.Batches))
	for _, batch := range slices.Clone(index.Batches) {
		if deleted >= retireItems || ctx.Err() != nil {
			break
		}
		if batch.LocalRetired || !r.passed(batch, epoch, checkpoint) {
			continue
		}
		manifestKey := engineRecordKey(manifestKind, pipeline, batch.manifestName())
		var manifest batchManifest
		if _, err = r.records.Load(manifestKey, &manifest); err != nil {
			return batches, deleted, err
		}
		items := manifest.deletions(pipeline)
		deleted += len(items)
		for len(items) > retireChunk {
			if err = r.atomic.Apply(items[:retireChunk]); err != nil {
				return batches, deleted, err
			}
			items = items[retireChunk:]
		}
		if len(manifest.Atomic) != 0 {
			// The SQL collector owns the remaining references. Mark the local keys
			// retired in the same write that keeps their SQL manifest.
			for i := range index.Batches {
				if batch.same(index.Batches[i]) {
					index.Batches[i].LocalRetired = true
					break
				}
			}
			manifest.Rows, manifest.DDL = nil, nil
			items = append(items, store.Item{Key: manifestKey, Value: manifest}, store.Item{Key: indexKey, Value: index})
		} else {
			index.Batches = slices.DeleteFunc(slices.Clone(index.Batches), batch.same)
			indexItem := store.Item{Key: indexKey, Value: index, Delete: len(index.Batches) == 0}
			items = append(items, store.Item{Key: manifestKey, Delete: true}, indexItem)
		}
		if err = r.atomic.Apply(items); err != nil {
			return batches, deleted, err
		}
		batches++
	}
	return batches, deleted, nil
}

// warn says, at most once in retentionWarnEvery, that more batches than a source window holds wait
// for the checkpoint to pass them: it is not moving, or it is not what the positions of the batches
// are compared with, and their records are not deleted. It must be called with the lock held.
func (r *Retention) warn(pipeline string, batches int) {
	if batches <= retentionWarnBatches || time.Since(r.warnedAt) < retentionWarnEvery {
		return
	}
	r.warnedAt = time.Now()
	slog.Warn("load records wait for the checkpoint", slog.String("pipeline_id", pipeline), slog.Int("batches", batches))
}

// retainedRecords tracks the records named in the current batch manifest.
type retainedRecords struct {
	batch retainedBatch
	named map[string]bool
	// missed counts the records that were saved under an identity that the manifest did not name.
	missed int
}

// retain saves the manifest of batch, naming every record that loading groups may save, before any
// of them is. A crash while the batch is loaded then leaves records that the manifest names, and
// the checkpoint can pass the batch, and the records be deleted, whether or not it is ever loaded
// again. Command batches use generation fences because their position stays fixed during the job.
func (e *Engine) retain(batch *datav1alpha1.DataBatch, groups []weightedGroup) error {
	e.retained = nil
	if e.retention == nil || len(groups) == 0 {
		return nil
	}
	if batch.FullSyncId != "" {
		if err := e.retainAtomicCommandReceipts(batch, groups); err != nil {
			return err
		}
		return e.retainCatchupReceipts(batch, groups)
	}
	var rows, ddl []string
	var receipts []atomicReceiptRef
	named := make(map[string]bool)
	for _, group := range groups {
		units, err := e.rowUnits(group.identity, group.rows)
		if err != nil {
			return err
		}
		for _, unit := range units {
			identity := e.recordIdentity(unit.source, unit.batch)
			if named[identity] {
				continue
			}
			named[identity] = true
			if unit.ddl {
				ddl = append(ddl, identity)
			} else {
				rows = append(rows, identity)
				if batch.Generation > 0 && database.AtomicReceiptGCEnabled(unit.source) {
					receipts = append(receipts, atomicReceiptRef{TargetID: unit.source.Id, Schema: unit.source.Properties[database.AtomicReceiptSchemaProperty], ID: identity})
				}
			}
		}
	}
	entry := retainedBatch{ID: batch.Id, Epoch: e.config.Pipeline.Parameters.PositionEpoch, File: batch.Position.GetFile(), Offset: batch.Position.GetOffset(), Gtid: batch.Position.GetGtid()}
	if err := e.retention.register(e.config.Pipeline.Id, entry, rows, ddl, receipts); err != nil {
		return newDatabaseOperationError("load record retention failed", err)
	}
	e.retained = &retainedRecords{batch: entry, named: named}
	return nil
}

// retainNamed makes sure that the manifest of the batch that is being loaded names identity before a
// record of kind is saved under it. The manifest is made from what loadRows is going to do, so a
// record that it does not name is a step that loadRows takes and rowUnits does not know of. The
// manifest is then completed, at the cost of a write, and the miss is reported: a record that no
// manifest names is one that nothing will ever delete.
func (e *Engine) retainNamed(kind, identity string) error {
	retained := e.retained
	if retained == nil || retained.named[identity] {
		return nil
	}
	slog.Error("load record retention did not name a record", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("batch_id", retained.batch.ID), slog.String("kind", kind))
	var rows, ddl []string
	if kind == "ddl-journal" || kind == "ddl-skip" {
		ddl = []string{identity}
	} else {
		rows = []string{identity}
	}
	if err := e.retention.register(e.config.Pipeline.Id, retained.batch, rows, ddl, nil); err != nil {
		return newDatabaseOperationError("load record retention failed", err)
	}
	retained.named[identity] = true
	retained.missed++
	return nil
}

// Retire deletes the records of the batches that the committed checkpoint of the pipeline has
// passed. A batch that the checkpoint has passed is committed, and the source does not send it
// again, so there is nothing left for its receipt to answer. checkpoint is the mirror of the
// checkpoint as the node has it; one that is not initialized, or is of another epoch, passes only
// what an earlier epoch left.
func (e *Engine) Retire(ctx context.Context, checkpoint *runtimev1alpha1.PipelineControl) error {
	if e.retention == nil {
		return nil
	}
	batches, deleted, err := e.retention.retire(ctx, e.config.Pipeline.Id, e.config.Pipeline.Parameters.PositionEpoch, checkpoint)
	if batches > 0 {
		slog.Debug("load records retired", slog.String("pipeline_id", e.config.Pipeline.Id), slog.Int("batches", batches), slog.Int("deletions", deleted))
	}
	if err != nil {
		return fmt.Errorf("retire load records: %w", err)
	}
	return nil
}

// NewRetention returns the retention that keeps its index in records. It returns nil, and records
// are then kept for ever as they were before, when records cannot apply several writes in one step,
// or there is no order of positions: a manifest that was saved without the index entry that finds
// it, or the other way round, is one that nothing could ever delete.
func NewRetention(records Store, order PositionOrder) *Retention {
	atomic, ok := records.(store.Transactor)
	if !ok || order == nil {
		return nil
	}
	return &Retention{records: records, atomic: atomic, order: order}
}

// WithRetention binds the retention of the records that the load stage saves. Without it nothing
// is deleted.
func WithRetention(retention *Retention) Option {
	return func(options *engineOptions) { options.retention = retention }
}

func engineRecordKey(kind, pipeline, name string) string {
	return "engine/" + kind + "/" + pipeline + "/" + name
}
