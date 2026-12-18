package node

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/store"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtimepb "xdts.io/mysql/proto/runtime/v1alpha1"
)

// pendingCapture owns a separate binlog reader. Only that reader updates
// count. The snapshot waits for done before it reads any part of the queue.
type pendingCapture struct {
	queue store.Pending
	job   string
	count int64
	stop  context.CancelFunc
	done  chan struct{}
	err   error
}

func (n *runtimeOwner) capturePending(ctx context.Context, fail context.CancelCauseFunc, pc *runtimepb.PipelineConfig, job string, base *core.Position) (*pendingCapture, error) {
	queue, ok := n.store.(store.Pending)
	if !ok {
		return nil, errors.New("pending event store unavailable")
	}
	reader, err := n.openEngine(pc, engine.WithStore(n.store))
	if err != nil {
		return nil, err
	}
	limit := pc.Pipeline.Parameters.PendingMaxBytes
	if limit == 0 {
		limit = 256 << 20
	}
	stream, stop := context.WithCancel(ctx)
	c := &pendingCapture{queue: queue, job: job, stop: stop, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		defer reader.Close()
		err := reader.RunSource(stream, base, func(b *data.DataBatch) error {
			if len(b.Events) == 0 {
				return nil
			}
			body, err := proto.Marshal(b)
			if err != nil {
				return err
			}
			// Once emitted, finish appending even if the snapshot just finished.
			write, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if err = queue.AppendPending(write, job, c.count+1, body, limit); err != nil {
				return err
			}
			c.count++
			return nil
		})
		if err != nil && !(errors.Is(err, context.Canceled) && stream.Err() != nil) {
			c.err = err
			slog.Error("full sync capture stopped", slog.String("pipeline_id", pc.Pipeline.Id), slog.Any("err", err))
			fail(err)
		}
	}()
	return c, nil
}

func (c *pendingCapture) finish() error {
	c.stop()
	<-c.done
	return c.err
}

// drain delivers only committed transactions. An unflushed suffix in the
// reader is fetched from the binlog again after the final applied position.
func (c *pendingCapture) drain(ctx context.Context, base *core.Position, apply func(*data.DataBatch) error) (*core.Position, error) {
	last := base
	for seq := int64(1); seq <= c.count; seq++ {
		body, err := c.queue.ReadPending(ctx, c.job, seq)
		if err != nil {
			return nil, err
		}
		b := new(data.DataBatch)
		if err = proto.Unmarshal(body, b); err != nil || b.Position.GetGtid() == "" || len(b.Events) == 0 {
			return nil, errors.New("invalid captured transaction")
		}
		next := b.Position.DeepCopy()
		if err = apply(b); err != nil {
			return nil, err
		}
		last = next
	}
	return last, nil
}
