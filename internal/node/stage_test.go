package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"xdts.io/mysql/internal/node/stage"
	"xdts.io/mysql/internal/transport"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

type stageBus struct {
	testBus
	transforms []transport.Delivery
	ready      chan string
}

func (b *stageBus) SubscribePipeline(_ context.Context, _ string, _ transport.Delivery, transforms []transport.Delivery) error {
	b.transforms = transforms
	return nil
}

func (*stageBus) SubscriptionDone(string) <-chan struct{} { return nil }

func (b *stageBus) Publish(ctx context.Context, _ string, body []byte) error {
	env, err := runtime.DecodeEnvelope(body)
	if err != nil {
		return err
	}
	if batch := env.GetData(); batch != nil {
		if batch.Stage != "ready" || !batch.Windowed {
			return errors.New("parallel transform bypassed the load gate")
		}
		select {
		case b.ready <- batch.Id:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type blockingTransform struct {
	started chan struct{}
	release chan struct{}
	calls   *atomic.Int32
}

func (p *blockingTransform) TransformBatch(ctx context.Context, batch *data.DataBatch) (*data.DataBatch, *telemetry.Metric, error) {
	p.calls.Add(1)
	if batch.Id == "first" {
		close(p.started)
		select {
		case <-p.release:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	return batch.DeepCopy(), &telemetry.Metric{PipelineId: batch.PipelineId, Stage: "transform"}, nil
}

func (*blockingTransform) LoadBatch(context.Context, *data.DataBatch) (*telemetry.Metric, error) {
	return nil, errors.New("transform worker attempted a load")
}

func (*blockingTransform) Close() error { return nil }

func TestTargetTransformsOverlapAndReuseJournal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bus := &stageBus{ready: make(chan string, 3)}
	boot := bootstrap()
	boot.Id = "target"
	n, err := newRuntimeOwner(boot, testStorage(t), bus, nil)
	if err != nil {
		t.Fatal(err)
	}
	pc := pipelineConfig()
	n.pipelineID = pc.Pipeline.Id
	if err := n.installConfiguration(&runtime.RuntimeConfig{NodeId: boot.Id, Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var calls, created atomic.Int32
	cb := n.stageCallbacks()
	cb.Mirror = func(context.Context, *runtime.PipelineConfig, uint64, uint64, string) (*runtime.PipelineControl, error) {
		return &runtime.PipelineControl{Generation: 1, Leadership: "owner"}, nil
	}
	n.stages, err = stage.New(stage.Config{NodeID: boot.Id, Factory: func(*runtime.PipelineConfig) (stage.Processor, error) {
		created.Add(1)
		return &blockingTransform{started: started, release: release, calls: &calls}, nil
	}}, cb, n.encoder, n.sender)
	if err != nil {
		t.Fatal(err)
	}
	n.start(ctx)
	defer func() { cancel(); <-n.ownerDone }()
	select {
	case <-n.startupDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if len(bus.transforms) != 2 {
		t.Fatalf("got %d transform workers", len(bus.transforms))
	}
	message := func(id, step string, windowed bool) []byte {
		t.Helper()
		batch := &data.DataBatch{Id: id, Stage: step, Windowed: windowed, Origin: "source", PipelineId: pc.Pipeline.Id, Revision: 1, Generation: 1, Leadership: "owner"}
		env, err := runtime.NewEnvelope(runtime.KindData, "source", pc.Pipeline.Id, 1, batch)
		if err != nil {
			t.Fatal(err)
		}
		body, err := env.Encode(pc.Token)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, body := range [][]byte{message("inline", "transform", false), message("write", "load", true)} {
		if err := bus.transforms[0](ctx, body); !transport.IsPermanent(err) {
			t.Fatalf("accepted a serial delivery on a transform worker: %v", err)
		}
	}
	first, second := message("first", "transform", true), message("second", "transform", true)
	done := make(chan error, 1)
	go func() { done <- bus.transforms[0](ctx, first) }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("first delivery returned early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertReady := func(want string, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-bus.ready:
			if got != want {
				t.Fatalf("ready batch %s, want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	assertReady("second", bus.transforms[1](ctx, second))
	close(release)
	assertReady("first", <-done)
	// Redeliver to another processor after the original output was persisted.
	assertReady("second", bus.transforms[0](ctx, second))
	if created.Load() != 2 || calls.Load() != 2 {
		t.Fatalf("processors=%d transform calls=%d", created.Load(), calls.Load())
	}
}
