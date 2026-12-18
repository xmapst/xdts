package p2p

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"xdts.io/mysql/internal/transport"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

const testQueue = "pipeline.orders"

func putBatch(t *testing.T, box *inbox, id, stage string, windowed bool) {
	t.Helper()
	env, err := runtime.NewEnvelope(runtime.KindData, "source", "orders", 1, &data.DataBatch{Id: id, PipelineId: "orders", Revision: 1, Origin: "source", Stage: stage, Windowed: windowed})
	if err != nil {
		t.Fatal(err)
	}
	body, err := env.Encode("test-pipeline-token")
	if err != nil {
		t.Fatal(err)
	}
	if err := box.put(t.Context(), testQueue, digest(body), body); err != nil {
		t.Fatal(err)
	}
}

func pipelineConsumer(t *testing.T, box *inbox, transform, serial transport.Delivery) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	bus := &Bus{inbox: box}
	sub := &peerSubscription{queue: testQueue, handler: serial, concurrency: 1, transforms: []transport.Delivery{transform, transform}, pollGate: make(chan struct{}, 1)}
	done := make(chan struct{})
	go func() { defer close(done); bus.consume(ctx, sub, "owner") }()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("pipeline consumer did not join workers")
		}
	}
	t.Cleanup(stop)
	return stop
}

func awaitQueueCount(t *testing.T, box *inbox, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		n, err := box.count(ctx, testQueue)
		if err != nil {
			t.Fatal(err)
		}
		if n == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("inbox has %d rows, want %d", n, want)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestPipelineDispatchParallelTransformsAndOrderedLoads(t *testing.T) {
	box, err := openInbox(filepath.Join(t.TempDir(), "inbox.db"), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { box.close() })
	putBatch(t, box, "first", "transform", true)
	putBatch(t, box, "second", "transform", true)
	putBatch(t, box, "write1", "load", true)
	putBatch(t, box, "write2", "load", true)
	putBatch(t, box, "inline", "transform", false)
	started := make(chan struct{})
	release := make(chan struct{})
	var firstCalls atomic.Int32
	transform := func(ctx context.Context, body []byte) error {
		env, err := runtime.DecodeEnvelope(body)
		if err != nil {
			return err
		}
		switch env.GetData().Id {
		case "first":
			if firstCalls.Add(1) != 1 {
				return errors.New("concurrent redelivery")
			}
			close(started)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
		case "second":
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-started:
			}
		default:
			return errors.New("non-windowed transform or load on parallel worker")
		}
		return nil
	}
	var mu sync.Mutex
	var writes []string
	serial := func(ctx context.Context, body []byte) error {
		env, err := runtime.DecodeEnvelope(body)
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		writes = append(writes, env.GetData().Id)
		if len(writes) == 1 {
			return errors.New("retry first load")
		}
		return nil
	}
	stop := pipelineConsumer(t, box, transform, serial)
	awaitQueueCount(t, box, 1)
	close(release)
	awaitQueueCount(t, box, 0)
	putBatch(t, box, "after-empty", "load", true)
	awaitQueueCount(t, box, 0)
	stop()
	if !slices.Equal(writes, []string{"write1", "write1", "write2", "inline", "after-empty"}) || firstCalls.Load() != 1 {
		t.Fatalf("serial calls %v first calls %d", writes, firstCalls.Load())
	}
}

func TestPipelineCancelRedeliversOnlyUnsettledRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	box, err := openInbox(path, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if box != nil {
			box.close()
		}
	})
	putBatch(t, box, "pending", "transform", true)
	putBatch(t, box, "done", "transform", true)
	started := make(chan struct{})
	transform := func(ctx context.Context, body []byte) error {
		env, err := runtime.DecodeEnvelope(body)
		if err != nil {
			return err
		}
		if env.GetData().Id == "pending" {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	stop := pipelineConsumer(t, box, transform, nil)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("transform did not start")
	}
	awaitQueueCount(t, box, 1)
	stop()
	if err := box.close(); err != nil {
		t.Fatal(err)
	}
	box, err = openInbox(path, "")
	if err != nil {
		t.Fatal(err)
	}
	var replays atomic.Int32
	stop = pipelineConsumer(t, box, func(ctx context.Context, body []byte) error {
		env, err := runtime.DecodeEnvelope(body)
		if err != nil {
			return err
		}
		if env.GetData().Id != "pending" {
			return errors.New("replayed settled row")
		}
		replays.Add(1)
		return nil
	}, nil)
	awaitQueueCount(t, box, 0)
	stop()
	if replays.Load() != 1 {
		t.Fatalf("replayed %d times", replays.Load())
	}
}
