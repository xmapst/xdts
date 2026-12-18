package p2p

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Source and target have independent durable inboxes. The link is held down
// while the source accumulates work; the target is interrupted with its head
// claimed, then both sides are reopened from their own on-disk databases.
func TestRecoveryFaultPartitionRestartAndBacklog(t *testing.T) {
	root := t.TempDir()
	sourcePath := filepath.Join(root, "source", "inbox.db")
	targetPath := filepath.Join(root, "target", "inbox.db")
	open := func(path string) *inbox {
		t.Helper()
		box, err := openInbox(path, "")
		if err != nil {
			t.Fatal(err)
		}
		return box
	}
	source, target := open(sourcePath), open(targetPath)
	t.Cleanup(func() {
		if source != nil {
			_ = source.close()
		}
		if target != nil {
			_ = target.close()
		}
	})
	for _, id := range []string{"one", "two", "three"} {
		putBatch(t, source, id, "load", true)
	}
	// While disconnected, nothing has entered the target's durable inbox.
	awaitQueueCount(t, source, 3)
	awaitQueueCount(t, target, 0)
	if err := source.close(); err != nil {
		t.Fatal(err)
	}
	source = open(sourcePath)
	awaitQueueCount(t, source, 3)
	var firstBody []byte
	forward := func(ctx context.Context, body []byte) error {
		env, err := runtime.DecodeEnvelope(body)
		if err != nil {
			return err
		}
		if env.GetData().GetId() == "one" {
			firstBody = slices.Clone(body)
		}
		return target.put(ctx, testQueue, digest(body), body)
	}
	stopSource := pipelineConsumer(t, source, nil, forward)
	awaitQueueCount(t, source, 0)
	awaitQueueCount(t, target, 3)
	stopSource()
	if err := source.close(); err != nil {
		t.Fatal(err)
	}
	source = open(sourcePath)
	awaitQueueCount(t, source, 0)

	started := make(chan struct{})
	blocked := func(ctx context.Context, _ []byte) error {
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		return ctx.Err()
	}
	stopTarget := pipelineConsumer(t, target, nil, blocked)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("target did not claim backlog head")
	}
	awaitQueueCount(t, target, 3)
	stopTarget()
	if err := target.close(); err != nil {
		t.Fatal(err)
	}
	target = open(targetPath)
	var mu sync.Mutex
	var received []string
	stopTarget = pipelineConsumer(t, target, nil, func(_ context.Context, body []byte) error {
		env, err := runtime.DecodeEnvelope(body)
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		received = append(received, env.GetData().GetId())
		return nil
	})
	awaitQueueCount(t, target, 0)
	stopTarget()
	mu.Lock()
	got := slices.Clone(received)
	mu.Unlock()
	if !slices.Equal(got, []string{"one", "two", "three"}) {
		t.Fatalf("backlog delivery = %v", got)
	}
	// A duplicate publication after reconnect must be absorbed by the durable receipt.
	if len(firstBody) == 0 {
		t.Fatal("first publication was not forwarded")
	}
	if err := target.put(t.Context(), testQueue, digest(firstBody), firstBody); err != nil {
		t.Fatal(err)
	}
	awaitQueueCount(t, target, 0)
}
