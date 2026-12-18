package node

import (
	"context"
	"testing"
	"time"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestScopedRestartWaitsForWorkersToDrain(t *testing.T) {
	boot := bootstrap()
	n, err := newRuntimeOwner(boot, testStorage(t), &testBus{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	n.executionContext = ctx
	defer func() {
		cancel()
		n.wg.Wait()
	}()

	const pipeline = "orders"
	done := make(chan struct{})
	stopped := make(chan struct{})
	n.workers["source/"+pipeline] = worker{cancel: func() { close(stopped) }, done: done}
	restart := func(id string) {
		t.Helper()
		cmd := &runtime.Command{Id: id, NodeId: boot.Id, PipelineId: pipeline, Action: "restart"}
		envelope, err := runtime.NewEnvelope(runtime.KindCommand, boot.Id, pipeline, 1, cmd)
		if err != nil {
			t.Fatal(err)
		}
		if err := envelope.Sign(boot.MessageKey); err != nil {
			t.Fatal(err)
		}
		if err := n.handleEnvelope(ctx, envelope); err != nil {
			t.Fatal(err)
		}
	}
	restart("first")
	select {
	case <-stopped:
	default:
		t.Fatal("restart did not cancel the existing worker")
	}
	restart("duplicate")
	if n.state.Commands["duplicate"].GetStatus() != "failed" || n.state.Commands["first"].GetStatus() != "running" || !n.stopping[pipeline] {
		t.Fatal("duplicate restart interrupted the pending drain")
	}
	select {
	case <-n.requests.NotEmpty():
		t.Fatal("restart finished while the old worker was still draining")
	default:
	}
	close(done)
	select {
	case <-n.requests.NotEmpty():
		request, ok := n.requests.Pop()
		if !ok || request.kind != "restart-ready" || request.command.GetId() != "first" {
			t.Fatalf("unexpected drain completion: %s %s", request.kind, request.command.GetId())
		}
		n.handleRequest(ctx, request)
	case <-ctx.Done():
		t.Fatal("restart did not finish after the old worker drained")
	}
	if n.state.Commands["first"].GetStatus() != "completed" || n.stopping[pipeline] {
		t.Fatal("the first restart did not complete the drain")
	}
}
