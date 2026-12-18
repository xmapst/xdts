package node

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/credential"
	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestConsistentSnapshotStagesBeforeAdmission(t *testing.T) {
	db := &receiptJobTestStore{SQLite: testStorage(t)}
	cmd, pc := stagedTestCommand()
	p := pc.Pipeline
	base := &core.Position{Gtid: "09876543-4321-4321-abcd-0123456789ab:1"}
	claim := &runtime.PipelineControl{PipelineId: p.Id, SourceId: p.SourceId, Generation: 3, SnapshotGeneration: 3, Leadership: "first-lease", Initialized: true, Position: base}
	n := stagedTestOwner(t, db, cmd, pc, claim)
	call := func(r requestMessage) responseMessage {
		r.reply, r.command, r.control = make(chan responseMessage, 1), cmd, claim
		n.handleRequest(t.Context(), r.owned())
		return <-r.reply
	}
	check := func(r requestMessage) responseMessage {
		t.Helper()
		result := call(r)
		if result.err != nil {
			t.Fatal(result.err)
		}
		return result
	}
	begin := func() FullSyncManifest {
		state := check(requestMessage{kind: "full-sync-begin"}).fullSync
		return check(requestMessage{kind: "full-sync-started", fullSync: FullSyncManifest{
			AttemptID: state.AttemptID, Position: base, Fingerprint: "tables", SnapshotGeneration: claim.SnapshotGeneration,
		}}).fullSync
	}
	stage := func(state FullSyncManifest, id string, sequence uint64) {
		b := &data.DataBatch{Id: id, PipelineId: p.Id, FullSyncId: cmd.Id, Revision: 1, Position: base,
			SnapshotGeneration: claim.SnapshotGeneration, Events: []*data.RowEvent{{Kind: "insert"}}}
		check(requestMessage{kind: "full-sync-stage", batch: b, fullSync: FullSyncManifest{
			AttemptID: state.AttemptID, Cursor: &engine.SegmentCursor{BatchIndex: sequence}, Progress: &runtime.FullSyncProgress{ScannedRows: 1},
		}})
	}
	old := begin()
	stage(old, "obsolete-batch", 1)
	if _, _, err := n.prepareFullSyncExtract(pc, &data.DataBatch{Id: "obsolete-batch", FullSyncId: cmd.Id, PipelineId: p.Id}); err == nil {
		t.Fatal("unsealed attempt allowed publication")
	}
	n = stagedTestOwner(t, db, cmd, pc, claim)
	next := begin()
	if next.AttemptID == old.AttemptID || next.Progress.TotalBatches != 0 {
		t.Fatalf("interrupted read view retained its scan: %+v", next)
	}
	if err := collectFullSyncStages(t.Context(), db, db); err != nil {
		t.Fatal(err)
	}
	if found, err := db.Load(stagedFullSyncKey(old.AttemptID, 1), &stagedFullSyncBatch{}); err != nil || found {
		t.Fatalf("old staged rows survived retirement, found=%t error=%v", found, err)
	}
	stage(next, "first", 1)
	stage(next, "second", 2)
	seal := requestMessage{kind: "full-sync-seal", fullSync: FullSyncManifest{AttemptID: next.AttemptID, High: base.Gtid}}
	db.fail = true
	if result := call(seal); result.err == nil || n.state.FullSync[cmd.Id].High != "" {
		t.Fatal("failed seal reached durable state")
	}
	db.fail = false
	sealed := check(seal).fullSync
	if err := db.Apply([]store.Item{{Key: stagedFullSyncKey(sealed.AttemptID, 2), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	n.start(t.Context())
	unexpected := errors.New("missing staged batch escaped the preflight check")
	err := n.publishMaterializedFullSync(t.Context(), cmd, sealed, claim, nil,
		func(*data.DataBatch, func(context.Context) error) error { return unexpected },
		func(string) func(context.Context) error { return nil })
	if err == nil || errors.Is(err, unexpected) || !fullSyncRetryable(err) {
		t.Fatalf("missing sealed batches did not trigger a fresh view before publication: %v", err)
	}
	if err := n.stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	n = stagedTestOwner(t, db, cmd, pc, claim)
	sealed = begin()
	stage(sealed, "replacement-first", 1)
	stage(sealed, "replacement-second", 2)
	seal.fullSync.AttemptID = sealed.AttemptID
	sealed = check(seal).fullSync
	promote := requestMessage{kind: "full-sync-promote", fullSync: sealed, fullSyncSequence: 1}
	db.fail = true
	if result := call(promote); result.err == nil || result.batch != nil || len(n.state.FullSync[cmd.Id].Admissions) != 0 {
		t.Fatal("failed promotion released a batch")
	}
	db.fail = false
	first := check(promote)
	if first.batch.GetId() != "replacement-first" || len(first.fullSync.Admissions) != 1 {
		t.Fatalf("wrong first sealed batch: %+v", first)
	}
	if result := call(requestMessage{kind: "full-sync-restart", fullSync: sealed}); result.err == nil {
		t.Fatal("a new source view can replace a batch that may have been published")
	}
	if err := db.Apply([]store.Item{{Key: stagedFullSyncKey(sealed.AttemptID, 2), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	promote.fullSyncSequence++
	if result := call(promote); !errors.Is(result.err, errFullSyncStageLost) || fullSyncRetryable(result.err) {
		t.Fatalf("sealed source view did not fail closed on a potentially partial load: %v", result.err)
	}
}

func TestConsistentSnapshotMaterializationOnMySQL(t *testing.T) {
	dsn := os.Getenv("XDTS_TEST_STAGED_SNAPSHOT_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires a disposable GTID MySQL instance")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid test DSN")
	}
	host, portText, err := net.SplitHostPort(cfg.Addr)
	if err != nil || cfg.Net != "tcp" {
		t.Fatal("test requires a TCP database connection")
	}
	port, err := strconv.ParseInt(portText, 10, 32)
	if err != nil {
		t.Fatal("invalid test port")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	sqlDB, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("cannot open test mysql")
	}
	defer sqlDB.Close()
	query := func(statement string) {
		t.Helper()
		if _, err := sqlDB.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	sourceName, stateName := "rs_source_"+suffix, "rs_state_"+suffix
	for _, name := range []string{sourceName, stateName} {
		query("CREATE DATABASE " + name)
		defer func() { _, _ = sqlDB.Exec("DROP DATABASE " + name) }()
	}
	query("CREATE TABLE " + sourceName + ".orders (id INT PRIMARY KEY, label TEXT) ENGINE=InnoDB")
	query("INSERT INTO " + sourceName + ".orders VALUES (1,'first'),(2,'obsolete'),(3,'old')")
	cmd, pc := stagedTestCommand()
	pc.Pipeline.Parameters.BatchSize = 1
	pc.Pairs[0].Source.Host, pc.Pairs[0].Source.Port = host, port
	pc.Pairs[0].Source.Username, pc.Pairs[0].Source.Password = cfg.User, cfg.Passwd
	pc.Pairs[0].Pair.SourceTable.Schema = sourceName
	pc.Pairs[0].Target.Properties = map[string]string{database.AtomicReceiptSchemaProperty: "xdts_test_receipts"}
	processor, err := engine.New(pc)
	if err != nil {
		t.Fatal(err)
	}
	defer processor.Close()
	parked, err := processor.CurrentPosition(ctx)
	if err != nil {
		t.Fatal(err)
	}
	claim := &runtime.PipelineControl{PipelineId: pc.Pipeline.Id, SourceId: pc.Pipeline.SourceId, Generation: 3, SnapshotGeneration: 3,
		Leadership: "first-lease", Initialized: true, Position: parked}
	cfg.DBName = stateName
	key, err := credential.Local(os.Getenv("XDTS_TEST_STAGED_SNAPSHOT_KEY"), filepath.Join(t.TempDir(), "key"))
	if err != nil {
		t.Fatal(err)
	}
	open := func() (*store.NodeMySQL, *runtimeOwner) {
		t.Helper()
		owner, err := store.OpenNodeMySQL(ctx, cfg.FormatDSN(), "source", key)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = owner.Close() })
		db, err := owner.Runtime(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return owner, stagedTestOwner(t, db, cmd, pc, claim)
	}
	runtimeDB, n := open()
	scan, cancelScan := context.WithCancel(ctx)
	defer cancelScan()
	n.onRequest = func(runCtx context.Context, r requestMessage) bool {
		if r.kind != "full-sync-stage" {
			return false
		}
		handled := n.handleFullSyncRequest(runCtx, r.withDefaults())
		cancelScan()
		return handled
	}
	n.start(ctx)
	begin := func() FullSyncManifest {
		t.Helper()
		result := n.submit(ctx, requestMessage{kind: "full-sync-begin", command: cmd})
		if result.err != nil {
			t.Fatal(result.err)
		}
		return result.fullSync
	}
	stop := func(db *store.NodeMySQL) {
		t.Helper()
		if err := n.stop(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	attempt := begin()
	if _, err := n.materializeFullSync(scan, cmd, attempt, processor, claim, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted MySQL view unexpectedly completed: %v", err)
	}
	partial := n.submit(ctx, requestMessage{kind: "full-sync-lookup", command: cmd}).fullSync
	if partial.Progress.GetTotalBatches() != 1 || partial.High != "" || partial.Progress.GetCompletedBatches() != 0 {
		t.Fatalf("interrupted view escaped staging: %+v", partial)
	}
	stop(runtimeDB)
	query("DELETE FROM " + sourceName + ".orders WHERE id=2")
	query("UPDATE " + sourceName + ".orders SET label='revised' WHERE id=3")
	query("INSERT INTO " + sourceName + ".orders VALUES (4,'later')")
	claim.Generation, claim.Leadership = 4, "second-lease"
	runtimeDB, n = open()
	n.start(ctx)
	attempt = begin()
	if attempt.AttemptID == partial.AttemptID {
		t.Fatal("interrupted view did not get a fresh attempt")
	}
	sealed, err := n.materializeFullSync(ctx, cmd, attempt, processor, claim, true)
	if err != nil || sealed.High == "" || sealed.Progress.TotalBatches != 3 {
		t.Fatalf("new source view failed to seal: %+v, %v", sealed, err)
	}
	missingAck := errors.New("test lost target acknowledgement")
	var publishedID string
	if err := n.publishMaterializedFullSync(ctx, cmd, sealed, claim, nil,
		func(batch *data.DataBatch, _ func(context.Context) error) error {
			publishedID = batch.Id
			return missingAck
		}, func(string) func(context.Context) error { return nil }); !errors.Is(err, missingAck) || publishedID == "" {
		t.Fatalf("lost acknowledgement fault did not leave an admission: %v", err)
	}
	stop(runtimeDB)
	query("UPDATE " + sourceName + ".orders SET label='after-seal'")
	claim.Generation, claim.Leadership = 5, "third-lease"
	runtimeDB, n = open()
	n.onRequest = func(_ context.Context, r requestMessage) bool {
		if r.kind != "check-staged-publication" {
			return false
		}
		archive, _, err := n.prepareFullSyncExtract(pc, r.batch)
		r.respond(responseMessage{fullSync: archive, err: err})
		return true
	}
	n.start(ctx)
	resumed := begin()
	if resumed.AttemptID != sealed.AttemptID || resumed.High != sealed.High || !resumed.Position.Equal(sealed.Position) ||
		len(resumed.Admissions) != 1 || resumed.Admissions[0].BatchID != publishedID {
		t.Fatalf("sealed view changed on reopen: %+v", resumed)
	}
	var got []string
	emit := func(batch *data.DataBatch, committed func(context.Context) error) error {
		if len(got) == 0 && batch.Id != publishedID {
			return errors.New("the retained batch changed identity after the lost acknowledgement")
		}
		got = append(got, batch.Events[0].After["label"].GetStringValue())
		batch.Generation, batch.Leadership = claim.Generation, claim.Leadership
		prepared := n.submit(ctx, requestMessage{kind: "check-staged-publication", batch: batch})
		if prepared.err != nil || prepared.fullSync.CommandID != "" {
			return errors.Join(prepared.err, errors.New("published batch did not reuse its staged Extract output"))
		}
		return committed(ctx)
	}
	checkpoint := func(id string) func(context.Context) error {
		return func(ctx context.Context) error {
			return n.submit(ctx, requestMessage{kind: "full-sync-emitted", command: cmd, fullSyncBatchID: id, fullSync: resumed}).err
		}
	}
	if err := n.publishMaterializedFullSync(ctx, cmd, resumed, claim, nil, emit, checkpoint); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "first,revised,later" {
		t.Fatalf("published rows did not come from the sealed read view: %v", got)
	}
	replay := n.submit(ctx, requestMessage{kind: "full-sync-replay-start", command: cmd, control: claim,
		fullSync: FullSyncManifest{AttemptID: resumed.AttemptID, High: sealed.High}})
	if replay.err != nil || !replay.fullSync.ReplayResume || !replay.fullSync.Progress.GetReplayApplied().Equal(sealed.Position) {
		t.Fatalf("replay did not start at the original sealed baseline: %+v", replay)
	}
	stop(runtimeDB)
	claim.Generation, claim.Leadership = 6, "fourth-lease"
	runtimeDB, n = open()
	n.start(ctx)
	defer stop(runtimeDB)
	replayResumed := begin()
	if replayResumed.Progress.GetStage() != "REPLAYING" || replayResumed.Progress.GetReplayGoal() != sealed.High ||
		replayResumed.Progress.GetCompletedBatches() != 3 || !replayResumed.Progress.GetReplayApplied().Equal(sealed.Position) {
		t.Fatalf("reopening replay lost the original sealed state: %+v", replayResumed)
	}
}

func stagedTestCommand() (*runtime.Command, *runtime.PipelineConfig) {
	pc := pipelineConfig()
	pc.Channel.Status = "STOP"
	pc.Pipeline.Parameters.FullsyncMode = "consistent_snapshot"
	pc.Pipeline.Parameters.Parallelism = 1
	return &runtime.Command{Id: "full-copy", PipelineId: pc.Pipeline.Id, Action: "full-sync", Status: "running",
		FullSyncCompletion: runtime.FullSyncKeepPaused, SnapshotResume: true}, pc
}

func stagedTestOwner(t *testing.T, db store.Interface, cmd *runtime.Command, pc *runtime.PipelineConfig, claim *runtime.PipelineControl) *runtimeOwner {
	t.Helper()
	n, err := newRuntimeOwner(bootstrap(), db, &testBus{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	n.state.Commands[cmd.Id] = proto.CloneOf(cmd)
	n.state.Controls[pc.Pipeline.Id] = proto.CloneOf(claim)
	n.state.Positions[pc.Pipeline.Id] = claim.Position.DeepCopy()
	n.onStart = func(context.Context) error { return nil }
	n.onTick = func(context.Context) {}
	if err := n.save(); err != nil {
		t.Fatal(err)
	}
	return n
}
