package runretry

import (
	"context"
	"errors"
	"github.com/huangchengsir/pipewright/internal/configstate"
	"github.com/huangchengsir/pipewright/internal/store"
	"github.com/huangchengsir/pipewright/internal/storetest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestResourcesRequireActualExitBeforeReadOnlyReconciliation(t *testing.T) {
	storetest.ForEachDialect(t, func(t *testing.T, st *store.Store) {
		ctx := context.Background()
		f := newFixture(t, st)
		r, err := f.s.Submit(ctx, f.root, submitFor(f.plan(t), "owned-resources"))
		if err != nil {
			t.Fatal(err)
		}
		id := r.AttemptRunID
		prepared, err := f.s.Prepare(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		ex, _ := ExecutionFrom(prepared)
		cleanup, _ := ex.ControlNode("stage", "cleanup")
		if err = ex.Begin(prepared, cleanup); err != nil {
			t.Fatal(err)
		}
		prepared, err = WithNode(prepared, cleanup)
		if err != nil {
			t.Fatal(err)
		}
		ref := ResourceRef{Kind: "container", Name: "owned-name", Owner: "PRIVATE_OWNER_NONCE", RuntimeID: "runtime", ID: strings.Repeat("a", 64)}
		resource, err := TrackResource(prepared, ref)
		if err != nil {
			t.Fatal(err)
		}
		if err = UpdateResource(prepared, resource, ref, "active"); err != nil {
			t.Fatal(err)
		}
		if _, err = f.db.Exec("UPDATE pipeline_runs SET status='failed' WHERE id=?", id); err != nil {
			t.Fatal(err)
		}
		if err = f.s.Complete(ctx, id, "failed"); err != nil {
			t.Fatal(err)
		}
		var probes atomic.Int32
		absent := false
		f.s.resourceVerifier = func(context.Context, ResourceRef) (bool, error) { probes.Add(1); return absent, nil }
		report, err := f.s.Reconcile(ctx, id)
		if err != nil || report.Drained || probes.Load() != 0 {
			t.Fatal("inspected before real reader exit", report, err, probes.Load())
		}
		if err = f.s.MarkReaderExit(ctx, id, id, "test-owner"); !errors.Is(err, ErrBlocked) {
			t.Fatal("manufactured exit proof", err)
		}
		if err = configstate.StartActivityReaders(id, "test-owner"); err != nil {
			t.Fatal(err)
		}
		configstate.RecordActivityReadersExited(id, "test-owner")
		if err = f.s.MarkReaderExit(ctx, id, id, "test-owner"); err != nil {
			t.Fatal(err)
		}
		report, err = f.s.Reconcile(ctx, id)
		if err != nil || report.Drained || probes.Load() != 1 {
			t.Fatal(report, err, probes.Load())
		}
		absent = true
		report, err = f.s.Reconcile(ctx, id)
		if err != nil || !report.Drained || probes.Load() != 2 {
			t.Fatal(report, err, probes.Load())
		}
		var active int
		_ = f.db.QueryRow("SELECT COUNT(*) FROM project_activity WHERE run_id=? AND released_at IS NULL", id).Scan(&active)
		if active != 0 {
			t.Fatal("exact exited activity retained", active)
		}
		configstate.ForgetActivityReaders(id, "test-owner")
		var cipher []byte
		_ = f.db.QueryRow("SELECT ciphertext FROM run_retry_resources WHERE id=?", resource).Scan(&cipher)
		if strings.Contains(string(cipher), "PRIVATE_OWNER_NONCE") {
			t.Fatal("resource identity leaked in plaintext")
		}
	})
}

func TestSuccessfulCleanupWithoutExternalEffectIsDrained(t *testing.T) {
	storetest.ForEachDialect(t, func(t *testing.T, st *store.Store) {
		ctx := context.Background()
		f := newFixture(t, st)
		cleanup, ok := f.ex.ControlNode("stage", "cleanup")
		if !ok {
			t.Fatal("missing cleanup node")
		}
		if err := f.ex.Begin(ctx, cleanup); err != nil {
			t.Fatal(err)
		}
		if err := f.ex.Finish(ctx, cleanup, Outcome{
			Status:          "success",
			ExecutionMode:   "real",
			ExternalOutcome: "none",
			Complete:        true,
			Reusable:        true,
		}); err != nil {
			t.Fatal(err)
		}

		var drained int
		if err := f.db.QueryRow("SELECT resources_drained FROM run_retry_nodes WHERE attempt_id=? AND node_key=?", f.root, cleanup.Key).Scan(&drained); err != nil {
			t.Fatal(err)
		}
		if drained != 1 {
			t.Fatalf("successful cleanup without external effect was not drained: %d", drained)
		}
		ok, err := f.s.ResourcesDrained(ctx, f.root)
		if err != nil || !ok {
			t.Fatalf("resources remained blocked: drained=%v err=%v", ok, err)
		}
	})
}

func TestUnknownCreatorAndExternalTargetBlockDrainEvenWithoutBegunNode(t *testing.T) {
	f := newFixture(t, storetest.OpenForDialect(t, store.SQLite))
	ctx := context.Background()
	if _, e := f.db.Exec("UPDATE run_retry_nodes SET owner_epoch='' WHERE attempt_id='root'"); e != nil {
		t.Fatal(e)
	}
	if _, e := f.db.Exec("INSERT INTO run_retry_external_targets(id,root_id,node_key,attempt_id,server_id,state,created_at,updated_at) VALUES('inconsistent','root',?,'root','server','running',0,0)", f.nodes["b"].Key); e != nil {
		t.Fatal(e)
	}
	drained, e := f.s.ResourcesDrained(ctx, "root")
	if e != nil || drained {
		t.Fatal("started==0 bypassed target ledger", drained, e)
	}
	c, e := f.s.Context(ctx, "root")
	if e != nil || !c.OutcomeUnknown {
		t.Fatal(c, e)
	}
}

func TestTargetReconcileUsesKnownPersistedExitAndNeverDispatches(t *testing.T) {
	storetest.ForEachDialect(t, func(t *testing.T, st *store.Store) {
		ctx := context.Background()
		f := newFixture(t, st)
		request, err := f.s.Submit(ctx, f.root, submitFor(f.plan(t), "target-reconcile"))
		if err != nil {
			t.Fatal(err)
		}
		id := request.AttemptRunID
		prepared, err := f.s.Prepare(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		ex, _ := ExecutionFrom(prepared)
		node := f.nodes["b"]
		if err = ex.Begin(prepared, node); err != nil {
			t.Fatal(err)
		}
		op, err := f.s.BeginTarget(prepared, id, node, "server", TargetProof{Kind: "command", ConfigHash: "private", ConnectionFingerprint: "binding"})
		if err != nil {
			t.Fatal(err)
		}
		proof := op.Proof
		proof.ExitKnown = true
		proof.ExitCode = 0
		if err = f.s.ProgressTarget(prepared, id, node.Key, op.ID, proof); err != nil {
			t.Fatal(err)
		}
		if err = ex.Finish(prepared, node, Outcome{Status: "failed", ExecutionMode: "real", ExternalOutcome: "unknown", Targets: []TargetReceipt{{ServerID: "server", Status: "failed", OperationID: op.ID, SourceAttemptID: id}}}); err != nil {
			t.Fatal(err)
		}
		if _, err = f.db.Exec("UPDATE pipeline_runs SET status='failed' WHERE id=?", id); err != nil {
			t.Fatal(err)
		}
		if err = f.s.Complete(ctx, id, "failed"); err != nil {
			t.Fatal(err)
		}
		probes := 0
		f.s.targetVerifier = func(_ context.Context, o TargetOperation) (string, TargetProof, error) {
			probes++
			if !o.Proof.ExitKnown {
				return "", o.Proof, ErrUnknown
			}
			return "success", o.Proof, nil
		}
		report, err := f.s.Reconcile(ctx, id)
		if err != nil || report.Drained || probes != 0 {
			t.Fatal(report, err, probes)
		}
		if err = configstate.StartActivityReaders(id, "test-owner"); err != nil {
			t.Fatal(err)
		}
		configstate.RecordActivityReadersExited(id, "test-owner")
		if err = f.s.MarkReaderExit(ctx, id, id, "test-owner"); err != nil {
			t.Fatal(err)
		}
		report, err = f.s.Reconcile(ctx, id)
		if err != nil || !report.Drained || probes != 1 || f.dispatched.Load() != 1 {
			t.Fatal(report, err, probes, f.dispatched.Load())
		}
		configstate.ForgetActivityReaders(id, "test-owner")
		p, err := f.s.Plan(ctx, id, []string{node.Key})
		if err != nil || !p.CanSubmit {
			t.Fatal(p, err)
		}
		saved, err := f.s.TargetOperation(ctx, id, node.Key, op.ID)
		if err != nil || saved.State != "success" || saved.AttemptID != id {
			t.Fatal(saved, err)
		}
		view, err := f.s.Context(ctx, id)
		if err != nil || view.OutcomeUnknown {
			t.Fatal(view, err)
		}
	})
}

func TestLegacyFailedNoEffectRemoteCleanupRepairsOnlyWhenLedgersClear(t *testing.T) {
	storetest.ForEachDialect(t, func(t *testing.T, st *store.Store) {
		ctx := context.Background()
		f := newFixture(t, st)
		cleanup, ok := f.ex.ControlNode("stage", "cleanup")
		if !ok {
			t.Fatal("missing cleanup node")
		}
		if err := f.ex.Begin(ctx, cleanup); err != nil {
			t.Fatal(err)
		}
		if err := f.ex.Finish(ctx, cleanup, Outcome{
			Status:          "failed",
			ExecutionMode:   "real",
			ExternalOutcome: "none",
		}); err != nil {
			t.Fatal(err)
		}
		drained, err := f.s.ResourcesDrained(ctx, f.root)
		if err != nil || drained {
			t.Fatalf("legacy failed cleanup unexpectedly drained: %v %v", drained, err)
		}
		report, err := f.s.Reconcile(ctx, f.root)
		if err != nil || !report.Drained {
			t.Fatalf("legacy cleanup not repaired: %+v %v", report, err)
		}
		var status string
		var drainedFlag int
		if err := f.db.QueryRow("SELECT status,resources_drained FROM run_retry_nodes WHERE attempt_id=? AND node_key=?", f.root, cleanup.Key).Scan(&status, &drainedFlag); err != nil {
			t.Fatal(err)
		}
		if status != "success" || drainedFlag != 1 {
			t.Fatalf("repaired node status=%q drained=%d", status, drainedFlag)
		}
		l, err := f.s.load(ctx, f.root)
		if err != nil {
			t.Fatal(err)
		}
		records, err := f.s.records(ctx, f.root)
		if err != nil {
			t.Fatal(err)
		}
		o, err := f.s.outcome(ctx, l, cleanup, records[cleanup.Key])
		if err != nil || o.Status != "success" || o.ExternalOutcome != "verified" || o.ReasonCode != "resources_verified" {
			t.Fatalf("repaired outcome=%+v err=%v", o, err)
		}
	})
}

func TestLegacyFailedNoEffectRemoteCleanupStaysHeldWithPendingTarget(t *testing.T) {
	storetest.ForEachDialect(t, func(t *testing.T, st *store.Store) {
		ctx := context.Background()
		f := newFixture(t, st)
		prepared, err := f.s.Prepare(ctx, f.root)
		if err != nil {
			t.Fatal(err)
		}
		ex, _ := ExecutionFrom(prepared)
		cleanup, _ := ex.ControlNode("stage", "cleanup")
		if err := ex.Begin(prepared, cleanup); err != nil {
			t.Fatal(err)
		}
		l, err := f.s.load(ctx, f.root)
		if err != nil {
			t.Fatal(err)
		}
		proof := TargetProof{Kind: "command", ConfigHash: "private", ConnectionFingerprint: "binding", RootID: l.root, NodeKey: f.nodes["b"].Key, AttemptID: f.root, ServerID: "server", ProcessOwner: "runtime-1"}
		cipher, err := f.s.seal("target", l.root, "pending", proof)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.db.Exec("INSERT INTO run_retry_external_targets(id,root_id,node_key,attempt_id,server_id,state,ciphertext,created_at,updated_at) VALUES('pending',?,?,?,?,'running',?,0,0)", l.root, f.nodes["b"].Key, f.root, "server", cipher); err != nil {
			t.Fatal(err)
		}
		if err := ex.Finish(prepared, cleanup, Outcome{Status: "failed", ExecutionMode: "real", ExternalOutcome: "none"}); err != nil {
			t.Fatal(err)
		}
		report, err := f.s.Reconcile(ctx, f.root)
		if err != nil || report.Drained {
			t.Fatalf("legacy cleanup repaired with pending target: %+v %v", report, err)
		}
		var drained int
		if err := f.db.QueryRow("SELECT resources_drained FROM run_retry_nodes WHERE attempt_id=? AND node_key=?", f.root, cleanup.Key).Scan(&drained); err != nil || drained != 0 {
			t.Fatalf("pending target cleanup drained=%d err=%v", drained, err)
		}
	})
}
