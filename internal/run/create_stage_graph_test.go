package run

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/huangchengsir/pipewright/internal/configstate"
	"github.com/huangchengsir/pipewright/internal/runretry"
	"github.com/huangchengsir/pipewright/internal/storetest"
)

func TestCreateInitializesStageGraph(t *testing.T) {
	db := testDB(t)
	projectID := seedProject(t, db)
	r, err := New(db).Create(context.Background(), projectID, Trigger{Type: TriggerManual, Branch: "main"})
	if err != nil {
		t.Fatal(err)
	}
	var graph string
	if err := db.QueryRow(`SELECT stage_graph_json FROM pipeline_runs WHERE id=?`, r.ID).Scan(&graph); err != nil || graph != "[]" {
		t.Fatalf("new run graph = %q, %v", graph, err)
	}
}

func TestRetryChildInitializesStageGraph(t *testing.T) {
	st := storetest.Open(t)
	projectID := seedProject(t, st.DB)
	svc := New(st.DB)
	create, _ := RetryAdapters(svc)
	id := uuid.NewString()
	err := configstate.WithWriteTxContext(context.Background(), st.DB, func(ctx context.Context, q configstate.DBTX) error {
		return create(ctx, q, runretry.ChildInput{ID: id, ProjectID: projectID, CreatedAt: time.Now(), Trigger: runretry.Trigger{}})
	})
	if err != nil {
		t.Fatal(err)
	}
	var graph string
	if err := st.DB.QueryRow(`SELECT stage_graph_json FROM pipeline_runs WHERE id=?`, id).Scan(&graph); err != nil || graph != "[]" {
		t.Fatalf("retry child graph = %q, %v", graph, err)
	}
}
