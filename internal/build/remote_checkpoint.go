package build

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/huangchengsir/pipewright/internal/dagrun"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/runretry"
)

// Remote stages use the existing Runner transport but must still complete the
// checkpoint graph that downstream explicit artifact selectors consult.
func (b *Builder) runRemoteStageCheckpoint(ctx context.Context, stage pipeline.Stage, rep dagrun.StageReporter, ex runretry.Execution, driver Driver, execute func(dagrun.StageReporter) error) (stageErr error) {
	init, err := beginControl(ctx, ex, stage.ID, "init")
	if err != nil {
		return err
	}
	if err := finishControl(ctx, ex, init, run.StepSuccess, "none", rep); err != nil {
		return err
	}
	track := &remoteCheckpointReporter{StageReporter: rep, ctx: ctx, ex: ex, stage: stage, builder: &Builder{driver: driver}, started: map[string]*remoteCheckpointJob{}}
	defer func() {
		// Close every stage boundary even when a remote command fails; a failed
		// producer must never be mistaken for a reusable successful checkpoint.
		for _, key := range []string{"jobs_done", "barrier"} {
			n, e := beginControl(context.WithoutCancel(ctx), ex, stage.ID, key)
			if e != nil {
				_ = rep.Log(context.WithoutCancel(ctx), streamStderr, fmt.Sprintf("检查点阶段收尾失败：control=%s begin: %v", key, e))
				stageErr = errors.Join(stageErr, e)
				continue
			}
			status := run.StepSuccess
			if stageErr != nil {
				status = run.StepFailed
			}
			if e := finishControl(ctx, ex, n, status, "none", rep); e != nil {
				_ = rep.Log(context.WithoutCancel(ctx), streamStderr, fmt.Sprintf("检查点阶段收尾失败：control=%s finish: %v", key, e))
				stageErr = errors.Join(stageErr, e)
			}
		}
		// The cleanup control records cleanup verification, not whether the
		// business job succeeded. Canceling or failing a remote job used to set
		// this node to failed/drained=0, leaving a durable cleanup_unknown hold
		// even after the run workspace was deleted. Only an explicitly
		// unverified resource cleanup may keep the control undrained.
		n, e := beginControl(context.WithoutCancel(ctx), ex, stage.ID, "cleanup")
		if e != nil {
			_ = rep.Log(context.WithoutCancel(ctx), streamStderr, fmt.Sprintf("检查点阶段清理失败：control=cleanup begin: %v", e))
			stageErr = errors.Join(stageErr, e)
			return
		}
		status, external := run.StepSuccess, "none"
		if errors.Is(stageErr, errToolchainCleanup) {
			status, external = "outcome_unknown", "unknown"
		}
		if e := finishControl(ctx, ex, n, status, external, rep); e != nil {
			_ = rep.Log(context.WithoutCancel(ctx), streamStderr, fmt.Sprintf("检查点阶段清理失败：control=cleanup finish: %v", e))
			stageErr = errors.Join(stageErr, e)
		}
		if stageErr != nil {
			_ = rep.Log(context.WithoutCancel(ctx), streamStderr, "远程阶段最终失败（业务 job 可能已成功）："+stageErr.Error())
		}
	}()
	stageErr = execute(track)
	return stageErr
}

type remoteCheckpointJob struct {
	node     runretry.NodeRef
	recorder *recoveryReporter
	job      pipeline.Job
}

type remoteCheckpointReporter struct {
	dagrun.StageReporter
	ctx     context.Context
	ex      runretry.Execution
	stage   pipeline.Stage
	builder *Builder
	started map[string]*remoteCheckpointJob
	current *remoteCheckpointJob
}

func (r *remoteCheckpointReporter) JobRunning(ctx context.Context, id string) error {
	n, ok := r.ex.Node(r.stage.ID, id)
	if !ok {
		return runretry.ErrInvalid
	}
	if err := r.ex.Begin(ctx, n); err != nil {
		return err
	}
	var job pipeline.Job
	for _, j := range r.stage.Jobs {
		if j.ID == id {
			job = j
			break
		}
	}
	r.started[id] = &remoteCheckpointJob{node: n, job: job, recorder: &recoveryReporter{StageReporter: r.StageReporter.JobReporter(id), b: r.builder, node: n, outputs: runretry.Inputs{Images: map[string]runretry.ImageRef{}}, mode: run.ExecutionReal}}
	return r.StageReporter.JobRunning(ctx, id)
}

func (r *remoteCheckpointReporter) JobReporter(id string) dagrun.StageReporter {
	return &remoteCheckpointReporter{StageReporter: r.StageReporter.JobReporter(id), ctx: r.ctx, ex: r.ex, stage: r.stage, builder: r.builder, started: r.started, current: r.started[id]}
}

func (r *remoteCheckpointReporter) RecordExecution(mode string) {
	if r.current != nil {
		r.current.recorder.RecordExecution(mode)
		return
	}
	run.RecordExecution(r.StageReporter, mode)
}

func (r *remoteCheckpointReporter) EmitArtifact(ctx context.Context, a run.Artifact) error {
	if r.current == nil {
		return r.StageReporter.EmitArtifact(ctx, a)
	}
	if a.Type == run.ArtifactImage && a.Metadata["pushed"] == true {
		repository, _ := a.Metadata["digestRepository"].(string)
		manifest, _ := a.Metadata["digest"].(string)
		if repository == "" || imageReferenceRepository(a.Reference) != repository || !imageManifestDigest.MatchString(manifest) {
			return runretry.ErrUnavailable
		}
	}
	nodeCtx, err := runretry.WithNode(ctx, r.current.node)
	if err != nil {
		return err
	}
	return r.current.recorder.EmitArtifact(nodeCtx, a)
}

func (r *remoteCheckpointReporter) JobDone(ctx context.Context, id, status string) error {
	job := r.started[id]
	if job == nil {
		return runretry.ErrInvalid
	}
	delete(r.started, id)
	outcome := runretry.Outcome{Status: status, ExecutionMode: job.recorder.mode, ExternalOutcome: "none", Outputs: job.recorder.outputs, Complete: status == run.StepSuccess && !job.recorder.invalid, Reusable: status == run.StepSuccess && !job.recorder.invalid}
	if job.job.Type == "push_image" && status == run.StepSuccess {
		outcome.ExternalOutcome = "verified"
	}
	runretry.ApplyOutputPolicy(job.job, &outcome, time.Now())
	checkpointErr := checkpointWarning(context.WithoutCancel(ctx), job.recorder, r.ex.Finish(context.WithoutCancel(ctx), job.node, outcome))
	stepErr := r.StageReporter.JobDone(ctx, id, status)
	if job.recorder.invalid && status == run.StepSuccess {
		return errors.Join(fmt.Errorf("remote artifact checkpoint identity unavailable"), checkpointErr, stepErr)
	}
	return errors.Join(checkpointErr, stepErr)
}
