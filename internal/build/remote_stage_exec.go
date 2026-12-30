package build

// remote_stage_exec.go 把「按项目 runner 配置派发到远程构建机执行」接到 DAG 阶段执行器(FR-8-14 续):
// 项目配了远程 runner → 本阶段的 script job 下沉到该远程机执行;否则本地执行(NewStageExecutor 原状)。
//
// 远程执行模型:
//  1. 远程 runner 创建临时工作区；默认在 runner 主机 checkout，显式配置 source image 时才进容器。
//  2. 在远程机用容器跑 script job(NewRemoteDriver:shellDriver 经 SSH Commander → 远程 `docker run`),
//     日志经 reporterSink 回流。
//  3. 收尾删远程工作区(尽力)。
//
// 安全/语义沿用:命令 array 化(不拼 shell);secret 经 -e 注入容器(与本地同,不更差);失败映射 ErrBuildFailed。
// 边界(后续增量):远程测试报告/质量门禁采集(报告文件在远程,本期不回采,优雅跳过);多 runner 负载均衡 /
// 按 stage 选 runner。

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	log "log"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/huangchengsir/pipewright/internal/dagrun"
	"github.com/huangchengsir/pipewright/internal/gitauth"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/runretry"
	"github.com/huangchengsir/pipewright/internal/target"
	"github.com/huangchengsir/pipewright/internal/tenancy"
	"github.com/huangchengsir/pipewright/internal/vault"
)

// RunnerLookup 解析某项目的远程 runner 服务器 id(空/false = 本地构建)。runner.Service 即满足。
type RunnerLookup interface {
	RunnerFor(ctx context.Context, projectID string) (serverID string, ok bool)
}

// remoteExec 抽象远程执行所需的 target 能力(Exec + Upload;target.Service 即满足;便于 fake 单测)。
type remoteExec interface {
	RemoteExecer // Exec(ctx, serverID, cmd) (*target.ExecResult, error)
	Upload(ctx context.Context, serverID string, content io.Reader, remotePath string) error
}

type remoteFileUploader interface {
	UploadFile(context.Context, string, io.Reader, string) error
}

func uploadRemoteFile(ctx context.Context, tgt remoteExec, serverID string, content []byte, remotePath string) error {
	if uploader, ok := tgt.(remoteFileUploader); ok {
		return uploader.UploadFile(ctx, serverID, bytes.NewReader(content), remotePath)
	}
	return tgt.Upload(ctx, serverID, bytes.NewReader(content), remotePath)
}

func remoteCommandError(operation string, out *target.ExecResult, execErr error) error {
	if execErr != nil {
		return fmt.Errorf("build: %s: %w", operation, execErr)
	}
	if out == nil {
		return fmt.Errorf("build: %s: no result returned", operation)
	}
	stderr := strings.TrimSpace(out.Stderr)
	stdout := strings.TrimSpace(out.Stdout)
	if len(stderr) > 512 {
		stderr = stderr[:512] + "..."
	}
	if len(stdout) > 512 {
		stdout = stdout[:512] + "..."
	}
	return fmt.Errorf("build: %s: remote exit=%d stderr=%q stdout=%q", operation, out.ExitCode, stderr, stdout)
}

type remoteRunWorkspace struct {
	mu      sync.Mutex
	server  string
	path    string
	target  remoteExec
	cleanup func(context.Context) error
}

func (w *remoteRunWorkspace) finish(ctx context.Context) error {
	w.mu.Lock()
	cleanup := w.cleanup
	path := w.path
	w.mu.Unlock()
	if cleanup == nil {
		return nil
	}
	if err := cleanup(ctx); err != nil {
		log.Printf("[runner] remote workspace cleanup failed path=%s error=%v", path, err)
		return err
	}
	w.mu.Lock()
	// Clear the callback only after the remote side confirms deletion. A
	// transient SSH/Runner failure must remain retryable by the run cleanup.
	w.cleanup = nil
	w.mu.Unlock()
	log.Printf("[runner] remote workspace cleaned path=%s", path)
	return nil
}

func (w *remoteRunWorkspace) get(ctx context.Context, serverID string, tgt remoteExec) (string, remoteExec, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.path != "" {
		return w.path, w.target, nil
	}
	path := "/tmp/pipewright-remote/" + sanitizeRemoteSeg(serverID) + "-" + sanitizeRemoteSeg(uuid.NewString())
	w.server = serverID
	w.target = tgt
	if creator, ok := tgt.(target.WorkspaceCreator); ok {
		owned, err := creator.CreateWorkspace(ctx, serverID)
		if err != nil {
			return "", nil, err
		}
		path = owned.Directory()
		w.target = owned
		w.cleanup = owned.Cleanup
	} else {
		w.cleanup = func(c context.Context) error {
			out, err := tgt.Exec(c, serverID, []string{"rm", "-rf", "--", path})
			if err != nil {
				return err
			}
			if out == nil || out.ExitCode != 0 {
				return target.ErrWorkspaceCleanup
			}
			return nil
		}
	}
	w.path = path
	return path, w.target, nil
}

// NewStageExecutorWithRunner 返回「按项目 runner 配置派发本地/远程」的阶段执行器。
// lookup 或 tgt 为 nil → 退化为纯本地(NewStageExecutor)。
func NewStageExecutorWithRunner(b *Builder, reportSink TestReportSink, lookup RunnerLookup, tgt remoteExec) dagrun.StageExecutor {
	local := NewStageExecutor(b, reportSink)
	var workspaces sync.Map
	workspaceFor := func(ctx context.Context, runID string) *remoteRunWorkspace {
		if value, ok := workspaces.Load(runID); ok {
			return value.(*remoteRunWorkspace)
		}
		created := &remoteRunWorkspace{}
		actual, loaded := workspaces.LoadOrStore(runID, created)
		if loaded {
			return actual.(*remoteRunWorkspace)
		}
		if run.CleanupRegistryAvailable(ctx) {
			run.RegisterCleanup(ctx, func(cleanupCtx context.Context) error {
				if err := created.finish(cleanupCtx); err != nil {
					return err
				}
				workspaces.Delete(runID)
				return nil
			})
		}
		return created
	}
	if lookup == nil || tgt == nil {
		return func(ctx context.Context, r *run.Run, stage pipeline.Stage, rep dagrun.StageReporter) error {
			if kubernetesStage(stage) {
				return local(ctx, r, stage, rep)
			}
			if ex, ok := runretry.ExecutionFrom(ctx); ok && len(ex.Snapshot().RunnerRefs) > 0 {
				return runretry.ErrUnavailable
			}
			return local(ctx, r, stage, rep)
		}
	}
	return func(ctx context.Context, r *run.Run, stage pipeline.Stage, rep dagrun.StageReporter) error {
		sourceStage := hasGitSourceJob(stage)
		_, executionPresent := runretry.ExecutionFrom(ctx)
		log.Printf("[runner-trace] run=%s stage=%s sourceStage=%t executionPresent=%t", r.ID, stage.ID, sourceStage, executionPresent)
		for _, jb := range stage.Jobs {
			if strings.TrimSpace(jb.Type) == "git_source" {
				if source, enabled := run.SourceFromContext(ctx); enabled {
					log.Printf("[source-route] run=%s stage=%s source executor entered commit=%s", r.ID, stage.ID, source.CommitSHA)
				} else {
					log.Printf("[source-route] run=%s stage=%s source executor entered without context", r.ID, stage.ID)
				}
			}
		}
		if kubernetesStage(stage) && !sourceStage {
			_ = rep.Log(ctx, streamStdout, "· 本阶段使用 Kubernetes 执行路径，未派发到 SSH Runner")
			return local(ctx, r, stage, rep)
		}
		if !remoteRunnerStage(stage) && !sourceStage {
			_ = rep.Log(ctx, streamStdout, "· 本阶段由部署/通知专用服务执行，不使用构建 Runner")
			return local(ctx, r, stage, rep)
		}
		if ex, ok := runretry.ExecutionFrom(ctx); ok && runretry.IsRecovery(ex) {
			for _, jb := range stage.Jobs {
				if isPackageFilesJob(jb.Type) {
					// A recovery attempt cannot silently fall back to the local
					// executor: it has no access to the pinned Runner checkout.
					_ = rep.Log(ctx, streamStderr, "部署文件生产节点暂不支持恢复重建；未在控制端读取源码")
					return runretry.ErrUnavailable
				}
			}
			log.Printf("[runner-trace] run=%s stage=%s entering execution branch executionType=%T isRecovery=%t", r.ID, stage.ID, ex, runretry.IsRecovery(ex))
			serverID := ex.Snapshot().RunnerRefs["serverId"]
			if serverID == "" {
				serverID = ex.Snapshot().RunnerRefs["runner"]
			}
			if sourceStage {
				// Recovery execution normally reuses the local recovery driver,
				// whose workspace helper clones on the controller. Source stages
				// are different: the Runner is the sole owner of checkout, even
				// when the recovery snapshot contains a stale RunnerRef.
				resolvedServerID, resolved := lookup.RunnerFor(ctx, r.ProjectID)
				if resolved && strings.TrimSpace(resolvedServerID) != "" {
					serverID = strings.TrimSpace(resolvedServerID)
				}
				if strings.TrimSpace(serverID) == "" {
					log.Printf("[source-route] run=%s stage=%s recovery has no usable Runner; controller checkout disabled", r.ID, stage.ID)
					_ = rep.Log(ctx, streamStderr, "恢复运行未找到可用远程 Runner，已禁止中控源码 checkout")
					return run.ErrSourceUnavailable
				}
				log.Printf("[runner] project=%s stage=%s recovery source routed to remote server=%s", r.ProjectID, stage.ID, serverID)
				_ = rep.Log(ctx, streamStdout, fmt.Sprintf("· 恢复运行使用远程 Runner(%s)，本阶段不在中控 checkout", serverID))
				return b.runStageRemote(ctx, r, stage, rep, serverID, tgt, workspaceFor(ctx, r.ID))
			}
			if serverID == "" {
				// Recovery snapshots created before Runner binding may not contain
				// RunnerRefs. Source stages must still be remote-only: re-resolve
				// the current project Runner instead of falling back to checkout on
				// the controller.
				if sourceStage {
					serverID, ok = lookup.RunnerFor(ctx, r.ProjectID)
					if !ok || strings.TrimSpace(serverID) == "" {
						log.Printf("[source-route] run=%s stage=%s recovery has no bound Runner and project lookup failed; controller checkout disabled", r.ID, stage.ID)
						_ = rep.Log(ctx, streamStderr, "恢复运行未找到可用远程 Runner，已禁止中控源码 checkout")
						return run.ErrSourceUnavailable
					}
					log.Printf("[runner] project=%s stage=%s recovery Runner re-resolved to remote server=%s", r.ProjectID, stage.ID, serverID)
					_ = rep.Log(ctx, streamStdout, fmt.Sprintf("· 恢复运行重新选择远程 Runner(%s)，本阶段不在中控 checkout", serverID))
					return b.runStageRemote(ctx, r, stage, rep, serverID, tgt, workspaceFor(ctx, r.ID))
				}
				_ = rep.Log(ctx, streamStdout, "· 恢复运行未找到已绑定的远程 Runner，使用本地执行路径")
				return local(ctx, r, stage, rep)
			}
			copyBuilder := *b
			copyBuilder.driver = &recoveryRemoteDriver{Driver: NewRemoteDriver(tgt, serverID, "docker"), target: tgt, serverID: serverID}
			return copyBuilder.runRecoveryStage(ctx, r, stage, rep, reportSink, ex)
		}
		serverID, ok := lookup.RunnerFor(ctx, r.ProjectID)
		log.Printf("[runner-trace] run=%s stage=%s normal RunnerFor ok=%t server=%q", r.ID, stage.ID, ok, strings.TrimSpace(serverID))
		if ok && strings.TrimSpace(serverID) != "" && remoteRunnerStage(stage) {
			log.Printf("[runner] project=%s stage=%s routed to remote server=%s", r.ProjectID, stage.ID, serverID)
			_ = rep.Log(ctx, streamStdout, fmt.Sprintf("· 已选择远程 Runner(%s)，本阶段不在中控 checkout", serverID))
			remote := func(rep dagrun.StageReporter) error {
				return b.runStageRemote(ctx, r, stage, rep, serverID, tgt, workspaceFor(ctx, r.ID))
			}
			if ex, present := runretry.ExecutionFrom(ctx); present {
				return b.runRemoteStageCheckpoint(ctx, stage, rep, ex, NewRemoteDriver(tgt, serverID, "docker"), remote)
			}
			return remote(rep)
		}
		if sourceStage {
			log.Printf("[source-route] run=%s stage=%s no remote Runner; using local execution image", r.ID, stage.ID)
		}
		log.Printf("[runner] project=%s stage=%s no remote runner (ok=%t server=%q)", r.ProjectID, stage.ID, ok, strings.TrimSpace(serverID))
		_ = rep.Log(ctx, streamStdout, fmt.Sprintf("· 项目 %s 未绑定可用远程 Runner，使用中控本地执行路径", r.ProjectID))
		return local(ctx, r, stage, rep)
	}
}

func hasGitSourceJob(stage pipeline.Stage) bool {
	for _, jb := range stage.Jobs {
		if strings.TrimSpace(jb.Type) == "git_source" {
			return true
		}
	}
	return false
}

func cloneJobConfig(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+1)
	for key, value := range in {
		out[key] = value
	}
	return out
}

// remoteRunnerStage reports whether a stage contains work owned by the
// project build Runner. Deployment and notification-only stages must stay on
// their dedicated services even when the project has a Runner configured.
// Unknown jobs are included so they fail explicitly in runStageRemote rather
// than being silently treated as a successful omission.
func remoteRunnerStage(stage pipeline.Stage) bool {
	for _, jb := range stage.Jobs {
		t := strings.TrimSpace(jb.Type)
		if t == "git_source" || isScriptJob(t) || isWriteFileJob(t) || isPackageFilesJob(t) ||
			isBuildImageJob(t) || t == "push_image" ||
			(t != "notify" && !isDeployJob(t) && t != pipeline.KubernetesJobType) {
			return true
		}
	}
	return false
}

// runStageRemote 在远程 runner 上执行本阶段的 source/script/build/push job。
// deploy_ssh/deploy_frontend 仍交给 deploy.Service 使用各自配置的目标服务器。
func (b *Builder) runStageRemote(ctx context.Context, r *run.Run, stage pipeline.Stage, rep dagrun.StageReporter, serverID string, tgt remoteExec, runWS *remoteRunWorkspace) error {
	proj, settings, resolveErr := b.resolve(ctx, r)
	if resolveErr != nil {
		_ = rep.Log(ctx, streamStderr, "远程 Runner 脚本无法读取项目元数据: "+resolveErr.Error())
	}
	var sourceJob *pipeline.Job
	scriptJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	remoteHostJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	packageFilesJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	buildImageJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	pushImageJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	deployJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	notifyJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	unknownJobs := make([]pipeline.Job, 0, len(stage.Jobs))
	for _, jb := range stage.Jobs {
		if strings.TrimSpace(jb.Type) == "git_source" {
			copy := jb
			sourceJob = &copy
		} else if isPackageFilesJob(jb.Type) {
			packageFilesJobs = append(packageFilesJobs, jb)
		} else if isWriteFileJob(jb.Type) {
			remoteHostJobs = append(remoteHostJobs, jb)
		} else if isScriptJob(jb.Type) {
			scriptJobs = append(scriptJobs, jb)
		} else if isBuildImageJob(jb.Type) {
			buildImageJobs = append(buildImageJobs, jb)
		} else if strings.TrimSpace(jb.Type) == "push_image" {
			pushImageJobs = append(pushImageJobs, jb)
		} else if isDeployJob(jb.Type) {
			deployJobs = append(deployJobs, jb)
		} else if strings.TrimSpace(jb.Type) == "notify" {
			notifyJobs = append(notifyJobs, jb)
		} else if strings.TrimSpace(jb.Type) != "git_source" {
			unknownJobs = append(unknownJobs, jb)
		}
	}
	if sourceJob == nil && len(scriptJobs) == 0 && len(remoteHostJobs) == 0 && len(packageFilesJobs) == 0 && len(buildImageJobs) == 0 && len(pushImageJobs) == 0 && len(deployJobs) == 0 && len(notifyJobs) == 0 {
		for _, jb := range unknownJobs {
			_ = rep.JobRunning(ctx, jb.ID)
			_ = rep.JobReporter(jb.ID).Log(ctx, streamStderr, fmt.Sprintf("远程 Runner 不支持未知 job 类型 %q，已拒绝放行", jb.Type))
			_ = rep.JobDone(ctx, jb.ID, run.StepFailed)
		}
		if len(unknownJobs) > 0 {
			return ErrBuildFailed
		}
		markRemoteOmissions(stage, rep, false)
		for _, jb := range stage.Jobs {
			_ = rep.Log(ctx, streamStdout, fmt.Sprintf("· %s(%s)— 远程 runner 仅执行 source/script 类型;本阶段放行", jb.Name, jb.Type))
		}
		return nil
	}

	// A project Runner owns build_image/push_image execution. deploy_ssh is
	// deliberately not routed here: its configured target servers remain the
	// deployment transport, even when the stage also has a build job.
	if len(buildImageJobs) > 0 || len(pushImageJobs) > 0 || len(deployJobs) > 0 {
		proj, settings, resolveErr = b.resolve(ctx, r)
		if resolveErr != nil {
			_ = rep.Log(ctx, streamStderr, "远程阶段加载项目构建配置失败: "+resolveErr.Error())
			return ErrBuildFailed
		}
	}

	// The workspace belongs to the complete run. Source and downstream build
	// stages therefore share it; cleanup is registered by the worker lifecycle.
	remoteWS, runTarget, err := runWS.get(ctx, serverID, tgt)
	if err != nil {
		_ = rep.Log(ctx, streamStderr, "创建隔离远端工作区失败，未开始执行")
		return ErrBuildFailed
	}
	if !run.CleanupRegistryAvailable(ctx) {
		defer func() {
			if err := runWS.finish(context.WithoutCancel(ctx)); err != nil {
				_ = rep.Log(context.WithoutCancel(ctx), streamStderr, "远端工作区清理未确认，请管理员检查本次运行的临时资源。")
			}
		}()
	}
	tgt = runTarget
	log.Printf("[runner] run=%s stage=%s using run workspace=%s", r.ID, stage.ID, remoteWS)
	logRemoteWorkspaceState(ctx, rep, serverID, tgt, remoteWS, r.ID, stage.ID, "before-stage")

	if sourceJob != nil {
		if err := rep.JobRunning(ctx, sourceJob.ID); err != nil {
			return err
		}
		// checkoutRemoteSource accepts the resolved image through this private
		// transport field; pipeline image remains separate from job config.
		checkoutJob := *sourceJob
		checkoutJob.Config = cloneJobConfig(sourceJob.Config)
		if image := strings.TrimSpace(stage.Image); image != "" {
			checkoutJob.Config["image"] = image
		} else if image := strings.TrimSpace(cfgString(sourceJob.Config, "image")); image != "" {
			// Compatibility for older source definitions. New pipeline YAML should
			// place this value on the pipeline or stage.
			checkoutJob.Config["image"] = image
		}
		// A remote source job always checks out on the Runner. SourceContext is
		// an optional metadata contract, not a switch that controls checkout.
		log.Printf("[runner] project=%s stage=%s source checkout on remote server=%s", r.ProjectID, stage.ID, serverID)
		if err := b.checkoutRemoteSource(ctx, r, &checkoutJob, serverID, tgt, remoteWS, rep); err != nil {
			_ = rep.JobDone(context.WithoutCancel(ctx), sourceJob.ID, run.StepFailed)
			if errors.Is(ctx.Err(), context.Canceled) {
				return run.ErrCanceled
			}
			_ = rep.Log(ctx, streamStderr, "远程 runner 源码 checkout 失败: "+err.Error())
			return err
		}
		if err := rep.JobDone(ctx, sourceJob.ID, run.StepSuccess); err != nil {
			return err
		}
	}

	// 在远程机用容器跑 script job(远程 driver:docker run 经 SSH)。
	driver := &scriptEvidenceDriver{Driver: NewRemoteDriver(tgt, serverID, "docker"), sink: &reporterSink{rep: rep}}
	onLine := func(stream, line string) { _ = rep.Log(ctx, stream, line) }
	for _, jb := range scriptJobs {
		if canceled(ctx) {
			return run.ErrCanceled
		}
		if err := rep.JobRunning(ctx, jb.ID); err != nil {
			return err
		}
		step, verr := scriptStepFromJob(jb, settings)
		if verr != nil {
			_ = rep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed)
			_ = rep.Log(ctx, streamStderr, fmt.Sprintf("script job「%s」配置无效:%v", jb.Name, verr))
			return ErrBuildFailed
		}
		step.Env = scriptEnvironment(ctx, r, proj, settings, nil, step.Env)
		if err := b.runScriptOnDriverWithOpts(ctx, driver, onLine, step, remoteWS); err != nil {
			_ = rep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed)
			_ = rep.Log(ctx, streamStderr, fmt.Sprintf("remote script failed job=%s image=%s error=%v", jb.Name, step.Image, err))
			logRemoteWorkspaceState(ctx, rep, serverID, tgt, remoteWS, r.ID, stage.ID, "after-script-failure")
			markRemoteOmissions(stage, rep, true)
			return err
		}
		if err := rep.JobDone(ctx, jb.ID, run.StepSuccess); err != nil {
			return err
		}
		logRemoteWorkspaceState(ctx, rep, serverID, tgt, remoteWS, r.ID, stage.ID, "after-script")
	}
	for _, jb := range remoteHostJobs {
		if canceled(ctx) {
			return run.ErrCanceled
		}
		if err := rep.JobRunning(ctx, jb.ID); err != nil {
			return err
		}
		var remoteEnv []string
		if settings != nil {
			vars := scriptEnvironment(ctx, r, proj, settings, nil, nodeEnvVars(jb.Config))
			remoteEnv = b.buildEnv(ctx, vars)
		}
		if isWriteFileJob(jb.Type) {
			if err := runWriteFile(ctx, runTarget, serverID, jb, remoteWS, remoteEnv, onLine); err != nil {
				_ = rep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed)
				_ = rep.Log(ctx, streamStderr, fmt.Sprintf("remote write_file failed job=%s error=%v", jb.Name, err))
				markRemoteOmissions(stage, rep, true)
				if errors.Is(err, run.ErrCanceled) {
					return run.ErrCanceled
				}
				return ErrBuildFailed
			}
		}
		if generatedFiles := generatedDeploymentFilesForJob(jb); len(generatedFiles) > 0 {
			if err := verifyRemoteGeneratedFiles(ctx, runTarget, serverID, remoteWS, generatedFiles); err != nil {
				_ = rep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed)
				_ = rep.Log(ctx, streamStderr, "Generated deployment files are not present in the Runner workspace: "+err.Error())
				return ErrBuildFailed
			}
		}
		if err := rep.JobDone(ctx, jb.ID, run.StepSuccess); err != nil {
			return err
		}
	}

	// Docker operations use the same remote workspace and the same Runner
	// daemon as source/scripts. The controller never needs a local Docker CLI.
	images := &stageImageArtifacts{}
	imageRep := &imageStageReporter{StageReporter: rep, images: images, stage: stage}
	remoteBuilder := *b
	remoteBuilder.driver = NewRemoteDriver(tgt, serverID, "docker")
	commitTag := strings.TrimSpace(r.Trigger.Commit)
	if source, ok := run.SourceFromContext(ctx); ok && source.CommitSHA != "" {
		commitTag = source.CommitSHA
	}
	if len(commitTag) > 7 {
		commitTag = commitTag[:7]
	}
	if commitTag == "" {
		commitTag = "latest"
	}
	for _, jb := range buildImageJobs {
		if canceled(ctx) {
			return run.ErrCanceled
		}
		if err := imageRep.JobRunning(ctx, jb.ID); err != nil {
			return err
		}
		jrep := imageRep.JobReporter(jb.ID)
		err := remoteBuilder.runBuildImageJob(ctx, &reporterSink{rep: jrep}, jrep, jb, stage.Name, proj, settings, r.Trigger.ResolvedEnvironment, r.Trigger.Branch, remoteWS, commitTag, len(pushImageJobs) > 0, imageJobLocalTag(proj, r.ID, stage.ID, jb.ID, commitTag), stage.ID, pipeline.EffectiveScriptImage(stage.Image, settings))
		if err != nil {
			if finishErr := imageRep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed); finishErr != nil {
				return errors.Join(err, finishErr)
			}
			return err
		}
		if err := imageRep.JobDone(ctx, jb.ID, run.StepSuccess); err != nil {
			return err
		}
	}
	for _, jb := range pushImageJobs {
		if canceled(ctx) {
			return run.ErrCanceled
		}
		if err := imageRep.JobRunning(ctx, jb.ID); err != nil {
			return err
		}
		err := remoteBuilder.runPushImageJob(ctx, r, stage, jb, imageRep.JobReporter(jb.ID), proj, settings, images, pipeline.EffectiveScriptImage(stage.Image, settings))
		if err != nil {
			if finishErr := imageRep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed); finishErr != nil {
				return errors.Join(err, finishErr)
			}
			return err
		}
		if err := imageRep.JobDone(ctx, jb.ID, run.StepSuccess); err != nil {
			return err
		}
	}

	// package_files runs after every workspace producer (source, scripts, write_file
	// and build_image), so its include rules observe the final workspace state.
	for _, jb := range packageFilesJobs {
		if canceled(ctx) {
			return run.ErrCanceled
		}
		if err := rep.JobRunning(ctx, jb.ID); err != nil {
			return err
		}
		// Checkpoint reporters bind the evidence recorder in JobRunning; obtain
		// the job reporter afterwards so emitted artifacts are persisted to this
		// package job's Outputs.Files.
		jrep := rep.JobReporter(jb.ID)
		outputName, _ := packageFilesOutputName(jb)
		_ = jrep.Log(ctx, streamStdout, fmt.Sprintf("· %s(package_files) 开始执行：生成 %s", jb.Name, outputName))
		if err := b.packageRemoteFiles(ctx, jb, stage, jrep, runTarget, serverID, remoteWS); err != nil {
			_ = rep.JobDone(context.WithoutCancel(ctx), jb.ID, run.StepFailed)
			_ = jrep.Log(ctx, streamStderr, "package_files 打包失败: "+err.Error())
			return ErrBuildFailed
		}
		_ = jrep.Log(ctx, streamStdout, fmt.Sprintf("✓ package_files 已登记 %s 产物", outputName))
		if err := rep.JobDone(ctx, jb.ID, run.StepSuccess); err != nil {
			return err
		}
	}

	// Deployment is intentionally executed through deploy.Service on its
	// configured SSH targets, not through the build Runner.
	for _, jb := range deployJobs {
		if canceled(ctx) {
			return run.ErrCanceled
		}
		_ = rep.JobRunning(ctx, jb.ID)
		jrep := rep.JobReporter(jb.ID)
		if err := b.runDeployJobWithEnvironment(ctx, jrep, jb, r, proj, settings, nil, stage); err != nil {
			_ = rep.JobDone(ctx, jb.ID, run.StepFailed)
			return err
		}
		_ = rep.JobDone(ctx, jb.ID, run.StepSuccess)
	}
	for _, jb := range notifyJobs {
		_ = rep.JobRunning(ctx, jb.ID)
		b.runNotifyJob(ctx, rep.JobReporter(jb.ID), jb, r)
		_ = rep.JobDone(ctx, jb.ID, run.StepSuccess)
	}
	if len(unknownJobs) > 0 {
		for _, jb := range unknownJobs {
			_ = rep.JobRunning(ctx, jb.ID)
			_ = rep.JobReporter(jb.ID).Log(ctx, streamStderr, fmt.Sprintf("远程 Runner 不支持未知 job 类型 %q，已拒绝放行", jb.Type))
			_ = rep.JobDone(ctx, jb.ID, run.StepFailed)
		}
		return ErrBuildFailed
	}

	markRemoteOmissions(stage, rep, false)
	_ = rep.Log(ctx, streamStdout, fmt.Sprintf("✓ 远程 runner(%s)执行完成;测试报告/质量门禁在远程模式暂不回采(后续增量)", serverID))
	return nil
}

func configuredGeneratedDeploymentFiles(config map[string]any) []string {
	raw, ok := config["generatedDeploymentFiles"]
	if !ok {
		return nil
	}
	var files []string
	switch v := raw.(type) {
	case string:
		_ = json.Unmarshal([]byte(v), &files)
	case []string:
		files = append(files, v...)
	case []any:
		for _, item := range v {
			if name, ok := item.(string); ok {
				files = append(files, name)
			}
		}
	}
	return files
}

func generatedDeploymentFilesForJob(job pipeline.Job) []string {
	files := configuredGeneratedDeploymentFiles(job.Config)
	if isWriteFileJob(job.Type) {
		if spec, err := writeFileFromJob(job); err == nil {
			found := false
			for _, file := range files {
				if file == spec.FilePath {
					found = true
					break
				}
			}
			if !found {
				files = append(files, spec.FilePath)
			}
		}
	}
	return files
}

func verifyRemoteGeneratedFiles(ctx context.Context, tgt remoteExec, serverID, workspace string, files []string) error {
	for _, file := range files {
		result, err := tgt.Exec(ctx, serverID, []string{"sh", "-c", "printf 'pwd=%s\\n' \"$1\"; if [ -f \"$1/$2\" ]; then printf 'file=present size='; wc -c < \"$1/$2\"; else printf 'file=missing\\n'; fi", "pipewright-generated-file-check", workspace, file})
		if err != nil {
			return fmt.Errorf("%q check failed: %w", file, err)
		}
		if result == nil || result.ExitCode != 0 || !strings.Contains(result.Stdout, "file=present size=") {
			if result == nil {
				return fmt.Errorf("%q check returned no result", file)
			}
			return fmt.Errorf("%q not found (exit=%d, stdout=%q, stderr=%q)", file, result.ExitCode, strings.TrimSpace(result.Stdout), strings.TrimSpace(result.Stderr))
		}
	}
	return nil
}

// containerScriptTraceWrapper is the container-side counterpart of the remote
// host wrapper. It keeps `set -e` semantics so the first failing command stops
// the script and exits non-zero.
func containerScriptTraceWrapper(commands []string) string {
	return tracedShellScript(strings.Join(commands, "\n"), true)
}

// tracedShellScript builds a POSIX sh wrapper that prints each command before
// executing it. Safe single-line scripts emit `+ <line>` with variables still
// unexpanded, then eval the line in the same shell so state such as cd/export
// persists and output stays interleaved with its command. Scripts that cannot
// safely be evaluated line by line (multi-line blocks, heredocs, continuations)
// fall back to the shell's built-in `set -x` tracing. Only POSIX sh is used so
// Alpine/BusyBox runners and containers work.
func tracedShellScript(command string, errexit bool) string {
	normalized := strings.ReplaceAll(command, "\r\n", "\n")
	if !remoteScriptLineTraceSafe(normalized) {
		var b strings.Builder
		if errexit {
			b.WriteString("set -e\n")
		}
		b.WriteString("set -x\n")
		b.WriteString(normalized)
		if !strings.HasSuffix(normalized, "\n") {
			b.WriteByte('\n')
		}
		return b.String()
	}
	const baseDelimiter = "__PIPEWRIGHT_TRACE_EOF__"
	delimiter := baseDelimiter
	for strings.Contains(normalized, delimiter) {
		delimiter += "_"
	}
	lines := strings.Split(normalized, "\n")
	var b strings.Builder
	if errexit {
		b.WriteString("set -e\n")
	}
	b.WriteString("__pw_trace_status=0\n")
	b.WriteString("while IFS= read -r __pw_trace_cmd; do\n")
	b.WriteString("  case \"$__pw_trace_cmd\" in ''|'#'*) continue ;; esac\n")
	b.WriteString("  printf '+ %s\\n' \"$__pw_trace_cmd\"\n")
	b.WriteString("  eval \"$__pw_trace_cmd\"\n")
	b.WriteString("  __pw_trace_status=$?\n")
	b.WriteString("done <<'" + delimiter + "'\n")
	for _, line := range lines {
		b.WriteString(line)
		b.WriteByte('\n')
	}
	b.WriteString(delimiter + "\n")
	b.WriteString("exit $__pw_trace_status\n")
	return b.String()
}

func remoteScriptLineTraceSafe(command string) bool {
	lines := strings.Split(strings.ReplaceAll(command, "\r\n", "\n"), "\n")
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.Contains(line, "<<") {
			return false
		}
		for _, suffix := range []string{"\\", "&&", "||", "|", "{", "then", "do"} {
			if strings.HasSuffix(line, suffix) {
				// "echo then" is a literal argument, not a shell keyword; only
				// treat trailing keywords as structural when they are a token.
				if suffix != "then" && suffix != "do" {
					return false
				}
				fields := strings.Fields(line)
				if len(fields) > 0 && fields[len(fields)-1] == suffix {
					return false
				}
			}
		}
		if !shellLineBalanced(line) {
			return false
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		switch fields[0] {
		case "then", "do", "else", "elif", "fi", "done", "esac", "}", ")", ";;":
			return false
		case "if":
			if !containsShellToken(fields[1:], "fi") {
				return false
			}
		case "for", "while", "until":
			if !containsShellToken(fields[1:], "done") {
				return false
			}
		case "case":
			if !containsShellToken(fields[1:], "esac") {
				return false
			}
		}
	}
	return true
}

func containsShellToken(fields []string, token string) bool {
	for _, f := range fields {
		f = strings.Trim(f, ";&|()")
		if f == token {
			return true
		}
	}
	return false
}

func shellLineBalanced(line string) bool {
	var single, double, escaped bool
	depth := 0
	for _, r := range line {
		if escaped {
			escaped = false
			continue
		}
		if r == '\\' && !single {
			escaped = true
			continue
		}
		if r == '\'' && !double {
			single = !single
			continue
		}
		if r == '"' && !single {
			double = !double
			continue
		}
		if single || double {
			continue
		}
		switch r {
		case '(':
			depth++
		case ')':
			// A `)` without a matching `(` on the same line is a case-pattern
			// terminator (for example `case "$x" in PREFIX*) ...`), not an
			// unclosed subshell.
			if depth > 0 {
				depth--
			}
		}
	}
	return !single && !double && !escaped && depth == 0
}

// remoteWorkspaceDiagnosticsEnabled reports whether verbose remote workspace
// diagnostics are enabled. They run extra SSH commands and are intentionally
// opt-in so normal run logs stay concise.
func remoteWorkspaceDiagnosticsEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("PIPEWRIGHT_DEBUG"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// logRemoteWorkspaceState is intentionally read-only diagnostics. It confirms
// that checkout and the following Docker container see the same remote path.
// It is a no-op unless PIPEWRIGHT_DEBUG is enabled.
func logRemoteWorkspaceState(ctx context.Context, rep dagrun.StageReporter, serverID string, tgt remoteExec, workspace, runID, stageID, phase string) {
	if !remoteWorkspaceDiagnosticsEnabled() {
		return
	}
	cmd := []string{"sh", "-c", `set +e
printf 'PIPEWRIGHT_DIAG_USER=%s\n' "$(id -un 2>/dev/null || true)"
printf 'PIPEWRIGHT_DIAG_HOME=%s\n' "${HOME:-}"
printf 'PIPEWRIGHT_DIAG_PATH=%s\n' "$1"
if [ -d "$1" ]; then
  printf 'PIPEWRIGHT_DIAG_EXISTS=1\n'
  printf 'PIPEWRIGHT_DIAG_FILES=%s\n' "$(find "$1" -mindepth 1 -maxdepth 1 -printf '%f\n' 2>/dev/null | sort | tr '\n' ',')"
  git -C "$1" rev-parse HEAD 2>/dev/null | sed 's/^/PIPEWRIGHT_DIAG_HEAD=/'
  git -C "$1" status --short 2>/dev/null | head -20 | sed 's/^/PIPEWRIGHT_DIAG_STATUS=/'
else
  printf 'PIPEWRIGHT_DIAG_EXISTS=0\n'
fi
exit 0`, "pipewright-workspace-diagnose", workspace}
	out, err := tgt.Exec(ctx, serverID, cmd)
	if err != nil {
		_ = rep.Log(ctx, streamStderr, fmt.Sprintf("remote workspace diagnostic phase=%s run=%s stage=%s error=%v", phase, runID, stageID, err))
		return
	}
	if out == nil {
		_ = rep.Log(ctx, streamStderr, fmt.Sprintf("remote workspace diagnostic phase=%s run=%s stage=%s returned no result", phase, runID, stageID))
		return
	}
	for _, line := range strings.Split(strings.TrimSpace(out.Stdout), "\n") {
		if line != "" {
			_ = rep.Log(ctx, streamStdout, fmt.Sprintf("remote workspace diagnostic phase=%s: %s", phase, line))
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(out.Stderr), "\n") {
		if line != "" {
			_ = rep.Log(ctx, streamStderr, fmt.Sprintf("remote workspace diagnostic phase=%s stderr: %s", phase, line))
		}
	}
	_ = rep.Log(ctx, streamStdout, fmt.Sprintf("remote workspace diagnostic phase=%s exit=%d", phase, out.ExitCode))
}

// checkoutRemoteSource runs git inside the configured source image. The token
// is sent over SSH stdin and read only by the short-lived source container; it
// is never placed in argv or the remote runner's command log.
func (b *Builder) checkoutRemoteSource(ctx context.Context, r *run.Run, job *pipeline.Job, serverID string, tgt remoteExec, workspace string, rep dagrun.StageReporter) error {
	proj, _, err := b.resolve(ctx, r)
	if err != nil {
		return ErrBuildFailed
	}
	auth, release, err := vault.AcquireGitAuth(ctx, b.vault, proj.CredentialID)
	if err != nil {
		return ErrBuildFailed
	}
	defer release()
	repoSSH := gitauth.IsSSH(proj.RepoURL)
	log.Printf("[runner] remote git auth run=%s server=%s repoSSH=%t credentialType=%s usernameSet=%t secretSet=%t", r.ID, serverID, repoSSH, auth.Type, strings.TrimSpace(auth.Username) != "", strings.TrimSpace(auth.Token) != "")
	image := cfgString(job.Config, "image")
	ref := strings.TrimSpace(r.Trigger.Branch)
	if ref == "" {
		ref = proj.DefaultBranch
	}
	checkoutRef := strings.TrimSpace(r.Trigger.Commit)
	if source, active := run.SourceFromContext(ctx); active && strings.TrimSpace(source.CommitSHA) != "" {
		checkoutRef = strings.TrimSpace(source.CommitSHA)
	}
	if checkoutRef == "" {
		checkoutRef = ref
	}
	containerKnownHostsRemote := ""
	script := `set -eu
if [ "${PIPEWRIGHT_GIT_SSH:-0}" = "1" ]; then
  keyfile="$(mktemp)"
  trap 'rm -f "$keyfile"' EXIT
  # SSH private keys are multiline; read the complete stdin stream rather
  # than using read, which would truncate the key at the first newline.
  cat >"$keyfile"
  chmod 600 "$keyfile"
	  export GIT_SSH_COMMAND="ssh -i $keyfile -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=${PIPEWRIGHT_GIT_KNOWN_HOSTS:-$3/.pipewright-known_hosts}"
else
  token=
  read -r token || true
  export GIT_TOKEN="$token"
fi
rm -rf -- "$3/.git" "$3"/*
git -C "$3" init -q
git -C "$3" remote add origin "$1"
	git -C "$3" -c credential.helper='!f() { printf "username=%s\npassword=%s\n" "$GIT_USERNAME" "$GIT_TOKEN"; }; f' fetch --depth=1 --no-tags origin "$2"
	git -C "$3" checkout --detach FETCH_HEAD
printf 'PIPEWRIGHT_COMMIT=%s\n' "$(git -C "$3" rev-parse HEAD)"
printf 'PIPEWRIGHT_TITLE=%s\n' "$(git -C "$3" log -1 --format=%s)"
printf 'PIPEWRIGHT_AUTHOR=%s\n' "$(git -C "$3" log -1 --format=%an)"
`
	if repoSSH {
		knownHostsPath := strings.TrimSpace(os.Getenv("SSH_KNOWN_HOSTS"))
		if knownHostsPath == "" {
			return errors.New("build: SSH_KNOWN_HOSTS is required for remote Git checkout")
		}
		knownHosts, readErr := os.ReadFile(knownHostsPath)
		if readErr != nil || len(bytes.TrimSpace(knownHosts)) == 0 {
			if readErr != nil {
				return fmt.Errorf("build: read SSH_KNOWN_HOSTS: %w", readErr)
			}
			return errors.New("build: SSH_KNOWN_HOSTS is empty")
		}
		// Reuse the controller's verified host-key file instead of accepting a
		// key discovered from the remote network at checkout time. Host checkout
		// uses the normal root SSH location; source containers use the workspace
		// copy because /root is not mounted into them.
		knownHostsRemote := "/root/.ssh/known_hosts"
		knownHostsTemp := "/root/.ssh/.known_hosts.pipewright-" + uuid.NewString()
		if out, execErr := tgt.Exec(ctx, serverID, []string{"mkdir", "-p", "/root/.ssh"}); execErr != nil || out == nil || out.ExitCode != 0 {
			return remoteCommandError("prepare remote Git SSH directory", out, execErr)
		}
		if err := uploadRemoteFile(ctx, tgt, serverID, knownHosts, knownHostsTemp); err != nil {
			return fmt.Errorf("build: upload Git known_hosts to remote runner: %w", err)
		}
		if out, execErr := tgt.Exec(ctx, serverID, []string{"chmod", "600", "--", knownHostsTemp}); execErr != nil || out == nil || out.ExitCode != 0 {
			return remoteCommandError("prepare remote Git known_hosts", out, execErr)
		}
		if out, execErr := tgt.Exec(ctx, serverID, []string{"mv", "-f", "--", knownHostsTemp, knownHostsRemote}); execErr != nil || out == nil || out.ExitCode != 0 {
			return remoteCommandError("activate remote Git known_hosts", out, execErr)
		}
		containerKnownHostsRemote = path.Join(workspace, ".pipewright-known_hosts")
		if err := uploadRemoteFile(ctx, tgt, serverID, knownHosts, containerKnownHostsRemote); err != nil {
			return fmt.Errorf("build: upload container Git known_hosts to remote runner: %w", err)
		}
		if out, execErr := tgt.Exec(ctx, serverID, []string{"chmod", "600", "--", containerKnownHostsRemote}); execErr != nil || out == nil || out.ExitCode != 0 {
			return remoteCommandError("prepare container Git known_hosts", out, execErr)
		}
	}
	var cmd []string
	if image == "" {
		// The default keeps checkout on the runner host, avoiding an extra
		// container and allowing the runner's local Git mirror/cache to help.
		sshPrefix := ""
		if repoSSH {
			sshPrefix = "PIPEWRIGHT_GIT_SSH=1\nexport PIPEWRIGHT_GIT_SSH\nPIPEWRIGHT_GIT_KNOWN_HOSTS=/root/.ssh/known_hosts\nexport PIPEWRIGHT_GIT_KNOWN_HOSTS\n"
		}
		cmd = []string{"sh", "-c", sshPrefix + `GIT_USERNAME="$4"
export GIT_USERNAME
` + script, "source", proj.RepoURL, checkoutRef, workspace, auth.Username}
		_ = rep.Log(ctx, streamStdout, "→ 远程 runner:在主机上 checkout 源码…")
	} else {
		// An explicitly configured image opts into isolated source checkout.
		containerScript := strings.ReplaceAll(script, `"$3`, `"/src`)
		containerScript = strings.ReplaceAll(containerScript, `"$3"`, `"/src"`)
		if repoSSH {
			containerScript = "PIPEWRIGHT_GIT_SSH=1\nexport PIPEWRIGHT_GIT_SSH\n" + containerScript
		}
		cmd = []string{"docker", "run", "--rm", "-i", "-v", workspace + ":/src", "-v", containerKnownHostsRemote + ":/root/.ssh/known_hosts:ro", "-e", "PIPEWRIGHT_GIT_KNOWN_HOSTS=/root/.ssh/known_hosts", "-e", "GIT_USERNAME=" + auth.Username, "-e", "GIT_TOKEN", image, "sh", "-c", containerScript, "source", proj.RepoURL, checkoutRef, "/src"}
		_ = rep.Log(ctx, streamStdout, "→ 远程 runner:在 source 容器内 checkout 源码…")
	}
	var out *target.ExecResult
	if auth.Token == "" {
		if stream, ok := tgt.(interface {
			ExecStream(context.Context, string, []string) (io.ReadCloser, error)
		}); ok {
			_ = rep.Log(ctx, streamStdout, "remote git: streaming checkout output")
			rc, streamErr := stream.ExecStream(ctx, serverID, cmd)
			if streamErr != nil {
				err = streamErr
			} else {
				defer rc.Close()
				var output strings.Builder
				scanner := bufio.NewScanner(rc)
				for scanner.Scan() {
					line := scanner.Text()
					output.WriteString(line)
					output.WriteByte('\n')
					_ = rep.Log(ctx, streamStdout, "remote git: "+line)
				}
				out = &target.ExecResult{Stdout: output.String(), ExitCode: 0}
				err = scanner.Err()
			}
		} else {
			out, err = tgt.Exec(ctx, serverID, cmd)
		}
	} else if stdin, ok := tgt.(interface {
		ExecWithStdin(context.Context, string, []string, io.Reader) (*target.ExecResult, error)
	}); ok {
		out, err = stdin.ExecWithStdin(ctx, serverID, cmd, strings.NewReader(auth.Token+"\n"))
	} else {
		return errors.New("build: remote target does not support secure source checkout stdin")
	}
	if out != nil {
		logRemoteGitOutput(ctx, rep, "stdout", out.Stdout)
		logRemoteGitOutput(ctx, rep, "stderr", out.Stderr)
	}
	if err != nil || out == nil || out.ExitCode != 0 {
		if err != nil {
			_ = rep.Log(ctx, streamStderr, "remote git checkout execution failed: "+err.Error())
		}
		if out != nil {
			_ = rep.Log(ctx, streamStderr, fmt.Sprintf("remote git checkout exit code: %d", out.ExitCode))
		}
		return ErrBuildFailed
	}
	values := map[string]string{}
	for _, line := range strings.Split(out.Stdout, "\n") {
		if i := strings.IndexByte(line, '='); i > 0 {
			values[line[:i]] = line[i+1:]
		}
	}
	resolved := &CloneResolved{CommitFull: values["PIPEWRIGHT_COMMIT"], CommitTitle: values["PIPEWRIGHT_TITLE"], CommitAuthor: values["PIPEWRIGHT_AUTHOR"], MetadataReady: true}
	if len(resolved.CommitFull) != 40 {
		return run.ErrSourceUnavailable
	}
	if b.recordCommit != nil {
		b.recordCommit(ctx, r.ID, resolved.CommitFull)
	}
	return bindCheckoutSource(ctx, ref, proj.RepoURL, resolved)
}

func logRemoteGitOutput(ctx context.Context, rep dagrun.StageReporter, stream, output string) {
	for _, line := range strings.Split(strings.TrimSuffix(output, "\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		prefix := "remote git: "
		if stream == streamStderr {
			prefix = "remote git stderr: "
		}
		_ = rep.Log(ctx, stream, prefix+line)
	}
}

func markRemoteOmissions(stage pipeline.Stage, rep dagrun.StageReporter, failed bool) {
	for _, post := range stage.Post {
		if pipeline.PostConditionMatches(post.Condition, failed) {
			run.RecordExecution(rep, run.ExecutionStub)
		}
	}
	if len(stage.Services) > 0 || reportSpecFromStage(stage) != nil {
		run.RecordExecution(rep, run.ExecutionStub)
	}
}

// runScriptOnDriver 用给定 driver(本地或远程)跑一条 script 步骤;remoteWS 为容器挂载的工作区(远程机上的路径)。
// 与 runScriptStep 同语义(env 注入、workdir、多行 set -e 脚本、array 不拼 host shell),只是 driver 可注入。
func (b *Builder) runScriptOnDriver(ctx context.Context, driver Driver, onLine func(stream, line string), step pipeline.PipelineStep, remoteWS string) error {
	if err := tenancy.VerifyExecution(ctx); err != nil {
		return err
	}
	plain, secretEnv := b.buildArgs(ctx, step.Env)
	env := append(plain, secretEnv...)

	workdir := scriptWorkspaceMount
	if sub := strings.TrimSpace(step.WorkDir); sub != "" {
		workdir = joinContainerPath(scriptWorkspaceMount, sub)
	}
	script := containerScriptTraceWrapper(step.Commands)
	cmd := []string{"sh", "-c", script}

	// 资源规格透传给远程 docker run(--cpus/--memory);远程 docker 不支持时由其自身报错(诚实边界)。
	// 远程模式本期不套 timeout/retry(留后续增量)。
	opts, err := scriptRunOptions(ctx)
	if err != nil {
		return err
	}
	// 所有脚本都在容器内执行:镜像由调用方解析(显式镜像 → 项目默认镜像 → 平台默认镜像)。
	image := pipeline.EffectiveScriptImage(step.Image, nil)
	code, err := driver.RunToolchain(ctx, image, remoteWS, workdir, env, cmd, step.Resource, opts, onLine)
	if err != nil {
		canceled := errors.Is(ctx.Err(), context.Canceled)
		if errors.Is(err, errToolchainCleanup) {
			if canceled {
				return errors.Join(run.ErrCanceled, errToolchainCleanup)
			}
			return errors.Join(ErrBuildFailed, errToolchainCleanup)
		}
		if canceled {
			return run.ErrCanceled
		}
		return ErrBuildFailed
	}
	if code != 0 {
		return ErrBuildFailed
	}
	return nil
}

func (b *Builder) runScriptOnDriverWithOpts(ctx context.Context, driver Driver, onLine func(stream, line string), step pipeline.PipelineStep, remoteWS string) error {
	attempts := step.Retries + 1
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if ctx.Err() != nil {
			return run.ErrCanceled
		}
		attemptCtx := ctx
		cancel := func() {}
		if step.TimeoutSeconds > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, time.Duration(step.TimeoutSeconds)*time.Second)
		}
		err := b.runScriptOnDriver(attemptCtx, driver, onLine, step, remoteWS)
		timedOut := step.TimeoutSeconds > 0 && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancel()
		if ctx.Err() != nil {
			return run.ErrCanceled
		}
		if err == nil {
			return nil
		}
		if timedOut && onLine != nil {
			onLine(streamStderr, fmt.Sprintf("步骤「%s」执行超时(>%ds),已终止本次尝试", step.Name, step.TimeoutSeconds))
		}
		lastErr = err
	}
	return lastErr
}

// uploadWorkspace 把本地工作区打成 tar.gz(流式)经 target.Upload 传到远程 remoteTar。
func uploadWorkspace(ctx context.Context, tgt remoteExec, serverID, workspace, remoteTar string) error {
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(tarGzDir(workspace, pw)) }()
	err := tgt.Upload(ctx, serverID, pr, remoteTar)
	_ = pr.Close()
	return err
}

// sanitizeRemoteSeg 把 id 净化为安全的远程路径段(仅字母数字 . _ -;其余替 _;空 → x)。
func sanitizeRemoteSeg(s string) string {
	s = strings.TrimSpace(s)
	var b bytes.Buffer
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "x"
	}
	return b.String()
}
