package build

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/dagrun"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/project"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/runretry"
	"github.com/huangchengsir/pipewright/internal/target"
)

// fakeRemoteTarget 记录远程 Exec 命令 + Upload 内容(校验派发 + 密钥安全)。
type fakeRemoteTarget struct {
	serverIDs map[string]bool
	cmds      [][]string
	uploaded  []byte
	envFiles  map[string]string
}

func (f *fakeRemoteTarget) ExecWithStdin(ctx context.Context, serverID string, cmd []string, input io.Reader) (*target.ExecResult, error) {
	if f.serverIDs == nil {
		f.serverIDs = map[string]bool{}
	}
	f.serverIDs[serverID] = true
	f.cmds = append(f.cmds, cmd)
	if len(cmd) > 4 && cmd[0] == "sh" && cmd[3] == "pipewright-env" && input != nil {
		data, err := io.ReadAll(input)
		if err != nil {
			return nil, err
		}
		if f.envFiles == nil {
			f.envFiles = map[string]string{}
		}
		f.envFiles[cmd[4]] = string(data)
	}
	return &target.ExecResult{Stdout: "PIPEWRIGHT_COMMIT=" + checkoutTestSHA + "\nPIPEWRIGHT_TITLE=fixture title\nPIPEWRIGHT_AUTHOR=fixture author\n", ExitCode: 0}, nil
}

func remoteDockerRunEnvFile(t *testing.T, target *fakeRemoteTarget, runCmd []string) string {
	t.Helper()
	for i := 0; i+1 < len(runCmd); i++ {
		if runCmd[i] == "--env-file" {
			path := runCmd[i+1]
			content, ok := target.envFiles[path]
			if !ok {
				t.Fatalf("remote env file %q was not uploaded: %v", path, target.cmds)
			}
			return content
		}
	}
	t.Fatalf("docker run missing --env-file: %v", runCmd)
	return ""
}

func (f *fakeRemoteTarget) Exec(_ context.Context, serverID string, cmd []string) (*target.ExecResult, error) {
	if f.serverIDs == nil {
		f.serverIDs = map[string]bool{}
	}
	f.serverIDs[serverID] = true
	f.cmds = append(f.cmds, cmd)
	return &target.ExecResult{ExitCode: 0}, nil
}

func (f *fakeRemoteTarget) Upload(_ context.Context, serverID string, content io.Reader, _ string) error {
	if f.serverIDs == nil {
		f.serverIDs = map[string]bool{}
	}
	f.serverIDs[serverID] = true
	b, _ := io.ReadAll(content)
	f.uploaded = append(f.uploaded, b...)
	return nil
}

type fakeRunnerLookup struct {
	serverID string
}

func (l fakeRunnerLookup) RunnerFor(_ context.Context, _ string) (string, bool) {
	return l.serverID, l.serverID != ""
}

// 带 git token 的测试 Builder(校验 token 绝不上远程)。
func newRemoteTestBuilder(drv Driver) *Builder {
	return &Builder{
		projects: fakeProjects{proj: &project.Project{ID: "p1", RepoURL: "https://example.com/r.git", CredentialID: "cred"}},
		settings: fakeSettings{settings: &pipeline.Settings{}},
		vault:    fakeVault{secrets: map[string]string{"cred": gitTokenSecret}},
		driver:   drv,
		cloner:   &markerCloner{file: "README.md", content: "hi"},
	}
}

const gitTokenSecret = "SUPERSECRET-GIT-TOKEN-xyz"

func TestStageExecutorDispatchesToRemote(t *testing.T) {
	local := &recordingDriver{}
	b := newRemoteTestBuilder(local)
	tgt := &fakeRemoteTarget{}
	exec := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "srv-1"}, tgt)

	rep := &fakeReporter{}
	r := &run.Run{ID: "run-1", ProjectID: "p1", Trigger: run.Trigger{Branch: "main"}}
	stage := scriptStage(scriptJob("build", "node:20", "npm ci"))
	if err := exec(context.Background(), r, stage, rep); err != nil {
		t.Fatalf("remote exec: %v", err)
	}

	// 命令应打到远程 runner(srv-1),且本地 driver 绝不被调(构建下沉了)。
	if !tgt.serverIDs["srv-1"] {
		t.Fatalf("应派发到 srv-1;serverIDs=%v", tgt.serverIDs)
	}
	if local.callCount != 0 {
		t.Fatalf("远程派发时本地 driver 不应被调,实际 %d 次", local.callCount)
	}
	// Remote execution must not upload a controller checkout; it only runs the
	// build container because this test has no source stage.
	if len(tgt.uploaded) != 0 {
		t.Fatal("远程构建不应上传控制端工作区")
	}
	var sawDockerRun bool
	for _, c := range tgt.cmds {
		if len(c) >= 2 && c[0] == "docker" && c[1] == "run" {
			sawDockerRun = true
			if !contains(c, "--entrypoint=") {
				t.Fatal("remote script inherited image ENTRYPOINT", c)
			}
		}
	}
	if !sawDockerRun {
		t.Fatalf("远程应 docker run;run=%v cmds=%v", sawDockerRun, tgt.cmds)
	}

	// 安全铁律:git token 绝不出现在任何远程命令 / 上传内容里(token 全程只在控制机)。
	for _, c := range tgt.cmds {
		if strings.Contains(strings.Join(c, " "), gitTokenSecret) {
			t.Fatalf("git token 泄漏进远程命令!%v", c)
		}
	}
	if bytes.Contains(tgt.uploaded, []byte(gitTokenSecret)) {
		t.Fatal("git token 泄漏进上传内容!")
	}
}

type remoteDockerStream struct{ io.ReadCloser }

func (*remoteDockerStream) Wait() (int, error) { return 0, nil }

type remoteDockerTarget struct{ fakeRemoteTarget }

type checkpointDockerTarget struct{ remoteDockerTarget }

func (f *checkpointDockerTarget) Exec(ctx context.Context, serverID string, cmd []string) (*target.ExecResult, error) {
	res, err := f.remoteDockerTarget.Exec(ctx, serverID, cmd)
	if len(cmd) > 1 && cmd[0] == "docker" {
		switch cmd[1] {
		case "info":
			res.Stdout = "fixture-daemon"
		case "image":
			if len(cmd) > 2 && cmd[2] == "inspect" {
				res.Stdout = `{"Id":"sha256:` + strings.Repeat("a", 64) + `","Config":{},"RepoDigests":["registry.invalid/app@sha256:` + strings.Repeat("b", 64) + `"]}`
			}
		}
	}
	return res, err
}

func (f *remoteDockerTarget) ExecStreamWithExit(_ context.Context, serverID string, cmd []string) (target.ExitStream, error) {
	f.serverIDs[serverID] = true
	f.cmds = append(f.cmds, cmd)
	return &remoteDockerStream{ReadCloser: io.NopCloser(strings.NewReader("docker output line\n"))}, nil
}

func (f *remoteDockerTarget) Exec(ctx context.Context, serverID string, cmd []string) (*target.ExecResult, error) {
	res, err := f.fakeRemoteTarget.Exec(ctx, serverID, cmd)
	if len(cmd) > 1 && cmd[1] == "inspect" {
		res.Stdout = `{"Id":"sha256:` + strings.Repeat("a", 64) + `","RepoDigests":["registry.invalid/app@sha256:` + strings.Repeat("b", 64) + `"]}`
	}
	return res, err
}

func TestRemoteBuildPushAndDeployRouting(t *testing.T) {
	b := newRemoteTestBuilder(&recordingDriver{})
	b.projects = fakeProjects{proj: &project.Project{ID: "p1", Name: "app"}}
	b.settings = fakeSettings{settings: &pipeline.Settings{}}
	tgt := &remoteDockerTarget{fakeRemoteTarget: fakeRemoteTarget{serverIDs: map[string]bool{}}}
	ctx := context.Background()
	r := &run.Run{ID: "run-remote", ProjectID: "p1", Trigger: run.Trigger{Commit: "deadbeef"}}
	exec := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "build-runner"}, tgt)
	build := pipeline.Stage{ID: "build", Name: "Build", Jobs: []pipeline.Job{{ID: "image", Name: "Image", Type: "build_image"}}}
	buildReport := newPushReport()
	if err := exec(ctx, r, build, buildReport); err != nil {
		t.Fatal(err)
	}
	if buildReport.done["image"] != run.StepSuccess || buildReport.evidence["image"] != run.ExecutionReal {
		t.Fatalf("build result: done=%v evidence=%v", buildReport.done, buildReport.evidence)
	}
	if !strings.Contains(strings.Join(buildReport.logs, "\n"), "image: docker output line") {
		t.Fatalf("build stdout not on image job: %v", buildReport.logs)
	}
	b.artifactLister = func(context.Context, string) ([]run.Artifact, error) { return buildReport.arts, nil }
	push := pipeline.Stage{ID: "push", Name: "Push", Needs: []string{"build"}, Jobs: []pipeline.Job{{ID: "push-job", Name: "Push", Type: "push_image", Config: map[string]any{"registry": "registry.invalid", "imageName": "app", "tag": "latest"}}}}
	pushReport := newPushReport()
	if err := exec(ctx, r, push, pushReport); err != nil {
		t.Fatal(err)
	}
	if pushReport.done["push-job"] != run.StepSuccess || pushReport.evidence["push-job"] != run.ExecutionReal {
		t.Fatalf("push result: done=%v evidence=%v", pushReport.done, pushReport.evidence)
	}
	if !strings.Contains(strings.Join(pushReport.logs, "\n"), "push-job: docker output line") {
		t.Fatalf("push stdout not on push job: %v", pushReport.logs)
	}
	var dockerOps []string
	for _, cmd := range tgt.cmds {
		if len(cmd) > 1 && cmd[0] == "docker" {
			dockerOps = append(dockerOps, cmd[1])
		} else if len(cmd) > 3 && cmd[0] == "env" && cmd[2] == "docker" {
			dockerOps = append(dockerOps, cmd[3])
		}
	}
	if !reflect.DeepEqual(dockerOps, []string{"build", "inspect", "tag", "push", "inspect"}) {
		t.Fatalf("unexpected remote docker operations: %v", dockerOps)
	}
	dep := &stubStageDeployer{}
	b.deployer = dep
	before := len(tgt.cmds)
	deployStage := pipeline.Stage{ID: "deploy", Jobs: []pipeline.Job{{ID: "deploy-job", Type: "deploy_ssh", Config: map[string]any{"serverId": "deploy-target", "artifactType": "command", "restartCommand": "true"}}}}
	if err := exec(ctx, r, deployStage, newPushReport()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dep.gotServers, []string{"deploy-target"}) || len(tgt.cmds) != before {
		t.Fatalf("deploy must use its target, not build runner: target=%v runner commands=%v", dep.gotServers, tgt.cmds[before:])
	}
}

func TestRemotePushCheckpointAllowsExplicitDeploySource(t *testing.T) {
	build := pipeline.Stage{ID: "build", Name: "Build", Kind: "build", Jobs: []pipeline.Job{{ID: "image", Name: "Image", Type: "build_image"}}}
	push := pipeline.Stage{ID: "push", Name: "Push", Kind: "build", Needs: []string{"build"}, Jobs: []pipeline.Job{{ID: "publish", Name: "Publish", Type: "push_image", Config: map[string]any{"registry": "registry.invalid", "imageName": "app", "tag": "latest"}}}}
	deploy := pipeline.Stage{ID: "deploy", Name: "Deploy", Kind: "deploy", Needs: []string{"push"}, Jobs: []pipeline.Job{{ID: "release", Name: "Release", Type: "deploy_ssh", Config: map[string]any{"serverId": "deploy-target", "artifactType": "image", "artifactSource": `{"stageId":"push","jobId":"publish","declarationIndex":0}`}}}}
	h := newRetryHarness(t, pipeline.Spec{Stages: []pipeline.Stage{build, push, deploy}}, func(s *runretry.Snapshot) {
		s.Settings = map[string]any{}
	})
	tgt := &checkpointDockerTarget{remoteDockerTarget{fakeRemoteTarget: fakeRemoteTarget{serverIDs: map[string]bool{}}}}
	// Deploy runs on the controller, which has no image in its Docker daemon.
	// Only the pushed registry digest may be used as its image identity.
	controller := &recordingDriver{}
	h.b.driver = controller
	dep := &stubStageDeployer{}
	h.b.deployer = dep
	var arts []run.Artifact
	h.b.artifactLister = func(context.Context, string) ([]run.Artifact, error) { return arts, nil }
	ctx, err := h.s.Prepare(context.Background(), "root")
	if err != nil {
		t.Fatal(err)
	}
	r := &run.Run{ID: "root", ProjectID: "p1", Trigger: run.Trigger{Commit: checkoutTestSHA, ResolvedEnvironment: "test"}}
	exec := NewStageExecutorWithRunner(h.b, nil, fakeRunnerLookup{serverID: "build-runner"}, tgt)
	for _, stage := range []pipeline.Stage{build, push, deploy} {
		rep := newPushReport()
		if err := exec(ctx, r, stage, rep); err != nil {
			t.Fatalf("stage %s failed: %v; logs=%v", stage.ID, err, rep.logs)
		}
		arts = append(arts, rep.arts...)
	}
	if !reflect.DeepEqual(dep.gotServers, []string{"deploy-target"}) {
		t.Fatalf("deploy never reached configured target: %v", dep.gotServers)
	}
	if controller.callCount != 0 {
		t.Fatalf("controller must not inspect Runner images: %d calls", controller.callCount)
	}
	for _, id := range []string{"image", "publish"} {
		stage := "build"
		if id == "publish" {
			stage = "push"
		}
		n := h.node(t, "root", stage, id)
		var status string
		if err := h.store.DB.QueryRow("SELECT status FROM run_retry_nodes WHERE attempt_id='root' AND node_key=?", n.Key).Scan(&status); err != nil || status != run.StepSuccess {
			t.Fatalf("%s checkpoint status=%q err=%v", id, status, err)
		}
	}
}

func TestRemoteBuildFailsWhenArtifactCannotBeStored(t *testing.T) {
	b := newRemoteTestBuilder(&recordingDriver{})
	b.projects = fakeProjects{proj: &project.Project{ID: "p1", Name: "app"}}
	tgt := &remoteDockerTarget{fakeRemoteTarget: fakeRemoteTarget{serverIDs: map[string]bool{}}}
	rep := newPushReport()
	rep.emitErr = true
	stage := pipeline.Stage{ID: "build", Jobs: []pipeline.Job{{ID: "image", Type: "build_image"}}}
	r := &run.Run{ID: "run-remote", ProjectID: "p1", Trigger: run.Trigger{Commit: "deadbeef"}}
	err := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "build-runner"}, tgt)(context.Background(), r, stage, rep)
	if err != ErrBuildFailed || rep.done["image"] != run.StepFailed {
		t.Fatalf("missing artifact reported as build success: err=%v done=%v", err, rep.done)
	}
	if !strings.Contains(strings.Join(rep.logs, "\n"), "登记产物失败") {
		t.Fatalf("missing artifact failure log: %v", rep.logs)
	}
}

func TestDeployStageUsesEnvironmentTargetWithoutBuildRunner(t *testing.T) {
	b := newRemoteTestBuilder(&recordingDriver{})
	b.settings = fakeSettings{settings: &pipeline.Settings{Environments: []pipeline.Environment{{Name: "prod", TargetServerIDs: []string{"deploy-target"}}}}}
	dep := &stubStageDeployer{}
	b.deployer = dep
	tgt := &fakeRemoteTarget{}
	stage := pipeline.Stage{ID: "deploy", Jobs: []pipeline.Job{{ID: "deploy-job", Name: "Deploy", Type: "deploy_ssh", Config: map[string]any{"artifactType": "command", "restartCommand": "true"}}}}
	r := &run.Run{ID: "run-remote", ProjectID: "p1", Trigger: run.Trigger{ResolvedEnvironment: "prod"}}
	rep := newPushReport()
	if err := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "build-runner"}, tgt)(context.Background(), r, stage, rep); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dep.gotServers, []string{"deploy-target"}) || rep.done["deploy-job"] != run.StepSuccess {
		t.Fatalf("deploy target=%v status=%v logs=%v", dep.gotServers, rep.done, rep.logs)
	}
	if len(tgt.cmds) != 0 || len(tgt.uploaded) != 0 {
		t.Fatalf("deploy must not touch build runner: commands=%v", tgt.cmds)
	}
	for _, line := range rep.logs {
		if strings.Contains(line, "未绑定可用远程 Runner") {
			t.Fatalf("misleading build runner message on deploy: %s", line)
		}
	}
}

type missingDeployCheckpoint struct{ runretry.Execution }

func (missingDeployCheckpoint) ControlNode(string, string) (runretry.NodeRef, bool) {
	return runretry.NodeRef{}, false
}

func TestDeployCheckpointInitializationFailureIsLogged(t *testing.T) {
	b := newRemoteTestBuilder(&recordingDriver{})
	rep := newPushReport()
	stage := pipeline.Stage{ID: "deploy", Jobs: []pipeline.Job{{ID: "deploy-job", Type: "deploy_ssh", Config: map[string]any{"serverId": "deploy-target", "artifactType": "image"}}}}
	r := &run.Run{ID: "run-remote", ProjectID: "p1"}
	ctx := runretry.WithExecution(context.Background(), missingDeployCheckpoint{})
	err := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "build-runner"}, &fakeRemoteTarget{})(ctx, r, stage, rep)
	if err == nil || !strings.Contains(strings.Join(rep.logs, "\n"), "检查点初始化失败") {
		t.Fatalf("early failure must have an actionable log: err=%v logs=%v", err, rep.logs)
	}
}

func TestRemoteSourceImageRunsCheckoutInContainer(t *testing.T) {
	b := newRemoteTestBuilder(&recordingDriver{})
	target := &fakeRemoteTarget{}
	exec := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "srv-source"}, target)
	ctx := run.WithSourceContext(context.Background(), run.SourceContext{})
	stage := sourceStage()
	stage.Jobs[0].Config = map[string]any{"image": "alpine/git:2.45"}
	if err := exec(ctx, &run.Run{ID: "source-image", ProjectID: "p1", Trigger: run.Trigger{Branch: "main"}}, stage, &fakeReporter{}); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range target.cmds {
		if len(cmd) > 2 && cmd[0] == "docker" && cmd[1] == "run" && strings.Contains(strings.Join(cmd, " "), "alpine/git:2.45") {
			return
		}
	}
	t.Fatalf("source image checkout did not use docker: %v", target.cmds)
}

func TestRecoveryRemoteDriverBuildIsReal(t *testing.T) {
	workspace := t.TempDir()
	dockerfile := filepath.Join(workspace, "Dockerfile")
	if err := os.WriteFile(dockerfile, []byte("FROM alpine:3.20\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	driver := &recordingDriver{}
	target := &fakeRemoteTarget{}
	remote := &recoveryRemoteDriver{
		Driver:   driver,
		target:   target,
		serverID: "srv-build",
	}
	if code, err := remote.Build(context.Background(), workspace, dockerfile, "pipewright/test:abc1234", nil, nil, nil); err != nil || code != 0 {
		t.Fatalf("remote build: code=%d err=%v", code, err)
	}
	if driver.buildCount != 1 {
		t.Fatalf("remote build must invoke Driver.Build once, got %d", driver.buildCount)
	}
	if !strings.HasPrefix(driver.buildDir, recoveryRemoteWorkspaceRoot+"/") {
		t.Fatalf("build context was not remote: %q", driver.buildDir)
	}
	if !strings.HasPrefix(driver.buildFile, driver.buildDir+"/") {
		t.Fatalf("dockerfile was not mapped into remote context: %q", driver.buildFile)
	}
	if len(target.uploaded) == 0 {
		t.Fatal("remote build must upload the build context")
	}
}

func TestRecoveryRemoteDriverResolvesRelativeDockerfile(t *testing.T) {
	workspace := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspace, "Dockerfile"), []byte("FROM alpine:3.20\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	driver := &recordingDriver{}
	remote := &recoveryRemoteDriver{
		Driver:   driver,
		target:   &fakeRemoteTarget{},
		serverID: "srv-build",
	}
	if code, err := remote.Build(context.Background(), workspace, "Dockerfile", "pipewright/test:abc1234", nil, nil, nil); err != nil || code != 0 {
		t.Fatalf("remote build: code=%d err=%v", code, err)
	}
	if driver.buildFile != filepath.Join(driver.buildDir, "Dockerfile") {
		t.Fatalf("relative Dockerfile was not resolved in remote context: dir=%q file=%q", driver.buildDir, driver.buildFile)
	}
}

type recordingStreamTarget struct {
	fakeRemoteTarget
	streamCmds [][]string
	output     []string
}

func (f *recordingStreamTarget) ExecStreamWithExit(_ context.Context, _ string, cmd []string) (target.ExitStream, error) {
	f.streamCmds = append(f.streamCmds, cmd)
	return &fakeExitStream{ReadCloser: io.NopCloser(strings.NewReader(strings.Join(f.output, "\n")))}, nil
}

func TestStageExecutorRemoteUsesProjectDefaultImageForScriptWithoutImage(t *testing.T) {
	local := &recordingDriver{}
	b := newRemoteTestBuilder(local)
	b.settings = fakeSettings{settings: &pipeline.Settings{Build: pipeline.BuildConfig{DefaultImage: "golang:1.23"}}}
	tgt := &fakeRemoteTarget{}
	exec := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: "srv-1"}, tgt)
	rep := &fakeReporter{}
	job := pipeline.Job{
		ID: "default-image", Name: "default-image", Type: "script",
		Config: map[string]any{"commands": "go version"},
	}
	if err := exec(context.Background(), &run.Run{ID: "run-1", ProjectID: "p1", Trigger: run.Trigger{Branch: "main"}}, scriptStage(job), rep); err != nil {
		t.Fatalf("remote exec: %v", err)
	}
	if local.callCount != 0 {
		t.Fatalf("remote script should not call local driver, got %d", local.callCount)
	}
	sawDockerRun := false
	for _, c := range tgt.cmds {
		if len(c) >= 2 && c[0] == "docker" && c[1] == "run" {
			sawDockerRun = true
			if !contains(c, "golang:1.23") {
				t.Fatalf("docker run missing project default image: %v", c)
			}
		}
	}
	if !sawDockerRun {
		t.Fatalf("remote script should run in a container, commands=%v", tgt.cmds)
	}
}

func TestStageExecutorLocalWhenNoRunner(t *testing.T) {
	local := &recordingDriver{}
	b := newRemoteTestBuilder(local)
	tgt := &fakeRemoteTarget{}
	// 无 runner(空)→ 走本地。
	exec := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{serverID: ""}, tgt)

	rep := &fakeReporter{}
	r := &run.Run{ID: "run-1", ProjectID: "p1", Trigger: run.Trigger{Branch: "main"}}
	if err := exec(context.Background(), r, scriptStage(scriptJob("build", "node:20", "echo hi")), rep); err != nil {
		t.Fatalf("local exec: %v", err)
	}
	if local.callCount != 1 {
		t.Fatalf("无 runner 应本地执行(driver 调 1 次),实际 %d", local.callCount)
	}
	if len(tgt.cmds) != 0 || len(tgt.uploaded) != 0 {
		t.Fatal("无 runner 不应有任何远程动作")
	}
}

// lookup/tgt 为 nil → 退化纯本地(不 panic)。
func TestStageExecutorNilRunnerIsLocal(t *testing.T) {
	local := &recordingDriver{}
	b := newRemoteTestBuilder(local)
	exec := NewStageExecutorWithRunner(b, nil, nil, nil)
	rep := &fakeReporter{}
	r := &run.Run{ID: "run-1", ProjectID: "p1", Trigger: run.Trigger{Branch: "main"}}
	if err := exec(context.Background(), r, scriptStage(scriptJob("b", "alpine", "true")), rep); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if local.callCount != 1 {
		t.Fatalf("nil runner 应纯本地,实际 driver 调 %d 次", local.callCount)
	}
}

func TestRemoteStageCheckpointCleanupControlIgnoresBusinessCancel(t *testing.T) {
	for _, tc := range []struct {
		name          string
		executeErr    error
		cleanupStatus string
		drained       int
	}{
		{name: "business-cancel", executeErr: run.ErrCanceled, cleanupStatus: run.StepSuccess, drained: 1},
		{name: "unverified-container-cleanup", executeErr: errors.Join(run.ErrCanceled, errToolchainCleanup), cleanupStatus: "outcome_unknown", drained: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := retrySpec(retryJob("work"))
			h := newRetryHarness(t, spec)
			ctx, err := h.s.Prepare(context.Background(), "root")
			if err != nil {
				t.Fatal(err)
			}
			ex, ok := runretry.ExecutionFrom(ctx)
			if !ok {
				t.Fatal("missing execution")
			}
			rep := &fakeReporter{}
			err = h.b.runRemoteStageCheckpoint(ctx, spec.Stages[0], rep, ex, h.b.driver, func(report dagrun.StageReporter) error {
				if err := report.JobRunning(ctx, "work"); err != nil {
					return err
				}
				if err := report.JobDone(context.WithoutCancel(ctx), "work", run.StepFailed); err != nil {
					return err
				}
				return tc.executeErr
			})
			if err == nil || !errors.Is(err, run.ErrCanceled) {
				t.Fatalf("stage error = %v, want canceled", err)
			}
			if got := errors.Is(err, errToolchainCleanup); got != (tc.cleanupStatus != run.StepSuccess) {
				t.Fatalf("cleanup error marker = %t, want %t", got, tc.cleanupStatus != run.StepSuccess)
			}
			cleanup, ok := ex.ControlNode("stage", "cleanup")
			if !ok {
				t.Fatal("missing cleanup control")
			}
			var status string
			var drained int
			if err := h.store.DB.QueryRow("SELECT status,resources_drained FROM run_retry_nodes WHERE attempt_id='root' AND node_key=?", cleanup.Key).Scan(&status, &drained); err != nil {
				t.Fatal(err)
			}
			if status != tc.cleanupStatus || drained != tc.drained {
				t.Fatalf("cleanup control status=%q drained=%d, want %q drained=%d", status, drained, tc.cleanupStatus, tc.drained)
			}
			ok, err = h.s.ResourcesDrained(context.Background(), "root")
			if err != nil || ok != (tc.drained == 1) {
				t.Fatalf("ResourcesDrained=%v err=%v, want %v", ok, err, tc.drained == 1)
			}
		})
	}
}
