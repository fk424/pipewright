package build

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"strings"

	"github.com/huangchengsir/pipewright/internal/dagrun"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/target"
)

const maxDeploymentFiles = 1 << 20

var fullCommitSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

func deploymentFilePaths(config map[string]any) ([]string, error) {
	raw, ok := config["deploymentFiles"]
	if !ok {
		return nil, nil
	}
	var files []string
	switch v := raw.(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &files); err != nil {
			return nil, errors.New("deploymentFiles must be a JSON array of paths")
		}
	case []any:
		for _, item := range v {
			name, ok := item.(string)
			if !ok {
				return nil, errors.New("deploymentFiles must contain paths")
			}
			files = append(files, name)
		}
	case []string:
		files = append(files, v...)
	default:
		return nil, errors.New("deploymentFiles must be an array of paths")
	}
	if len(files) == 0 || len(files) > 16 {
		return nil, errors.New("deploymentFiles must contain 1 to 16 paths")
	}
	seen := map[string]bool{}
	for _, name := range files {
		if !deploymentFilePathValid(name) {
			if invalidDeploymentFilePathSegment(name) {
				return nil, errors.New("invalid deployment file path segment")
			}
			return nil, errors.New("invalid or duplicate deployment file path")
		}
		if seen[name] {
			return nil, errors.New("invalid or duplicate deployment file path")
		}
		seen[name] = true
	}
	return files, nil
}

func deploymentFilePathValid(name string) bool {
	if len(name) > 256 || name == "" || name != path.Clean(name) || path.IsAbs(name) || name == ".." || strings.HasPrefix(name, "../") || strings.HasPrefix(name, "-") || strings.ContainsAny(name, ":\\\x00\r\n") {
		return false
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == ".git" || segment == ".." || segment == "." || segment == "" {
			return false
		}
	}
	return true
}

func invalidDeploymentFilePathSegment(name string) bool {
	if len(name) > 256 || name == "" || name != path.Clean(name) || path.IsAbs(name) || name == ".." || strings.HasPrefix(name, "../") || strings.HasPrefix(name, "-") || strings.ContainsAny(name, ":\\\x00\r\n") {
		return false
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == ".git" || segment == ".." || segment == "." || segment == "" {
			return true
		}
	}
	return false
}

func deploymentFilePathNames(config map[string]any, environment string) ([]struct{ source, target string }, error) {
	files, err := deploymentFilePaths(config)
	if err != nil {
		return nil, err
	}
	result := make([]struct{ source, target string }, 0, len(files))
	for _, name := range files {
		result = append(result, struct{ source, target string }{source: name, target: name})
	}
	return result, nil
}

// collectRemoteDeploymentFiles reads only configured files from the pinned Git
// commit. No image bytes or whole checkout are transferred to the controller.
func (b *Builder) collectRemoteDeploymentFiles(ctx context.Context, r *run.Run, job pipeline.Job, stage pipeline.Stage, rep dagrun.StageReporter, tgt remoteExec, serverID, workspace, environment string) error {
	files, err := deploymentFilePathNames(job.Config, environment)
	if err != nil {
		return fmt.Errorf("deployment files: %w", err)
	}
	if len(files) == 0 {
		return errors.New("deployment files not configured")
	}
	if b.artStore == nil {
		return errors.New("artifact store unavailable")
	}
	streamer, ok := tgt.(target.ExitStreamingExecer)
	if !ok {
		return errors.New("Runner does not support exit-aware streaming")
	}
	sha := r.ResolvedCommitSHA
	if source, ok := run.SourceFromContext(ctx); ok && source.CommitSHA != "" {
		if sha != "" && sha != source.CommitSHA {
			return errors.New("source commit mismatch")
		}
		sha = source.CommitSHA
	}
	if !fullCommitSHA.MatchString(sha) || r.ResolvedCommitConflict {
		return errors.New("verified source commit unavailable")
	}
	// Verify that the Runner workspace still points at the checkout selected for
	// this run before reading paths from its immutable commit tree.
	head, err := tgt.Exec(ctx, serverID, []string{"git", "-C", workspace, "rev-parse", "HEAD"})
	if err != nil || head == nil || head.ExitCode != 0 || strings.TrimSpace(head.Stdout) != sha {
		return errors.New("Runner checkout does not match the verified source commit")
	}
	var archive bytes.Buffer
	zw := gzip.NewWriter(&archive)
	tw := tar.NewWriter(zw)
	total := 0
	generatedFiles := generatedDeploymentFilesForJob(job)
	for _, file := range files {
		// A host script or write_file may generate a file in the pinned
		// workspace. Such files are opt-in through deploymentFiles and are read
		// from the workspace, rather than from Git, so they can be packaged
		// alongside Compose files.
		generated := false
		for _, name := range generatedFiles {
			if name == file.source {
				generated = true
				break
			}
		}
		var data []byte
		if generated {
			streamer, ok := tgt.(target.ExitStreamingExecer)
			if !ok {
				return errors.New("Runner does not support exit-aware streaming")
			}
			rc, err := streamer.ExecStreamWithExit(ctx, serverID, []string{"cat", "--", path.Join(workspace, file.source)})
			if err != nil {
				return fmt.Errorf("generated deployment file %q unavailable: %w", file.source, err)
			}
			readErr := error(nil)
			data, readErr = io.ReadAll(io.LimitReader(rc, maxDeploymentFiles+1))
			code, waitErr := rc.Wait()
			_ = rc.Close()
			if readErr != nil || waitErr != nil || code != 0 || len(data) == 0 || len(data) > maxDeploymentFiles {
				return fmt.Errorf("generated deployment file %q missing, too large or unreadable (exit=%d read=%v wait=%v bytes=%d)", file.source, code, readErr, waitErr, len(data))
			}
		} else {
			kind, err := tgt.Exec(ctx, serverID, []string{"git", "-C", workspace, "ls-tree", sha, "--", file.source})
			lines := []string(nil)
			if kind != nil {
				lines = strings.Split(strings.TrimSpace(kind.Stdout), "\n")
			}
			if err != nil || kind == nil || kind.ExitCode != 0 || len(lines) != 1 ||
				!(strings.HasPrefix(lines[0], "100644 blob ") || strings.HasPrefix(lines[0], "100755 blob ")) ||
				!strings.HasSuffix(lines[0], "\t"+file.source) {
				return fmt.Errorf("Runner file %q is not a regular committed file", file.source)
			}
			rc, err := streamer.ExecStreamWithExit(ctx, serverID, []string{"git", "-C", workspace, "show", sha + ":" + file.source})
			if err != nil {
				return fmt.Errorf("Runner file %q unavailable: %w", file.source, err)
			}
			var readErr error
			data, readErr = io.ReadAll(io.LimitReader(rc, maxDeploymentFiles+1))
			code, waitErr := rc.Wait()
			_ = rc.Close()
			if readErr != nil || waitErr != nil || code != 0 || len(data) == 0 || len(data) > maxDeploymentFiles {
				return fmt.Errorf("Runner file %q missing, too large or unreadable", file.source)
			}
		}
		// Only this non-secret tag placeholder is expanded; all other bytes stay
		// identical to the selected commit. Compose's ${IMAGE_TAG} is untouched.
		data = bytes.ReplaceAll(data, []byte("${PIPEWRIGHT_COMMIT_SHORT}"), []byte(sha[:7]))
		total += len(data)
		if total > maxDeploymentFiles {
			return errors.New("deployment files exceed size limit")
		}
		if err := tw.WriteHeader(&tar.Header{Name: file.target, Mode: 0o600, Size: int64(len(data))}); err != nil {
			return err
		}
		if _, err := tw.Write(data); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	key, size, err := b.artStore.Put(&archive)
	if err != nil {
		return err
	}
	return rep.EmitArtifact(ctx, run.Artifact{Type: run.ArtifactDist, Name: "deployment-files", Reference: key, SizeBytes: size, Metadata: map[string]any{
		"stored": true, "format": "tar.gz", "workspacePath": "deployment-files", "sourceCommit": sha,
		"sourceStage": stage.Name, "sourceStageId": stage.ID, "sourceJob": job.Name, "sourceJobId": job.ID, "declarationIndex": 0,
	}})
}
