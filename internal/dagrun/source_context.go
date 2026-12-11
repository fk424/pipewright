package dagrun

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/runretry"
)

// WithGitSourceContext enables strict source binding for eligible execution graphs.
// Other graphs retain the existing DAG executor and receive a compatibility notice.
func WithGitSourceContext() Option { return func(r *Runner) { r.gitSourceContext = true } }

const gitSourceCompatibilityPrefix = "Git context compatibility mode: "

// Eligibility uses the expanded stages and the same dependencies as scheduling,
// including frozen dependencies on recovery. It never rewrites the user graph.
func gitSourceCompatibilityReason(stages []pipeline.Stage, deps map[string][]string) string {
	var source string
	for _, st := range stages {
		if st.Kind != pipeline.KindSource {
			continue
		}
		if st.MatrixParentID != "" || len(st.Matrix) != 0 {
			return fmt.Sprintf("source stage %q is a matrix", st.ID)
		}
		if source != "" || len(st.Jobs) != 1 || st.Jobs[0].Type != "git_source" || st.AllowFailure || st.Gate || len(st.Post) != 0 || len(st.Services) != 0 || len(deps[st.ID]) != 0 {
			return fmt.Sprintf("source stage %q is not eligible: jobs=%d firstJobType=%q needs=%v gate=%t allowFailure=%t post=%d services=%d", st.ID, len(st.Jobs), firstJobType(st), deps[st.ID], st.Gate, st.AllowFailure, len(st.Post), len(st.Services))
		}
		source = st.ID
	}
	if source == "" {
		return "no source stage"
	}
	var reaches func(string, map[string]bool) bool
	reaches = func(id string, seen map[string]bool) bool {
		if id == source {
			return true
		}
		if seen[id] {
			return false
		}
		seen[id] = true
		for _, dep := range deps[id] {
			if reaches(dep, seen) {
				return true
			}
		}
		return false
	}
	for _, st := range stages {
		if !reaches(st.ID, map[string]bool{}) {
			return "a stage does not depend on the source stage"
		}
	}
	return ""
}

func firstJobType(st pipeline.Stage) string {
	if len(st.Jobs) == 0 {
		return ""
	}
	return strings.TrimSpace(st.Jobs[0].Type)
}

// Only graph ineligibility selects compatibility mode, before any stage starts.
// Once installed, source resolution/binding/checkout errors remain fatal.
func prepareGitSource(ctx context.Context, rn *run.Run, stages []pipeline.Stage, deps map[string][]string, recovering bool, repositoryCommits ...string) (context.Context, string) {
	commitInput := ""
	if len(repositoryCommits) > 0 {
		commitInput = strings.TrimSpace(repositoryCommits[0])
	}
	log.Printf("[source-route] prepareGitSource entered run=%s recovering=%t rnResolvedCommit=%s triggerBranch=%s repositoryCommit=%s repositoryCommits=%d", rn.ID, recovering, strings.TrimSpace(rn.ResolvedCommitSHA), strings.TrimSpace(rn.Trigger.Branch), commitInput, len(repositoryCommits))
	if reason := gitSourceCompatibilityReason(stages, deps); reason != "" {
		log.Printf("[source-route] prepareGitSource compatibility fallback run=%s reason=%s; remote source checkout will not be attempted", rn.ID, reason)
		return run.WithoutSourceContext(ctx), reason
	}
	initial := run.SourceContext{RefName: strings.TrimSpace(rn.Trigger.Branch)}
	// PAC preparation has already resolved and persisted the repository commit.
	// Carry that immutable evidence into execution so source stages do not
	// perform a second controller checkout just to discover the same SHA.
	initial.CommitSHA = strings.TrimSpace(rn.ResolvedCommitSHA)
	if initial.CommitSHA == "" && len(repositoryCommits) > 0 {
		initial.CommitSHA = strings.TrimSpace(repositoryCommits[0])
	}
	log.Printf("[source-route] prepareGitSource selected run=%s ref=%s commit=%s fromRunResolved=%t fromRepositoryRef=%t", rn.ID, initial.RefName, initial.CommitSHA, strings.TrimSpace(rn.ResolvedCommitSHA) != "", commitInput != "")
	if recovering {
		if ex, ok := runretry.ExecutionFrom(ctx); ok {
			snap := ex.Snapshot()
			// A recovery snapshot may predate PAC commit binding. Do not erase
			// the immutable SHA already supplied by the current PAC load.
			if strings.TrimSpace(snap.CommitSHA) != "" {
				initial.CommitSHA = strings.TrimSpace(snap.CommitSHA)
			}
			log.Printf("[source-route] prepareGitSource recovery snapshot run=%s snapshotCommit=%s finalCommit=%s", rn.ID, strings.TrimSpace(snap.CommitSHA), initial.CommitSHA)
			if initial.RefName == "" {
				branch, _ := snap.Project["defaultBranch"].(string)
				branch = strings.TrimSpace(branch)
				if branch == "" {
					// Historical captures serialized project.Project without JSON tags.
					branch, _ = snap.Project["DefaultBranch"].(string)
				}
				initial.RefName = strings.TrimSpace(branch)
			}
		}
	}
	bound := run.WithSourceContext(ctx, initial)
	if source, ok := run.SourceFromContext(bound); ok {
		log.Printf("[source-route] prepareGitSource bound run=%s ref=%s commit=%s enabled=%t", rn.ID, source.RefName, source.CommitSHA, ok)
	} else {
		log.Printf("[source-route] prepareGitSource bound run=%s enabled=false; remote source checkout will not be attempted", rn.ID)
	}
	return bound, ""
}
