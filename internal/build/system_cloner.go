package build

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"

	"github.com/huangchengsir/pipewright/internal/gitauth"
)

// systemCloner performs production checkouts with the installed Git binary.
// This keeps the controller's checkout semantics identical to the Runner's
// checkout and avoids making go-git the source-stage transport.
type systemCloner struct{}

func NewSystemCloner() repoCloner { return &systemCloner{} }

func (c *systemCloner) Clone(ctx context.Context, repoURL, username, token, branch, commit, dest string) (*CloneResolved, error) {
	log.Printf("[checkout-trace] system git start destination=%s branch=%s commit=%s ssh=%t", dest, branch, shortSHA(commit), gitauth.IsSSH(repoURL))
	if strings.TrimSpace(repoURL) == "" || !validRepoURL(repoURL) {
		return nil, ErrRepoBlocked
	}
	ctx, cancel := context.WithTimeout(ctx, cloneTimeout)
	defer cancel()
	if err := os.MkdirAll(dest, 0o700); err != nil {
		return nil, ErrCloneFailed
	}
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	cleanup := []string{}
	defer func() {
		for _, p := range cleanup {
			_ = os.Remove(p)
		}
	}()
	if gitauth.IsSSH(repoURL) && token != "" {
		key, err := os.CreateTemp("", "pipewright-git-key-")
		if err != nil {
			return nil, ErrCloneFailed
		}
		cleanup = append(cleanup, key.Name())
		if _, err = key.WriteString(token); err != nil {
			_ = key.Close()
			return nil, ErrCloneFailed
		}
		_ = key.Close()
		if err = os.Chmod(key.Name(), 0o600); err != nil {
			return nil, ErrCloneFailed
		}
		ssh := "ssh -i " + shellQuote(key.Name()) + " -o BatchMode=yes"
		if known := strings.TrimSpace(os.Getenv("SSH_KNOWN_HOSTS")); known != "" {
			ssh += " -o UserKnownHostsFile=" + shellQuote(known) + " -o StrictHostKeyChecking=yes"
		}
		env = append(env, "GIT_SSH_COMMAND="+ssh)
	} else if token != "" {
		askpass, err := os.CreateTemp("", "pipewright-git-askpass-")
		if err != nil {
			return nil, ErrCloneFailed
		}
		cleanup = append(cleanup, askpass.Name())
		if _, err = askpass.WriteString("#!/bin/sh\ncase \"$1\" in *Username*) printf '%s\\n' \"$GIT_USERNAME\" ;; *) printf '%s\\n' \"$PIPEWRIGHT_GIT_TOKEN\" ;; esac\n"); err != nil {
			_ = askpass.Close()
			return nil, ErrCloneFailed
		}
		_ = askpass.Close()
		if err = os.Chmod(askpass.Name(), 0o700); err != nil {
			return nil, ErrCloneFailed
		}
		env = append(env, "GIT_ASKPASS="+askpass.Name(), "PIPEWRIGHT_GIT_TOKEN="+token, "GIT_USERNAME="+gitauth.Username(repoURL, username))
	}
	if _, err := runSystemGit(ctx, dest, env, "init", "-q"); err != nil {
		return nil, ErrCloneFailed
	}
	if _, err := runSystemGit(ctx, dest, env, "remote", "add", "origin", repoURL); err != nil {
		return nil, ErrCloneFailed
	}
	ref := strings.TrimSpace(commit)
	if ref == "" {
		ref = strings.TrimSpace(branch)
	}
	if ref == "" {
		ref = "HEAD"
	}
	if _, err := runSystemGit(ctx, dest, env, "fetch", "--depth=1", "--no-tags", "origin", ref); err != nil {
		log.Printf("[checkout-trace] system git fetch failed destination=%s ref=%s error=%v", dest, ref, err)
		return nil, ErrCloneFailed
	}
	if _, err := runSystemGit(ctx, dest, env, "checkout", "--detach", "FETCH_HEAD"); err != nil {
		return nil, ErrCloneFailed
	}
	head, err := runSystemGit(ctx, dest, env, "rev-parse", "HEAD")
	if err != nil {
		return nil, ErrCloneFailed
	}
	title, err := runSystemGit(ctx, dest, env, "log", "-1", "--format=%s")
	if err != nil {
		return nil, ErrCloneFailed
	}
	author, err := runSystemGit(ctx, dest, env, "log", "-1", "--format=%an")
	if err != nil {
		return nil, ErrCloneFailed
	}
	resolved := &CloneResolved{CommitFull: strings.TrimSpace(string(head)), CommitShort: strings.TrimSpace(string(head))[:7], CommitTitle: strings.TrimSpace(string(title)), CommitAuthor: strings.TrimSpace(string(author)), MetadataReady: true}
	log.Printf("[checkout-trace] system git complete destination=%s commit=%s", dest, resolved.CommitFull)
	return resolved, nil
}

func runSystemGit(ctx context.Context, dir string, env []string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir, cmd.Env = dir, env
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return out, nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}
