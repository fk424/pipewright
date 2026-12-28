package build

// package_files.go 实现独立的部署文件打包节点。
//
// 节点只读取 Runner 工作区中已经存在的普通文件，按 include/exclude 规则筛选后生成一个
// ArtifactDist（固定逻辑名 dist.tar.gz）。它不写业务文件，因此 write_file 不再承担任何
// 打包职责；部署节点继续通过 artifactType=dist + artifactSource 选择该产物。

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/huangchengsir/pipewright/internal/dagrun"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/target"
)

const (
	packageFilesJobType = "package_files"
	packageFilesName    = "dist.tgz"

	// packageFilesMaxBytes 限制单个文件，避免一次误配把 Runner 内存或制品库写满。
	packageFilesMaxBytes = 64 << 20
	packageFilesMaxCount = 10000
)

func isPackageFilesJob(jobType string) bool {
	return strings.TrimSpace(jobType) == packageFilesJobType
}

// packageFileRules 接受前端 textarea（每行一条）和 API 的字符串数组两种形状。
// 空行与 # 注释行不构成规则。
func packageFileRules(raw any) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	var values []string
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if strings.HasPrefix(trimmed, "[") {
			if err := json.Unmarshal([]byte(trimmed), &values); err != nil {
				return nil, errors.New("package_files 规则必须是每行一个路径或 JSON 字符串数组")
			}
		} else {
			values = strings.Split(v, "\n")
		}
	case []string:
		values = append(values, v...)
	case []any:
		for _, item := range v {
			value, ok := item.(string)
			if !ok {
				return nil, errors.New("package_files 规则必须是字符串")
			}
			values = append(values, value)
		}
	default:
		return nil, errors.New("package_files 规则必须是字符串或字符串数组")
	}

	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || strings.HasPrefix(value, "#") {
			continue
		}
		out = append(out, value)
	}
	return out, nil
}

type packageRule struct {
	raw        string
	regex      *regexp.Regexp
	segments   []string
	basename   bool
	descendant bool
}

func compilePackageRule(raw string, gitignoreBasename bool) (packageRule, error) {
	rule := packageRule{raw: raw}
	if strings.HasPrefix(raw, "regex:") {
		expression := strings.TrimSpace(strings.TrimPrefix(raw, "regex:"))
		if expression == "" {
			return rule, errors.New("package_files 正则规则不能为空")
		}
		compiled, err := regexp.Compile(expression)
		if err != nil {
			return rule, fmt.Errorf("无效正则 %q: %w", raw, err)
		}
		rule.regex = compiled
		return rule, nil
	}

	normalized := strings.ReplaceAll(raw, "\\", "/")
	if strings.ContainsAny(normalized, "\x00\r\n") || path.IsAbs(normalized) {
		return rule, fmt.Errorf("package_files 规则必须位于工作区内: %q", raw)
	}
	normalized = strings.TrimPrefix(path.Clean(normalized), "./")
	if normalized == "." || normalized == ".." || strings.HasPrefix(normalized, "../") {
		return rule, fmt.Errorf("package_files 规则必须位于工作区内: %q", raw)
	}
	for _, segment := range strings.Split(normalized, "/") {
		if segment == ".." {
			return rule, fmt.Errorf("package_files 规则必须位于工作区内: %q", raw)
		}
	}

	// 与 .gitignore 一致：排除规则中的裸文件名在任意目录匹配；include 的裸文件名
	// 只匹配工作区根，避免 include: .env 意外把嵌套目录中的同名文件一起打包。
	rule.basename = gitignoreBasename && !strings.Contains(normalized, "/")
	if strings.HasSuffix(raw, "/") {
		normalized += "/**"
	}
	rule.segments = strings.Split(normalized, "/")
	rule.descendant = !strings.ContainsAny(normalized, "*?[")
	return rule, nil
}

func compilePackageRules(values []string, gitignoreBasename bool) ([]packageRule, error) {
	rules := make([]packageRule, 0, len(values))
	for _, value := range values {
		rule, err := compilePackageRule(value, gitignoreBasename)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

func packageGlobMatch(pattern, name []string) bool {
	type state struct{ pattern, name int }
	seen := make(map[state]bool)
	var match func(int, int) bool
	match = func(pi, ni int) bool {
		key := state{pi, ni}
		if seen[key] {
			return false
		}
		seen[key] = true
		if pi == len(pattern) {
			return ni == len(name)
		}
		if pattern[pi] == "**" {
			// ** 匹配零个或多个完整路径段。
			return match(pi+1, ni) || (ni < len(name) && match(pi, ni+1))
		}
		if ni == len(name) {
			return false
		}
		ok, err := path.Match(pattern[pi], name[ni])
		return err == nil && ok && match(pi+1, ni+1)
	}
	return match(0, 0)
}

func (r packageRule) matches(name string) bool {
	if r.regex != nil {
		return r.regex.MatchString(name)
	}
	if r.basename {
		if ok, err := path.Match(r.segments[0], path.Base(name)); err == nil && ok {
			return true
		}
	}
	parts := strings.Split(name, "/")
	if packageGlobMatch(r.segments, parts) {
		return true
	}
	// 明确写目录路径时包含其全部后代；仅对不含通配符的规则生效。
	return r.descendant && len(parts) > len(r.segments) && strings.HasPrefix(name, strings.Join(r.segments, "/")+"/")
}

func packageFilesConfig(job pipeline.Job) ([]packageRule, []packageRule, error) {
	include, err := packageFileRules(job.Config["include"])
	if err != nil {
		return nil, nil, err
	}
	if len(include) == 0 {
		return nil, nil, errors.New("package_files 至少需要一条 include 规则")
	}
	exclude, err := packageFileRules(job.Config["exclude"])
	if err != nil {
		return nil, nil, err
	}
	// include 为空是合法配置，但候选集为空；执行时会明确报告“没有匹配到文件”。
	// 需要“全量后排除”时必须显式填写 include: **/*。
	includeRules, err := compilePackageRules(include, false)
	if err != nil {
		return nil, nil, err
	}
	excludeRules, err := compilePackageRules(exclude, true)
	if err != nil {
		return nil, nil, err
	}
	return includeRules, excludeRules, nil
}

func packageFilesOutputName(job pipeline.Job) (string, error) {
	name := strings.TrimSpace(cfgString(job.Config, "outputName"))
	if name == "" {
		return packageFilesName, nil
	}
	if name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00\r\n") || path.Base(name) != name {
		return "", errors.New("package_files outputName 必须是单个文件名")
	}
	return name, nil
}

// packageRuleMatch 保留为单规则测试/调用入口；执行路径使用预编译规则。
func packageRuleMatch(rule, name string) (bool, error) {
	compiled, err := compilePackageRule(rule, true)
	if err != nil {
		return false, err
	}
	return compiled.matches(name), nil
}

func packageFileSelected(name string, include, exclude []string) (bool, error) {
	includeRules, err := compilePackageRules(include, false)
	if err != nil {
		return false, err
	}
	excludeRules, err := compilePackageRules(exclude, true)
	if err != nil {
		return false, err
	}
	return selectPackageFile(name, includeRules, excludeRules), nil
}

func selectPackageFile(name string, include, exclude []packageRule) bool {
	included := false
	for _, rule := range include {
		if rule.matches(name) {
			included = true
			break
		}
	}
	if !included {
		return false
	}
	for _, rule := range exclude {
		if rule.matches(name) {
			return false
		}
	}
	return true
}

func packageWorkspacePaths(stdout string) []string {
	separator := "\n"
	if strings.Contains(stdout, "\x00") {
		separator = "\x00"
	}
	values := strings.Split(strings.TrimRight(stdout, "\x00\n"), separator)
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSuffix(value, "\r")
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

// packageRemoteFiles 选择 Runner 工作区文件并登记一个显式 ArtifactDist。
func (b *Builder) packageRemoteFiles(ctx context.Context, job pipeline.Job, stage pipeline.Stage, rep dagrun.StageReporter, tgt remoteExec, serverID, workspace string) error {
	include, exclude, err := packageFilesConfig(job)
	if err != nil {
		return err
	}
	outputName, err := packageFilesOutputName(job)
	if err != nil {
		return err
	}
	_ = rep.Log(ctx, "stdout", fmt.Sprintf("· package_files 开始：工作区=%s，输出=%s，include=%v，exclude=%v", workspace, outputName, include, exclude))
	if b.artStore == nil {
		return errors.New("artifact store unavailable")
	}
	streamer, ok := tgt.(target.ExitStreamingExecer)
	if !ok {
		return errors.New("Runner does not support exit-aware streaming")
	}

	result, err := tgt.Exec(ctx, serverID, []string{"find", workspace, "-type", "f", "-print0"})
	if err != nil {
		return fmt.Errorf("枚举 Runner 工作区失败: %w", err)
	}
	if result == nil || result.ExitCode != 0 {
		code := -1
		if result != nil {
			code = result.ExitCode
		}
		return fmt.Errorf("枚举 Runner 工作区失败(exit=%d)", code)
	}

	paths := make([]string, 0)
	for _, absolute := range packageWorkspacePaths(result.Stdout) {
		rel, relErr := filepath.Rel(workspace, absolute)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		rel = filepath.ToSlash(rel)
		if selectPackageFile(rel, include, exclude) {
			paths = append(paths, rel)
		}
	}
	sort.Strings(paths)
	if len(paths) == 0 {
		return errors.New("package_files 没有匹配到文件")
	}
	_ = rep.Log(ctx, "stdout", fmt.Sprintf("· package_files 匹配到 %d 个文件：%s", len(paths), strings.Join(paths, ", ")))
	if len(paths) > packageFilesMaxCount {
		return fmt.Errorf("package_files 匹配文件过多(%d > %d)", len(paths), packageFilesMaxCount)
	}

	pr, pw := io.Pipe()
	go func() {
		gz := gzip.NewWriter(pw)
		tw := tar.NewWriter(gz)
		var archiveErr error
		for _, rel := range paths {
			if archiveErr = writeRemotePackageFile(ctx, tgt, streamer, serverID, workspace, rel, tw); archiveErr != nil {
				break
			}
		}
		if closeErr := tw.Close(); archiveErr == nil {
			archiveErr = closeErr
		}
		if closeErr := gz.Close(); archiveErr == nil {
			archiveErr = closeErr
		}
		_ = pw.CloseWithError(archiveErr)
	}()

	key, size, putErr := b.artStore.Put(pr)
	_ = pr.CloseWithError(putErr)
	if putErr != nil {
		return fmt.Errorf("保存 dist.tar.gz 失败: %w", putErr)
	}
	_ = rep.Log(ctx, "stdout", fmt.Sprintf("✓ package_files 完成：已生成 %s（%d bytes，%d 个文件）", outputName, size, len(paths)))

	return rep.EmitArtifact(ctx, run.Artifact{
		Type:      run.ArtifactDist,
		Name:      outputName,
		Reference: key,
		SizeBytes: size,
		Metadata: map[string]any{
			"stored":           true,
			"format":           "tar.gz",
			"workspacePath":    outputName,
			"sourceStage":      stage.Name,
			"sourceStageId":    stage.ID,
			"sourceJob":        job.Name,
			"sourceJobId":      job.ID,
			"declarationIndex": 0,
			"packageFiles":     len(paths),
		},
	})
}

func writeRemotePackageFile(ctx context.Context, tgt remoteExec, streamer target.ExitStreamingExecer, serverID, workspace, rel string, tw *tar.Writer) error {
	absolute := path.Join(workspace, rel)
	stat, err := tgt.Exec(ctx, serverID, []string{"stat", "-c", "%s", "--", absolute})
	if err != nil {
		return fmt.Errorf("读取 %q 大小失败: %w", rel, err)
	}
	if stat == nil || stat.ExitCode != 0 {
		return fmt.Errorf("读取 %q 大小失败", rel)
	}
	var size int64
	if _, scanErr := fmt.Sscanf(strings.TrimSpace(stat.Stdout), "%d", &size); scanErr != nil || size < 0 {
		return fmt.Errorf("读取 %q 大小失败", rel)
	}
	if size > packageFilesMaxBytes {
		return fmt.Errorf("文件 %q 超过 %d 字节限制", rel, int64(packageFilesMaxBytes))
	}

	rc, err := streamer.ExecStreamWithExit(ctx, serverID, []string{"cat", "--", absolute})
	if err != nil {
		return fmt.Errorf("读取 %q 失败: %w", rel, err)
	}
	defer func() { _ = rc.Close() }()

	if err := tw.WriteHeader(&tar.Header{Name: rel, Mode: 0o600, Size: size, Typeflag: tar.TypeReg}); err != nil {
		return err
	}
	written, copyErr := io.CopyN(tw, rc, size)
	code, waitErr := rc.Wait()
	if copyErr != nil || waitErr != nil || code != 0 || written != size {
		return fmt.Errorf("读取 %q 失败(exit=%d)", rel, code)
	}
	return nil
}

// ValidatePackageFilesJob 供配置投影与保存前校验复用。
func ValidatePackageFilesJob(job pipeline.Job) []pipeline.Issue {
	if _, _, err := packageFilesConfig(job); err != nil {
		return []pipeline.Issue{{Severity: pipeline.SeverityError, Code: "package_files_invalid"}}
	}
	return nil
}
