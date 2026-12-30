package eciconn

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"unicode"
)

var ErrNASNotConfigured = errors.New("eci nas: not configured")

type NASMountStatus struct {
	Mounted bool   `json:"mounted"`
	Path    string `json:"path"`
	Source  string `json:"source,omitempty"`
}

func (s *Service) find(ctx context.Context, id string) (Connection, error) {
	if !validMountID(id) {
		return Connection{}, ErrNotFound
	}
	items, err := s.List(ctx)
	if err != nil {
		return Connection{}, err
	}
	for _, item := range items {
		if item.ID == id {
			return item, nil
		}
	}
	return Connection{}, ErrNotFound
}

func validMountID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-' {
			return false
		}
	}
	return true
}

func validNASPart(value string) bool {
	if value == "" || strings.ContainsAny(value, "\r\n\x00") {
		return false
	}
	for _, r := range value {
		if unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

func nasSource(c Connection) (string, error) {
	if !validNASPart(c.NASMountTargetDomain) || c.NASRootPath == "" || !strings.HasPrefix(c.NASRootPath, "/") || strings.Contains(c.NASRootPath, "..") {
		return "", ErrNASNotConfigured
	}
	return c.NASMountTargetDomain + ":" + c.NASRootPath, nil
}

func (s *Service) NASStatus(ctx context.Context, id string) (NASMountStatus, error) {
	if _, err := s.find(ctx, id); err != nil {
		return NASMountStatus{}, err
	}
	target := InternalNASMountPath(id)
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return NASMountStatus{Path: target}, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		for i, field := range fields {
			if field == "-" && i >= 5 && unescapeMountField(fields[4]) == target {
				source := ""
				if i+2 < len(fields) {
					source = unescapeMountField(fields[i+2])
				}
				return NASMountStatus{Mounted: true, Path: target, Source: source}, nil
			}
		}
	}
	return NASMountStatus{Path: target}, nil
}

func unescapeMountField(value string) string {
	value = strings.ReplaceAll(value, `\040`, " ")
	value = strings.ReplaceAll(value, `\011`, "\t")
	value = strings.ReplaceAll(value, `\012`, "\n")
	return value
}

func (s *Service) MountNAS(ctx context.Context, id string) (NASMountStatus, error) {
	c, err := s.find(ctx, id)
	if err != nil {
		return NASMountStatus{}, err
	}
	source, err := nasSource(c)
	if err != nil || c.NASFileSystemID == "" {
		return NASMountStatus{}, ErrNASNotConfigured
	}
	status, err := s.NASStatus(ctx, id)
	if err != nil {
		return NASMountStatus{}, err
	}
	if status.Mounted {
		return status, nil
	}
	target := InternalNASMountPath(id)
	if err := os.MkdirAll(target, 0755); err != nil {
		return NASMountStatus{}, err
	}
	cmd := exec.CommandContext(ctx, "/sbin/mount", "-t", "nfs", "-o", "vers=4.0,noresvport", source, target)
	if output, runErr := cmd.CombinedOutput(); runErr != nil {
		return NASMountStatus{}, fmt.Errorf("mount NAS: %w: %s", runErr, strings.TrimSpace(string(output)))
	}
	status, err = s.NASStatus(ctx, id)
	if err != nil {
		return NASMountStatus{}, err
	}
	if !status.Mounted {
		return NASMountStatus{}, errors.New("mount NAS: mount completed but target is not mounted")
	}
	return status, nil
}

func (s *Service) UnmountNAS(ctx context.Context, id string) (NASMountStatus, error) {
	if _, err := s.find(ctx, id); err != nil {
		return NASMountStatus{}, err
	}
	status, err := s.NASStatus(ctx, id)
	if err != nil || !status.Mounted {
		return status, err
	}
	cmd := exec.CommandContext(ctx, "/sbin/umount", status.Path)
	if output, runErr := cmd.CombinedOutput(); runErr != nil {
		return status, fmt.Errorf("unmount NAS: %w: %s", runErr, strings.TrimSpace(string(output)))
	}
	status.Mounted = false
	status.Source = ""
	return status, nil
}

func NASMountCommand(c Connection) string {
	target := InternalNASMountPath(c.ID)
	return "mkdir -p " + shellQuote(target) + " && mount -t nfs -o vers=4.0,noresvport " + shellQuote(c.NASMountTargetDomain+":"+c.NASRootPath) + " " + shellQuote(target)
}

func shellQuote(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'" }
