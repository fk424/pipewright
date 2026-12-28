package run

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Deployment config is replay metadata only. Secrets are resolved again during rollback.
func (s *service) SaveDeploymentConfig(ctx context.Context, runID string, config map[string]string) error {
	clean := make(map[string]string, len(config))
	for key, value := range config {
		lower := strings.ToLower(strings.TrimSpace(key))
		if strings.Contains(lower, "secret") || strings.Contains(lower, "password") ||
			strings.Contains(lower, "token") || strings.Contains(lower, "privatekey") ||
			strings.Contains(lower, "credential") || strings.Contains(lower, "vault") {
			continue
		}
		clean[key] = value
	}
	raw, err := json.Marshal(clean)
	if err != nil {
		return fmt.Errorf("run: marshal deployment config: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("run: begin deployment config: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, `DELETE FROM deployment_configs WHERE run_id = ?`, runID); err != nil {
		return fmt.Errorf("run: replace deployment config: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO deployment_configs (run_id, config_json) VALUES (?, ?)`, runID, string(raw)); err != nil {
		return fmt.Errorf("run: insert deployment config: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("run: commit deployment config: %w", err)
	}
	return nil
}

func (s *service) GetDeploymentConfig(ctx context.Context, runID string) (map[string]string, error) {
	var raw string
	if err := s.db.QueryRowContext(ctx, `SELECT config_json FROM deployment_configs WHERE run_id = ?`, runID).Scan(&raw); err != nil {
		return nil, err
	}
	var config map[string]string
	if err := json.Unmarshal([]byte(raw), &config); err != nil {
		return nil, fmt.Errorf("run: decode deployment config: %w", err)
	}
	if config == nil {
		config = map[string]string{}
	}
	return config, nil
}
