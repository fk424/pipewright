CREATE TABLE IF NOT EXISTS deployment_configs (
    run_id VARCHAR(64) PRIMARY KEY,
    config_json TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES pipeline_runs (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
