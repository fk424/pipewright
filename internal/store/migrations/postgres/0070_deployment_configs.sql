CREATE TABLE IF NOT EXISTS deployment_configs (
    run_id TEXT COLLATE "C" PRIMARY KEY,
    config_json TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES pipeline_runs (id)
);
