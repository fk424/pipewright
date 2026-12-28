CREATE TABLE deployment_configs (
    run_id VARCHAR(64) NOT NULL PRIMARY KEY,
    config_json NVARCHAR(MAX) NOT NULL,
    CONSTRAINT fk_deployment_configs_run FOREIGN KEY (run_id) REFERENCES pipeline_runs (id)
);
