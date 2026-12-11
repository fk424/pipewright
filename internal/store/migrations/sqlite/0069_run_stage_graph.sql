ALTER TABLE pipeline_runs ADD COLUMN stage_graph_json TEXT NOT NULL DEFAULT '[]';
