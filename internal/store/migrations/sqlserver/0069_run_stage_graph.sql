ALTER TABLE pipeline_runs ADD stage_graph_json NVARCHAR(MAX) NOT NULL CONSTRAINT df_pipeline_runs_stage_graph DEFAULT N'[]';
