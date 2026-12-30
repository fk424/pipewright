ALTER TABLE project_runners ADD COLUMN resource_type VARCHAR(32) NOT NULL DEFAULT '';
ALTER TABLE project_runners ADD COLUMN resource_id VARCHAR(191) NOT NULL DEFAULT '';
