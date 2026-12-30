ALTER TABLE eci_connections ADD COLUMN nas_file_system_id VARCHAR(191) NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN nas_mount_target_domain VARCHAR(512) NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN nas_root_path VARCHAR(512) NOT NULL DEFAULT '/';
ALTER TABLE eci_connections ADD COLUMN nas_mount_path VARCHAR(512) NOT NULL DEFAULT '/mnt/nas';
ALTER TABLE project_runners ADD COLUMN storage_mode VARCHAR(32) NOT NULL DEFAULT 'empty_dir';
