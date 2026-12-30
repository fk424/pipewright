ALTER TABLE eci_connections ADD COLUMN nas_file_system_id TEXT NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN nas_mount_target_domain TEXT NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN nas_root_path TEXT NOT NULL DEFAULT '/';
ALTER TABLE eci_connections ADD COLUMN nas_mount_path TEXT NOT NULL DEFAULT '/mnt/nas';
ALTER TABLE project_runners ADD COLUMN storage_mode TEXT NOT NULL DEFAULT 'empty_dir';
