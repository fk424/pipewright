ALTER TABLE eci_connections ADD nas_file_system_id VARCHAR(191) DEFAULT '' NOT NULL;
ALTER TABLE eci_connections ADD nas_mount_target_domain VARCHAR(512) DEFAULT '' NOT NULL;
ALTER TABLE eci_connections ADD nas_root_path VARCHAR(512) DEFAULT '/' NOT NULL;
ALTER TABLE eci_connections ADD nas_mount_path VARCHAR(512) DEFAULT '/mnt/nas' NOT NULL;
ALTER TABLE project_runners ADD storage_mode VARCHAR(32) DEFAULT 'empty_dir' NOT NULL;
