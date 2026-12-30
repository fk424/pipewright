IF COL_LENGTH(N'eci_connections', N'nas_file_system_id') IS NULL
    ALTER TABLE [eci_connections] ADD [nas_file_system_id] NVARCHAR(191) NOT NULL CONSTRAINT [DF_eci_connections_nas_file_system_id] DEFAULT N'';
IF COL_LENGTH(N'eci_connections', N'nas_mount_target_domain') IS NULL
    ALTER TABLE [eci_connections] ADD [nas_mount_target_domain] NVARCHAR(512) NOT NULL CONSTRAINT [DF_eci_connections_nas_mount_target_domain] DEFAULT N'';
IF COL_LENGTH(N'eci_connections', N'nas_root_path') IS NULL
    ALTER TABLE [eci_connections] ADD [nas_root_path] NVARCHAR(512) NOT NULL CONSTRAINT [DF_eci_connections_nas_root_path] DEFAULT N'/';
IF COL_LENGTH(N'eci_connections', N'nas_mount_path') IS NULL
    ALTER TABLE [eci_connections] ADD [nas_mount_path] NVARCHAR(512) NOT NULL CONSTRAINT [DF_eci_connections_nas_mount_path] DEFAULT N'/mnt/nas';
IF COL_LENGTH(N'project_runners', N'storage_mode') IS NULL
    ALTER TABLE [project_runners] ADD [storage_mode] NVARCHAR(32) NOT NULL CONSTRAINT [DF_project_runners_storage_mode] DEFAULT N'empty_dir';
