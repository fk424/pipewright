IF COL_LENGTH(N'project_runners', N'resource_type') IS NULL
    ALTER TABLE [project_runners] ADD [resource_type] NVARCHAR(32) NOT NULL CONSTRAINT [DF_project_runners_resource_type] DEFAULT N'';
IF COL_LENGTH(N'project_runners', N'resource_id') IS NULL
    ALTER TABLE [project_runners] ADD [resource_id] NVARCHAR(191) NOT NULL CONSTRAINT [DF_project_runners_resource_id] DEFAULT N'';
