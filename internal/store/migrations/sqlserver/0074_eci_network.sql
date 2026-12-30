IF COL_LENGTH(N'eci_connections', N'credential_id') IS NULL
    ALTER TABLE [eci_connections] ADD [credential_id] NVARCHAR(191) NOT NULL CONSTRAINT [DF_eci_connections_credential_id] DEFAULT N'';
IF COL_LENGTH(N'eci_connections', N'vpc_id') IS NULL
    ALTER TABLE [eci_connections] ADD [vpc_id] NVARCHAR(191) NOT NULL CONSTRAINT [DF_eci_connections_vpc_id] DEFAULT N'';
IF COL_LENGTH(N'eci_connections', N'vswitch_id') IS NULL
    ALTER TABLE [eci_connections] ADD [vswitch_id] NVARCHAR(191) NOT NULL CONSTRAINT [DF_eci_connections_vswitch_id] DEFAULT N'';
IF COL_LENGTH(N'eci_connections', N'security_group_id') IS NULL
    ALTER TABLE [eci_connections] ADD [security_group_id] NVARCHAR(191) NOT NULL CONSTRAINT [DF_eci_connections_security_group_id] DEFAULT N'';
