IF COL_LENGTH(N'credentials', N'provider') IS NULL
    ALTER TABLE [credentials] ADD [provider] NVARCHAR(64) NOT NULL CONSTRAINT [DF_credentials_provider] DEFAULT N'';
