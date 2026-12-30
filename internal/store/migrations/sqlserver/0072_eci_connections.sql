IF OBJECT_ID(N'eci_connections', N'U') IS NULL
BEGIN
CREATE TABLE eci_connections (
    id NVARCHAR(191) PRIMARY KEY,
    name NVARCHAR(120) NOT NULL,
    region NVARCHAR(120) NOT NULL,
    command NVARCHAR(512) NOT NULL,
    enabled BIT NOT NULL DEFAULT 1,
    is_default BIT NOT NULL DEFAULT 0,
    revision BIGINT NOT NULL DEFAULT 1,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);
END;
