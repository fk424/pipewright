IF OBJECT_ID(N'docker_connections', N'U') IS NULL
BEGIN
CREATE TABLE docker_connections (
    id NVARCHAR(191) PRIMARY KEY,
    name NVARCHAR(120) NOT NULL,
    endpoint NVARCHAR(2048) NOT NULL,
    enabled BIT NOT NULL DEFAULT 1,
    is_default BIT NOT NULL DEFAULT 0,
    revision BIGINT NOT NULL DEFAULT 1,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);
END;
