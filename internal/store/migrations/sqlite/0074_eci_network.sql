ALTER TABLE eci_connections ADD COLUMN credential_id TEXT NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN vpc_id TEXT NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN vswitch_id TEXT NOT NULL DEFAULT '';
ALTER TABLE eci_connections ADD COLUMN security_group_id TEXT NOT NULL DEFAULT '';
