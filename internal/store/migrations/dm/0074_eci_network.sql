ALTER TABLE eci_connections ADD credential_id VARCHAR(191) DEFAULT '' NOT NULL;
ALTER TABLE eci_connections ADD vpc_id VARCHAR(191) DEFAULT '' NOT NULL;
ALTER TABLE eci_connections ADD vswitch_id VARCHAR(191) DEFAULT '' NOT NULL;
ALTER TABLE eci_connections ADD security_group_id VARCHAR(191) DEFAULT '' NOT NULL;
