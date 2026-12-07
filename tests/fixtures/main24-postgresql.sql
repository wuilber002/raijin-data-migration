-- Canonical main24 from b6b7699e9a35f3565f90d517657c1096098f9949; additive delta after frozen main23.
CREATE TABLE import_missing_reports (
 id VARCHAR(36) NOT NULL PRIMARY KEY,
 source_id BIGINT NOT NULL,
 owner_id BIGINT NOT NULL,
 owner_label VARCHAR(128) NOT NULL,
 mode VARCHAR(24) NOT NULL,
 content_hash VARCHAR(64) NOT NULL,
 source_hash VARCHAR(64) NOT NULL,
 storage_class VARCHAR(64) NOT NULL,
 missing_hash VARCHAR(64) NOT NULL,
 selection_hash VARCHAR(64) NOT NULL,
 csv_hash VARCHAR(64) NOT NULL,
 csv_size_bytes BIGINT NOT NULL,
 csv_body BYTEA NOT NULL,
 missing_count INTEGER NOT NULL,
 accepted_count INTEGER NOT NULL,
 accepted_bytes BIGINT NOT NULL,
 created_at TIMESTAMP WITH TIME ZONE NOT NULL,
 expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
 delivered_at TIMESTAMP WITH TIME ZONE,
 confirmed_at TIMESTAMP WITH TIME ZONE,
 cancelled_at TIMESTAMP WITH TIME ZONE,
 consumed_at TIMESTAMP WITH TIME ZONE,
 configuration_id BIGINT
);
CREATE INDEX ix_import_missing_reports_source_id ON import_missing_reports (source_id);
INSERT INTO raijin_schema_revisions (version,description,checksum) VALUES (24,'Persist missing import CSV reports, delivery evidence and explicit single-use exclusion consent','06314e0339447a11d5f0f4a7844d5dcae8c8b7523473306be2473bc0b1914806');
