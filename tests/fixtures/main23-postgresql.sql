-- Frozen main23 delta from b0afce96a1c385e1b6f03db23492a453f244337b, PostgreSQL metadata compiler.
-- Apply only after the separately frozen canonical main22 delta.
CREATE TABLE import_discovery_drafts (
 id VARCHAR(36) NOT NULL PRIMARY KEY, source_id BIGINT NOT NULL, owner_id BIGINT NOT NULL,
 job_id BIGINT NOT NULL UNIQUE, content_hash VARCHAR(64) NOT NULL, source_hash VARCHAR(64) NOT NULL,
 state VARCHAR(20) NOT NULL, total INTEGER NOT NULL, completed INTEGER NOT NULL, found INTEGER NOT NULL,
 created_at TIMESTAMP WITH TIME ZONE NOT NULL, expires_at TIMESTAMP WITH TIME ZONE NOT NULL
);
CREATE INDEX ix_import_discovery_drafts_source_id ON import_discovery_drafts (source_id);
CREATE TABLE import_discovery_holds (
 object_id BIGSERIAL NOT NULL PRIMARY KEY, draft_id VARCHAR(36) NOT NULL,
 expires_at TIMESTAMP WITH TIME ZONE NOT NULL, FOREIGN KEY(draft_id) REFERENCES import_discovery_drafts (id)
);
CREATE INDEX ix_import_discovery_holds_draft_id ON import_discovery_holds (draft_id);
CREATE TABLE import_discovery_items (
 draft_id VARCHAR(36) NOT NULL, sequence INTEGER NOT NULL, object_key VARCHAR(2048) NOT NULL,
 state VARCHAR(24) NOT NULL, code VARCHAR(80), object_id BIGINT, PRIMARY KEY(draft_id,sequence),
 FOREIGN KEY(draft_id) REFERENCES import_discovery_drafts (id)
);
CREATE INDEX ix_import_discovery_pending ON import_discovery_items (draft_id,state,sequence);
INSERT INTO raijin_schema_revisions (version,applied_at,description,checksum) VALUES
 (23,'2026-12-07 01:19:00.000000','Add exact-key import discovery drafts, per-key checkpoints and expiring inventory holds','d985e69b055f21f0425048fdbc063b5d95106da29e5148c3cb72a9d56a5dbf29');
