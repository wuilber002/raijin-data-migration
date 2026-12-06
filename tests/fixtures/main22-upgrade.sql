-- Frozen canonical main22 delta; commit c18d36e5ccd09bf29c92646135bb42badf20f246.
-- Applied to the separately frozen real main21, never the feature ORM baseline.
ALTER TABLE waves ADD COLUMN restore_monitor_dismissed_at TIMESTAMP WITH TIME ZONE;
INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (22, '2026-12-06 18:00:00.000000', 'Persist manual dismissal of completed waves from restore monitoring', '37da9dd9ff869707988233c31b810c58db13e2754e36051267e4f7fa3e68df1b');
