-- Frozen main schema21; commit69dc6a20f7386210b88735eb73239891bf4de74d.
-- Synthetic local records only; generated from the approved main ORM/migrator.
CREATE TABLE maintenance_control (
	id SERIAL NOT NULL,
	active BOOLEAN NOT NULL,
	generation BIGINT NOT NULL,
	execution_id VARCHAR(32),
	state VARCHAR(32) NOT NULL,
	target_revision VARCHAR(40),
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE TABLE maintenance_operations (
	id VARCHAR(32) NOT NULL,
	component VARCHAR(128) NOT NULL,
	process_id VARCHAR(32) NOT NULL,
	generation BIGINT NOT NULL,
	started_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE TABLE maintenance_participants (
	component VARCHAR(64) NOT NULL,
	protocol INTEGER NOT NULL,
	revision VARCHAR(64) NOT NULL,
	process_id VARCHAR(32) NOT NULL,
	generation BIGINT NOT NULL,
	state VARCHAR(16) NOT NULL,
	last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (component)
);

CREATE TABLE maintenance_runs (
	id VARCHAR(32) NOT NULL,
	generation BIGINT NOT NULL,
	actor VARCHAR(128) NOT NULL,
	reason VARCHAR(512) NOT NULL,
	target_revision VARCHAR(40),
	state VARCHAR(32) NOT NULL,
	previous_policy_json TEXT NOT NULL,
	update_result_json TEXT,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	ended_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id)
);

CREATE TABLE aws_auth_blocks (
	context_key VARCHAR(64) NOT NULL,
	connection_id INTEGER NOT NULL,
	aws_region VARCHAR(64) NOT NULL,
	source_id INTEGER NOT NULL,
	state VARCHAR(16) NOT NULL,
	incident_id VARCHAR(32) NOT NULL,
	first_failure_at TIMESTAMP WITH TIME ZONE NOT NULL,
	last_failure_at TIMESTAMP WITH TIME ZONE NOT NULL,
	failure_count BIGINT NOT NULL,
	error_code VARCHAR(80) NOT NULL,
	operation VARCHAR(80) NOT NULL,
	request_id VARCHAR(256),
	unblocked_at TIMESTAMP WITH TIME ZONE,
	unblocked_by VARCHAR(80),
	PRIMARY KEY (context_key)
);

CREATE INDEX ix_aws_auth_block_connection ON aws_auth_blocks (state, connection_id, aws_region);

CREATE TABLE migration_projects (
	id BIGSERIAL NOT NULL,
	name VARCHAR(128) NOT NULL,
	status VARCHAR(32) NOT NULL,
	selection_policy VARCHAR(32) NOT NULL,
	continuous_transfer_drain_requested BOOLEAN NOT NULL,
	continuous_transfer_drain_requested_at TIMESTAMP WITH TIME ZONE,
	continuous_transfer_drain_completed_at TIMESTAMP WITH TIME ZONE,
	archived_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	UNIQUE (name)
);

CREATE INDEX ix_migration_projects_status ON migration_projects (status);

CREATE INDEX ix_migration_projects_archived_at ON migration_projects (archived_at);

CREATE TABLE aws_connections (
	id SERIAL NOT NULL,
	label VARCHAR(255) NOT NULL,
	secret_ocid VARCHAR(255) NOT NULL,
	aws_account_id VARCHAR(12) NOT NULL,
	default_region VARCHAR(64) NOT NULL,
	control_bucket VARCHAR(255) NOT NULL,
	migration_role_arn VARCHAR(2048) NOT NULL,
	batch_operations_role_arn VARCHAR(2048) NOT NULL,
	discovery_requests_per_second INTEGER NOT NULL,
	restore_poll_requests_per_second INTEGER NOT NULL,
	restore_poll_concurrency INTEGER NOT NULL,
	sts_endpoint_url VARCHAR(2048),
	s3_endpoint_url VARCHAR(2048),
	s3control_endpoint_url VARCHAR(2048),
	s3_addressing_style VARCHAR(16) NOT NULL,
	tls_ca_bundle_path VARCHAR(2048),
	archived_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	UNIQUE (label),
	UNIQUE (secret_ocid)
);

CREATE INDEX ix_aws_connections_aws_account_id ON aws_connections (aws_account_id);

CREATE INDEX ix_aws_connections_archived_at ON aws_connections (archived_at);

CREATE TABLE global_aws_pricing (
	id SERIAL NOT NULL,
	aws_region VARCHAR(64) NOT NULL,
	currency VARCHAR(8) NOT NULL,
	rates_json TEXT NOT NULL,
	source_url VARCHAR(2048),
	fetched_at TIMESTAMP WITH TIME ZONE,
	error TEXT,
	PRIMARY KEY (id)
);

CREATE UNIQUE INDEX ix_global_aws_pricing_aws_region ON global_aws_pricing (aws_region);

CREATE TABLE aws_secret_cache (
	id BIGSERIAL NOT NULL,
	secret_ocid VARCHAR(255) NOT NULL,
	name VARCHAR(255) NOT NULL,
	compartment_id VARCHAR(255) NOT NULL,
	schema_version INTEGER,
	connection_name VARCHAR(255),
	aws_account_id VARCHAR(12),
	default_region VARCHAR(64),
	valid BOOLEAN NOT NULL,
	validation_error VARCHAR(512),
	refreshed_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	UNIQUE (secret_ocid)
);

CREATE INDEX ix_aws_secret_cache_refreshed_at ON aws_secret_cache (refreshed_at);

CREATE INDEX ix_aws_secret_cache_valid ON aws_secret_cache (valid);

CREATE TABLE oci_bucket_cache (
	id BIGSERIAL NOT NULL,
	bucket_ocid VARCHAR(255) NOT NULL,
	name VARCHAR(255) NOT NULL,
	compartment_id VARCHAR(255),
	compartment_name VARCHAR(255),
	lifecycle_state VARCHAR(64),
	refreshed_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	UNIQUE (bucket_ocid)
);

CREATE INDEX ix_oci_bucket_cache_refreshed_at ON oci_bucket_cache (refreshed_at);

CREATE INDEX ix_oci_bucket_cache_name ON oci_bucket_cache (name);

CREATE TABLE runtime_lane_control_states (
	id INTEGER NOT NULL,
	approved_workers INTEGER NOT NULL,
	target_workers INTEGER NOT NULL,
	active_workers INTEGER NOT NULL,
	effective_worker_cap INTEGER NOT NULL,
	observed_lane_mbps FLOAT NOT NULL,
	observed_at TIMESTAMP WITH TIME ZONE,
	sample_history_json TEXT NOT NULL,
	sample_progress_json TEXT NOT NULL,
	sample_at TIMESTAMP WITH TIME ZONE,
	baseline_mbps FLOAT NOT NULL,
	baseline_noise_mbps FLOAT NOT NULL,
	decision_ceiling_mbps FLOAT NOT NULL,
	experiment_target INTEGER,
	experiment_started_at TIMESTAMP WITH TIME ZONE,
	experiment_samples_json TEXT NOT NULL,
	cooldown_until TIMESTAMP WITH TIME ZONE,
	growth_blocked BOOLEAN NOT NULL,
	marginal_gain_mbps FLOAT NOT NULL,
	capacity_reason TEXT NOT NULL,
	decision_reason TEXT NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE TABLE runtime_lane_measurements (
	id SERIAL NOT NULL,
	observed_at TIMESTAMP WITH TIME ZONE NOT NULL,
	aggregate_mbps FLOAT NOT NULL,
	active_workers INTEGER NOT NULL,
	PRIMARY KEY (id)
);

CREATE INDEX ix_runtime_lane_measurements_observed ON runtime_lane_measurements (observed_at);

CREATE INDEX ix_runtime_lane_measurements_observed_at ON runtime_lane_measurements (observed_at);

CREATE TABLE console_presence (
	session_id VARCHAR(36) NOT NULL,
	first_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
	last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (session_id)
);

CREATE INDEX ix_console_presence_last_seen_at ON console_presence (last_seen_at);

CREATE TABLE console_users (
	id SERIAL NOT NULL,
	username VARCHAR(320) NOT NULL,
	password_hash VARCHAR(512) NOT NULL,
	role VARCHAR(16) NOT NULL,
	enabled BOOLEAN NOT NULL,
	must_change_password BOOLEAN NOT NULL,
	display_name VARCHAR(128),
	email VARCHAR(320),
	mfa_secret_encrypted VARCHAR(512),
	mfa_pending_secret_encrypted VARCHAR(512),
	mfa_pending_label VARCHAR(64),
	mfa_enabled BOOLEAN NOT NULL,
	last_login_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE UNIQUE INDEX ix_console_users_username ON console_users (username);

CREATE INDEX ix_console_users_enabled ON console_users (enabled);

CREATE INDEX ix_console_users_role ON console_users (role);

CREATE INDEX ix_console_users_mfa_enabled ON console_users (mfa_enabled);

CREATE TABLE console_login_attempts (
	id SERIAL NOT NULL,
	identity_hash VARCHAR(64) NOT NULL,
	succeeded BOOLEAN NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE INDEX ix_console_login_attempts_created_at ON console_login_attempts (created_at);

CREATE INDEX ix_console_login_attempts_identity_time ON console_login_attempts (identity_hash, created_at);

CREATE INDEX ix_console_login_attempts_identity_hash ON console_login_attempts (identity_hash);

CREATE TABLE console_auth_settings (
	id INTEGER NOT NULL,
	policy_version VARCHAR(32) NOT NULL,
	password_history_count INTEGER NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE TABLE runtime_settings (
	id INTEGER NOT NULL,
	max_throughput_mbps INTEGER NOT NULL,
	multipart_part_size_mib INTEGER NOT NULL,
	default_wave_size_bytes BIGINT NOT NULL,
	default_restore_days INTEGER NOT NULL,
	default_restore_tier VARCHAR(16) NOT NULL,
	task_lease_seconds INTEGER NOT NULL,
	aws_migration_role_arn VARCHAR(2048) NOT NULL,
	aws_batch_role_arn VARCHAR(2048) NOT NULL,
	aws_control_bucket VARCHAR(255) NOT NULL,
	aws_control_prefix VARCHAR(1024) NOT NULL,
	preserve_s3_tags BOOLEAN NOT NULL,
	cost_estimation_enabled BOOLEAN NOT NULL,
	cost_include_aws_transfer_out BOOLEAN NOT NULL,
	cost_pricing_auto_refresh_enabled BOOLEAN NOT NULL,
	cost_pricing_refresh_days INTEGER NOT NULL,
	activity_auto_refresh_enabled BOOLEAN NOT NULL,
	deep_audit_queue_paused BOOLEAN NOT NULL,
	continuous_transfer_drain_requested BOOLEAN NOT NULL,
	continuous_transfer_drain_requested_at TIMESTAMP WITH TIME ZONE,
	continuous_transfer_drain_completed_at TIMESTAMP WITH TIME ZONE,
	activity_refresh_seconds INTEGER NOT NULL,
	dynamic_wave_target_seconds INTEGER NOT NULL,
	dynamic_wave_max_objects INTEGER NOT NULL,
	dynamic_restore_safety_seconds INTEGER NOT NULL,
	dynamic_restore_horizon_waves INTEGER NOT NULL,
	dynamic_restore_max_slots INTEGER NOT NULL,
	continuous_transfer_min_buffer_seconds INTEGER NOT NULL,
	continuous_transfer_target_buffer_seconds INTEGER NOT NULL,
	continuous_transfer_max_buffer_seconds INTEGER NOT NULL,
	continuous_transfer_batch_max_objects INTEGER NOT NULL,
	continuous_transfer_batch_max_bytes BIGINT NOT NULL,
	continuous_transfer_critical_batch_max_objects INTEGER NOT NULL,
	continuous_transfer_critical_batch_max_bytes BIGINT NOT NULL,
	continuous_transfer_critical_priority INTEGER NOT NULL,
	continuous_transfer_critical_initial_workers INTEGER NOT NULL,
	continuous_transfer_min_marginal_gain_mbps FLOAT NOT NULL,
	restore_forecast_bulk_first_seconds INTEGER NOT NULL,
	restore_forecast_bulk_complete_seconds INTEGER NOT NULL,
	restore_forecast_standard_first_seconds INTEGER NOT NULL,
	restore_forecast_standard_complete_seconds INTEGER NOT NULL,
	diagnostic_par_encrypted TEXT,
	diagnostic_par_prefix VARCHAR(1024),
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id)
);

CREATE TABLE project_closure_reports (
	id SERIAL NOT NULL,
	project_id BIGINT NOT NULL,
	report_id VARCHAR(64) NOT NULL,
	revision INTEGER NOT NULL,
	status VARCHAR(64) NOT NULL,
	reason TEXT,
	supersedes_report_id INTEGER,
	snapshot_json TEXT NOT NULL,
	manifest_json TEXT NOT NULL,
	manifest_sha256 VARCHAR(64) NOT NULL,
	pdf_sha256 VARCHAR(64) NOT NULL,
	package_sha256 VARCHAR(64) NOT NULL,
	pdf_bytes BYTEA NOT NULL,
	package_bytes BYTEA NOT NULL,
	generated_by VARCHAR(128) NOT NULL,
	generated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_project_closure_revision UNIQUE (project_id, revision),
	CONSTRAINT uq_project_closure_public_id UNIQUE (report_id),
	FOREIGN KEY(project_id) REFERENCES migration_projects (id),
	FOREIGN KEY(supersedes_report_id) REFERENCES project_closure_reports (id)
);

CREATE INDEX ix_project_closure_reports_report_id ON project_closure_reports (report_id);

CREATE INDEX ix_project_closure_reports_supersedes_report_id ON project_closure_reports (supersedes_report_id);

CREATE INDEX ix_project_closure_reports_project_id ON project_closure_reports (project_id);

CREATE TABLE project_aws_permission_reports (
	project_id BIGINT NOT NULL,
	report_json TEXT NOT NULL,
	generated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (project_id),
	FOREIGN KEY(project_id) REFERENCES migration_projects (id)
);

CREATE TABLE project_aws_permission_report_runs (
	id BIGSERIAL NOT NULL,
	project_id BIGINT NOT NULL,
	report_json TEXT NOT NULL,
	generated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(project_id) REFERENCES migration_projects (id) ON DELETE CASCADE
);

CREATE INDEX ix_permission_report_runs_project_created ON project_aws_permission_report_runs (project_id, generated_at, id);

CREATE TABLE project_scheduler_states (
	id BIGSERIAL NOT NULL,
	project_id BIGINT NOT NULL,
	selection_count BIGINT NOT NULL,
	last_selected_at TIMESTAMP WITH TIME ZONE,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(project_id) REFERENCES migration_projects (id)
);

CREATE UNIQUE INDEX ix_project_scheduler_states_project_id ON project_scheduler_states (project_id);

CREATE INDEX ix_project_scheduler_states_last_selected_at ON project_scheduler_states (last_selected_at);

CREATE TABLE aws_connection_regions (
	id SERIAL NOT NULL,
	aws_connection_id INTEGER NOT NULL,
	aws_region VARCHAR(64) NOT NULL,
	control_bucket VARCHAR(255) NOT NULL,
	sts_endpoint_url VARCHAR(2048),
	s3_endpoint_url VARCHAR(2048),
	s3control_endpoint_url VARCHAR(2048),
	s3_addressing_style VARCHAR(16) NOT NULL,
	tls_ca_bundle_path VARCHAR(2048),
	active BOOLEAN NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_aws_connection_region UNIQUE (aws_connection_id, aws_region),
	FOREIGN KEY(aws_connection_id) REFERENCES aws_connections (id)
);

CREATE INDEX ix_aws_connection_regions_active ON aws_connection_regions (active);

CREATE INDEX ix_aws_connection_regions_aws_connection_id ON aws_connection_regions (aws_connection_id);

CREATE INDEX ix_aws_connection_regions_aws_region ON aws_connection_regions (aws_region);

CREATE TABLE cost_pricing (
	id SERIAL NOT NULL,
	aws_connection_id INTEGER NOT NULL,
	currency VARCHAR(8) NOT NULL,
	reference VARCHAR(1024) NOT NULL,
	expected_restore_poll_cycles INTEGER NOT NULL,
	include_aws_transfer_out BOOLEAN NOT NULL,
	include_oci_costs BOOLEAN NOT NULL,
	aws_batch_job_usd FLOAT,
	aws_batch_object_usd_per_1000 FLOAT,
	aws_s3_put_list_usd_per_1000 FLOAT,
	aws_s3_get_usd_per_1000 FLOAT,
	aws_glacier_bulk_retrieval_usd_per_gib FLOAT,
	aws_glacier_standard_retrieval_usd_per_gib FLOAT,
	aws_deep_archive_bulk_retrieval_usd_per_gib FLOAT,
	aws_deep_archive_standard_retrieval_usd_per_gib FLOAT,
	aws_transfer_out_usd_per_gib FLOAT,
	aws_restore_temp_standard_usd_per_gib_month FLOAT,
	oci_put_usd_per_10000 FLOAT,
	oci_get_usd_per_10000 FLOAT,
	oci_storage_usd_per_gib_month FLOAT,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(aws_connection_id) REFERENCES aws_connections (id)
);

CREATE UNIQUE INDEX ix_cost_pricing_aws_connection_id ON cost_pricing (aws_connection_id);

CREATE TABLE project_restore_admission_states (
	id SERIAL NOT NULL,
	migration_project_id BIGINT NOT NULL,
	active_slots INTEGER NOT NULL,
	admitted_slots INTEGER NOT NULL,
	queued_demand INTEGER NOT NULL,
	decision_reason TEXT NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_project_restore_admission_project UNIQUE (migration_project_id),
	FOREIGN KEY(migration_project_id) REFERENCES migration_projects (id)
);

CREATE INDEX ix_project_restore_admission_states_migration_project_id ON project_restore_admission_states (migration_project_id);

CREATE TABLE console_sessions (
	id SERIAL NOT NULL,
	user_id INTEGER NOT NULL,
	token_hash VARCHAR(64) NOT NULL,
	csrf_hash VARCHAR(64) NOT NULL,
	issued_at TIMESTAMP WITH TIME ZONE NOT NULL,
	last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
	idle_expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
	expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
	revoked_at TIMESTAMP WITH TIME ZONE,
	revoke_reason VARCHAR(128),
	PRIMARY KEY (id),
	FOREIGN KEY(user_id) REFERENCES console_users (id)
);

CREATE INDEX ix_console_sessions_revoked_at ON console_sessions (revoked_at);

CREATE INDEX ix_console_sessions_active_user ON console_sessions (user_id, revoked_at, expires_at);

CREATE UNIQUE INDEX ix_console_sessions_token_hash ON console_sessions (token_hash);

CREATE INDEX ix_console_sessions_last_seen_at ON console_sessions (last_seen_at);

CREATE INDEX ix_console_sessions_expires_at ON console_sessions (expires_at);

CREATE INDEX ix_console_sessions_idle_expires_at ON console_sessions (idle_expires_at);

CREATE INDEX ix_console_sessions_user_id ON console_sessions (user_id);

CREATE TABLE console_mfa_challenges (
	id SERIAL NOT NULL,
	user_id INTEGER NOT NULL,
	token_hash VARCHAR(64) NOT NULL,
	origin_hash VARCHAR(64) NOT NULL,
	expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
	attempts INTEGER NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(user_id) REFERENCES console_users (id)
);

CREATE INDEX ix_console_mfa_challenges_user_id ON console_mfa_challenges (user_id);

CREATE UNIQUE INDEX ix_console_mfa_challenges_token_hash ON console_mfa_challenges (token_hash);

CREATE INDEX ix_console_mfa_challenges_expires_at ON console_mfa_challenges (expires_at);

CREATE INDEX ix_console_mfa_challenge_expiry ON console_mfa_challenges (expires_at);

CREATE TABLE console_mfa_recovery_codes (
	id SERIAL NOT NULL,
	user_id INTEGER NOT NULL,
	code_hash VARCHAR(64) NOT NULL,
	used_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(user_id) REFERENCES console_users (id),
	UNIQUE (code_hash)
);

CREATE INDEX ix_console_mfa_recovery_user ON console_mfa_recovery_codes (user_id, used_at);

CREATE INDEX ix_console_mfa_recovery_codes_user_id ON console_mfa_recovery_codes (user_id);

CREATE TABLE console_mfa_authenticators (
	id SERIAL NOT NULL,
	user_id INTEGER NOT NULL,
	label VARCHAR(64) NOT NULL,
	secret_encrypted VARCHAR(512) NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	last_used_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(user_id) REFERENCES console_users (id)
);

CREATE INDEX ix_console_mfa_authenticator_user ON console_mfa_authenticators (user_id, created_at);

CREATE INDEX ix_console_mfa_authenticators_user_id ON console_mfa_authenticators (user_id);

CREATE TABLE console_auth_audit_events (
	id SERIAL NOT NULL,
	actor_user_id INTEGER,
	actor_username VARCHAR(320),
	event_type VARCHAR(64) NOT NULL,
	target VARCHAR(256),
	result VARCHAR(32) NOT NULL,
	origin_hash VARCHAR(64),
	correlation_id VARCHAR(64),
	detail_json TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(actor_user_id) REFERENCES console_users (id)
);

CREATE INDEX ix_console_auth_audit_actor_time ON console_auth_audit_events (actor_user_id, created_at);

CREATE INDEX ix_console_auth_audit_events_created_at ON console_auth_audit_events (created_at);

CREATE INDEX ix_console_auth_audit_events_actor_user_id ON console_auth_audit_events (actor_user_id);

CREATE INDEX ix_console_auth_audit_events_event_type ON console_auth_audit_events (event_type);

CREATE INDEX ix_console_auth_audit_events_correlation_id ON console_auth_audit_events (correlation_id);

CREATE TABLE console_password_history (
	id SERIAL NOT NULL,
	user_id INTEGER NOT NULL,
	password_hash VARCHAR(512) NOT NULL,
	changed_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(user_id) REFERENCES console_users (id)
);

CREATE INDEX ix_console_password_history_user_id ON console_password_history (user_id);

CREATE INDEX ix_console_password_history_user_changed ON console_password_history (user_id, changed_at);

CREATE INDEX ix_console_password_history_changed_at ON console_password_history (changed_at);

CREATE TABLE sources (
	id SERIAL NOT NULL,
	name VARCHAR(128) NOT NULL,
	s3_bucket VARCHAR(255) NOT NULL,
	s3_prefix VARCHAR(1024) NOT NULL,
	aws_region VARCHAR(64) NOT NULL,
	aws_bucket_region VARCHAR(64),
	aws_connection_id INTEGER,
	aws_connection_region_id INTEGER,
	aws_endpoint_snapshot_json TEXT NOT NULL,
	migration_project_id BIGINT,
	destination_bucket VARCHAR(255) NOT NULL,
	destination_prefix VARCHAR(1024) NOT NULL,
	destination_identity_copy BOOLEAN NOT NULL,
	transfer_strategy VARCHAR(32) NOT NULL,
	status VARCHAR(32) NOT NULL,
	business_priority INTEGER NOT NULL,
	continuous_transfer_drain_requested BOOLEAN NOT NULL,
	continuous_transfer_drain_requested_at TIMESTAMP WITH TIME ZONE,
	continuous_transfer_drain_completed_at TIMESTAMP WITH TIME ZONE,
	discovery_requested_at TIMESTAMP WITH TIME ZONE,
	discovery_started_at TIMESTAMP WITH TIME ZONE,
	discovery_elapsed_seconds FLOAT NOT NULL,
	discovery_completed_at TIMESTAMP WITH TIME ZONE,
	discovery_error TEXT,
	discovery_continuation_token TEXT,
	discovery_prefix_index INTEGER NOT NULL,
	discovery_pages_completed INTEGER NOT NULL,
	discovery_objects_inserted BIGINT NOT NULL,
	discovery_size_bytes BIGINT,
	discovery_inventory_objects BIGINT,
	discovery_storage_classes_json TEXT,
	last_discovery_mode VARCHAR(64),
	discovery_generation INTEGER NOT NULL,
	archived_at TIMESTAMP WITH TIME ZONE,
	destination_validation_at TIMESTAMP WITH TIME ZONE,
	destination_observation_at TIMESTAMP WITH TIME ZONE,
	destination_validation_status VARCHAR(32),
	destination_missing_count INTEGER NOT NULL,
	destination_size_mismatch_count INTEGER NOT NULL,
	destination_metadata_mismatch_count INTEGER NOT NULL,
	destination_extra_count INTEGER NOT NULL,
	destination_found_count BIGINT,
	destination_found_bytes BIGINT,
	destination_missing_bytes BIGINT,
	destination_size_mismatch_bytes BIGINT,
	completion_estimate_created_at TIMESTAMP WITH TIME ZONE,
	completion_estimated_transfer_seconds FLOAT,
	completion_estimate_json TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	UNIQUE (name),
	FOREIGN KEY(aws_connection_id) REFERENCES aws_connections (id),
	FOREIGN KEY(aws_connection_region_id) REFERENCES aws_connection_regions (id),
	FOREIGN KEY(migration_project_id) REFERENCES migration_projects (id)
);

CREATE INDEX ix_sources_archived_at ON sources (archived_at);

CREATE INDEX ix_sources_business_priority ON sources (business_priority);

CREATE INDEX ix_sources_aws_connection_id ON sources (aws_connection_id);

CREATE INDEX ix_sources_migration_project_id ON sources (migration_project_id);

CREATE INDEX ix_sources_aws_connection_region_id ON sources (aws_connection_region_id);

CREATE TABLE dynamic_pipeline_runs (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	planner_version VARCHAR(32) NOT NULL,
	status VARCHAR(32) NOT NULL,
	target_max_bytes BIGINT NOT NULL,
	target_transfer_seconds INTEGER NOT NULL,
	max_objects INTEGER NOT NULL,
	restore_safety_seconds INTEGER NOT NULL,
	restore_horizon_waves INTEGER NOT NULL,
	restore_days INTEGER NOT NULL,
	restore_tier VARCHAR(16) NOT NULL,
	transfer_strategy VARCHAR(32) NOT NULL,
	scheduled_restores BOOLEAN NOT NULL,
	selection_prefix VARCHAR(1024) NOT NULL,
	selection_storage_class VARCHAR(64) NOT NULL,
	discovery_generation INTEGER NOT NULL,
	next_sequence INTEGER NOT NULL,
	queue_position BIGINT NOT NULL,
	historical_samples INTEGER NOT NULL,
	restore_validation_wave_id BIGINT,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	generation_completed_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id)
);

CREATE INDEX ix_dynamic_pipeline_runs_completed_at ON dynamic_pipeline_runs (completed_at);

CREATE INDEX ix_dynamic_pipeline_runs_created_at ON dynamic_pipeline_runs (created_at);

CREATE INDEX ix_dynamic_pipeline_runs_status ON dynamic_pipeline_runs (status);

CREATE INDEX ix_dynamic_pipeline_runs_source_id ON dynamic_pipeline_runs (source_id);

CREATE TABLE transfer_autoscale_states (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	approved_workers INTEGER NOT NULL,
	target_workers INTEGER NOT NULL,
	active_workers INTEGER NOT NULL,
	effective_worker_cap INTEGER NOT NULL,
	observed_lane_mbps FLOAT NOT NULL,
	observed_at TIMESTAMP WITH TIME ZONE,
	sample_history_json TEXT NOT NULL,
	sample_progress_json TEXT NOT NULL,
	sample_at TIMESTAMP WITH TIME ZONE,
	baseline_mbps FLOAT NOT NULL,
	baseline_noise_mbps FLOAT NOT NULL,
	decision_ceiling_mbps FLOAT NOT NULL,
	experiment_target INTEGER,
	experiment_started_at TIMESTAMP WITH TIME ZONE,
	experiment_samples_json TEXT NOT NULL,
	cooldown_until TIMESTAMP WITH TIME ZONE,
	growth_blocked BOOLEAN NOT NULL,
	marginal_gain_mbps FLOAT NOT NULL,
	capacity_reason TEXT NOT NULL,
	decision_reason TEXT NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_transfer_autoscale_source UNIQUE (source_id),
	FOREIGN KEY(source_id) REFERENCES sources (id)
);

CREATE INDEX ix_transfer_autoscale_states_source_id ON transfer_autoscale_states (source_id);

CREATE TABLE transfer_lane_measurements (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	observed_at TIMESTAMP WITH TIME ZONE NOT NULL,
	aggregate_mbps FLOAT NOT NULL,
	active_workers INTEGER NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id)
);

CREATE INDEX ix_transfer_lane_measurements_source_id ON transfer_lane_measurements (source_id);

CREATE INDEX ix_transfer_lane_measurements_observed_at ON transfer_lane_measurements (observed_at);

CREATE INDEX ix_transfer_lane_measurements_source_observed ON transfer_lane_measurements (source_id, observed_at);

CREATE TABLE discovery_jobs (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	mode VARCHAR(64) NOT NULL,
	inventory_manifest_uri VARCHAR(4096),
	inventory_file_index INTEGER NOT NULL,
	inventory_rows_completed BIGINT NOT NULL,
	checkpoint_pages_completed INTEGER NOT NULL,
	checkpoint_objects_observed BIGINT NOT NULL,
	checkpoint_bytes_observed BIGINT NOT NULL,
	checkpoint_target_objects BIGINT,
	processing_started_at TIMESTAMP WITH TIME ZONE,
	checkpoint_prefix VARCHAR(1024),
	checkpoint_recorded_at TIMESTAMP WITH TIME ZONE,
	is_rediscovery BOOLEAN NOT NULL,
	justification TEXT,
	objects_new BIGINT NOT NULL,
	objects_updated BIGINT NOT NULL,
	objects_changed BIGINT NOT NULL,
	state VARCHAR(16) NOT NULL,
	available_at TIMESTAMP WITH TIME ZONE NOT NULL,
	lease_expires_at TIMESTAMP WITH TIME ZONE,
	worker_id VARCHAR(128),
	attempts INTEGER NOT NULL,
	error TEXT,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id)
);

CREATE INDEX ix_discovery_jobs_source_id ON discovery_jobs (source_id);

CREATE INDEX ix_discovery_jobs_state ON discovery_jobs (state);

CREATE INDEX ix_discovery_jobs_lease_expires_at ON discovery_jobs (lease_expires_at);

CREATE INDEX ix_discovery_jobs_available_at ON discovery_jobs (available_at);

CREATE TABLE source_prefixes (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	prefix VARCHAR(1024) NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_source_prefixes_source_prefix UNIQUE (source_id, prefix),
	FOREIGN KEY(source_id) REFERENCES sources (id)
);

CREATE INDEX ix_source_prefixes_source_id ON source_prefixes (source_id);

CREATE TABLE wave_creation_configurations (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	mode VARCHAR(32) NOT NULL,
	pipeline_run_id BIGINT,
	parameters_json TEXT NOT NULL,
	size_unit VARCHAR(2) NOT NULL,
	revision INTEGER NOT NULL,
	legacy BOOLEAN NOT NULL,
	activated_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	UNIQUE (pipeline_run_id),
	FOREIGN KEY(pipeline_run_id) REFERENCES dynamic_pipeline_runs (id)
);

CREATE INDEX ix_wave_creation_configurations_source_id ON wave_creation_configurations (source_id);

CREATE TABLE pipeline_recoveries (
	original_run_id BIGINT NOT NULL,
	successor_run_id BIGINT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (original_run_id),
	FOREIGN KEY(original_run_id) REFERENCES dynamic_pipeline_runs (id),
	UNIQUE (successor_run_id),
	FOREIGN KEY(successor_run_id) REFERENCES dynamic_pipeline_runs (id)
);

CREATE TABLE waves (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	name VARCHAR(128) NOT NULL,
	max_bytes BIGINT NOT NULL,
	restore_days INTEGER NOT NULL,
	restore_tier VARCHAR(16) NOT NULL,
	transfer_release_policy VARCHAR(32) NOT NULL,
	status VARCHAR(32) NOT NULL,
	batch_job_id VARCHAR(128),
	batch_job_status VARCHAR(64),
	manifest_key VARCHAR(2048),
	manifest_etag VARCHAR(128),
	last_poll_at TIMESTAMP WITH TIME ZONE,
	poll_count INTEGER NOT NULL,
	pipeline_run_id BIGINT,
	creation_configuration_id BIGINT,
	availability_head_requests BIGINT NOT NULL,
	availability_poll_elapsed_seconds FLOAT NOT NULL,
	availability_throttle_retries INTEGER NOT NULL,
	last_availability_poll_objects INTEGER NOT NULL,
	last_availability_poll_seconds FLOAT NOT NULL,
	planner_mode VARCHAR(32) NOT NULL,
	predicted_transfer_seconds FLOAT NOT NULL,
	prediction_samples INTEGER NOT NULL,
	predicted_restore_first_seconds FLOAT NOT NULL,
	predicted_restore_complete_seconds FLOAT NOT NULL,
	predicted_restore_confidence_seconds FLOAT NOT NULL,
	active_transfer_workers INTEGER NOT NULL,
	planned_restore_at TIMESTAMP WITH TIME ZONE,
	restore_submission_deadline_at TIMESTAMP WITH TIME ZONE,
	planned_transfer_start_at TIMESTAMP WITH TIME ZONE,
	restore_observed_at TIMESTAMP WITH TIME ZONE,
	first_restore_available_at TIMESTAMP WITH TIME ZONE,
	last_restore_available_at TIMESTAMP WITH TIME ZONE,
	transfer_observed_started_at TIMESTAMP WITH TIME ZONE,
	transfer_observed_completed_at TIMESTAMP WITH TIME ZONE,
	transfer_clock_held BOOLEAN NOT NULL,
	restore_reapproval_required BOOLEAN NOT NULL,
	restore_reapproval_reason TEXT,
	restore_reapproval_detected_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	UNIQUE (batch_job_id),
	FOREIGN KEY(pipeline_run_id) REFERENCES dynamic_pipeline_runs (id),
	FOREIGN KEY(creation_configuration_id) REFERENCES wave_creation_configurations (id)
);

CREATE INDEX ix_waves_restore_submission_deadline_at ON waves (restore_submission_deadline_at);

CREATE INDEX ix_waves_planned_transfer_start_at ON waves (planned_transfer_start_at);

CREATE INDEX ix_waves_creation_configuration_id ON waves (creation_configuration_id);

CREATE INDEX ix_waves_source_id ON waves (source_id);

CREATE INDEX ix_waves_planned_restore_at ON waves (planned_restore_at);

CREATE INDEX ix_waves_pipeline_run_id ON waves (pipeline_run_id);

CREATE TABLE wave_recovery_snapshots (
	wave_id BIGINT NOT NULL,
	successor_run_id BIGINT NOT NULL,
	report_json TEXT NOT NULL,
	objects_json TEXT NOT NULL,
	manifest_csv TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (wave_id),
	FOREIGN KEY(wave_id) REFERENCES waves (id),
	FOREIGN KEY(successor_run_id) REFERENCES dynamic_pipeline_runs (id)
);

CREATE INDEX ix_wave_recovery_snapshots_successor_run_id ON wave_recovery_snapshots (successor_run_id);

CREATE TABLE restore_attempts (
	id BIGSERIAL NOT NULL,
	wave_id BIGINT NOT NULL,
	aws_region VARCHAR(64) NOT NULL,
	job_id VARCHAR(128),
	job_status VARCHAR(64),
	manifest_key VARCHAR(2048),
	manifest_etag VARCHAR(128),
	expected_objects INTEGER NOT NULL,
	succeeded_objects INTEGER NOT NULL,
	failed_objects INTEGER NOT NULL,
	report_manifest_key VARCHAR(2048),
	report_manifest_etag VARCHAR(128),
	failure_summary TEXT,
	batch_describe_requests INTEGER NOT NULL,
	completion_report_list_requests INTEGER NOT NULL,
	completion_report_get_requests INTEGER NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id),
	UNIQUE (job_id)
);

CREATE INDEX ix_restore_attempts_wave_id ON restore_attempts (wave_id);

CREATE TABLE tasks (
	id BIGSERIAL NOT NULL,
	wave_id BIGINT NOT NULL,
	kind VARCHAR(32) NOT NULL,
	state VARCHAR(16) NOT NULL,
	available_at TIMESTAMP WITH TIME ZONE NOT NULL,
	lease_expires_at TIMESTAMP WITH TIME ZONE,
	worker_id VARCHAR(128),
	attempts INTEGER NOT NULL,
	failure_count INTEGER NOT NULL,
	error TEXT,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id)
);

CREATE INDEX ix_tasks_available_at ON tasks (available_at);

CREATE INDEX ix_tasks_wave_id ON tasks (wave_id);

CREATE INDEX ix_tasks_state ON tasks (state);

CREATE INDEX ix_tasks_lease_expires_at ON tasks (lease_expires_at);

CREATE TABLE events (
	id BIGSERIAL NOT NULL,
	source_id INTEGER,
	wave_id BIGINT,
	migration_project_id BIGINT,
	kind VARCHAR(64) NOT NULL,
	message TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id),
	FOREIGN KEY(migration_project_id) REFERENCES migration_projects (id)
);

CREATE INDEX ix_events_source_id ON events (source_id);

CREATE INDEX ix_events_wave_id ON events (wave_id);

CREATE INDEX ix_events_migration_project_id ON events (migration_project_id);

CREATE INDEX ix_events_created_at ON events (created_at);

CREATE INDEX ix_events_kind ON events (kind);

CREATE TABLE objects (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	is_current_revision BOOLEAN NOT NULL,
	previous_object_id BIGINT,
	superseded_at TIMESTAMP WITH TIME ZONE,
	object_key VARCHAR(2048) NOT NULL,
	destination_object_key VARCHAR(2048) NOT NULL,
	version_id VARCHAR(1024),
	size_bytes BIGINT NOT NULL,
	etag VARCHAR(128),
	storage_class VARCHAR(64),
	archive_status VARCHAR(32),
	last_modified TIMESTAMP WITH TIME ZONE,
	metadata_json TEXT NOT NULL,
	tags_json TEXT NOT NULL,
	source_checksum VARCHAR(256),
	destination_checksum VARCHAR(256),
	checksum_algorithm VARCHAR(32),
	restore_requested_at TIMESTAMP WITH TIME ZONE,
	restore_attempt_id BIGINT,
	restored_at TIMESTAMP WITH TIME ZONE,
	restore_expires_at TIMESTAMP WITH TIME ZONE,
	transferred_at TIMESTAMP WITH TIME ZONE,
	transfer_started_at TIMESTAMP WITH TIME ZONE,
	transfer_elapsed_seconds FLOAT NOT NULL,
	planned_transfer_seconds FLOAT NOT NULL,
	transfer_progress_bytes BIGINT NOT NULL,
	transfer_progress_at TIMESTAMP WITH TIME ZONE,
	transfer_rate_mbps FLOAT NOT NULL,
	delivery_integrity_algorithm VARCHAR(32),
	delivery_integrity_checksum VARCHAR(256),
	delivery_integrity_status VARCHAR(32),
	delivery_integrity_verified_at TIMESTAMP WITH TIME ZONE,
	multipart_upload_id VARCHAR(255),
	multipart_part_size INTEGER,
	multipart_parts_json TEXT NOT NULL,
	multipart_updated_at TIMESTAMP WITH TIME ZONE,
	audit_started_at TIMESTAMP WITH TIME ZONE,
	audit_progress_bytes BIGINT NOT NULL,
	audit_progress_at TIMESTAMP WITH TIME ZONE,
	audit_rate_mbps FLOAT NOT NULL,
	integrity_verified_at TIMESTAMP WITH TIME ZONE,
	integrity_error TEXT,
	state VARCHAR(32) NOT NULL,
	wave_id BIGINT,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(previous_object_id) REFERENCES objects (id),
	FOREIGN KEY(restore_attempt_id) REFERENCES restore_attempts (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id)
);

CREATE INDEX ix_objects_source_destination_key_id ON objects (source_id, destination_object_key, id);

CREATE INDEX ix_objects_source_state_key_id ON objects (source_id, state, object_key, id);

CREATE INDEX ix_objects_transfer_progress_at ON objects (transfer_progress_at);

CREATE INDEX ix_objects_restore_requested_at ON objects (restore_requested_at);

CREATE INDEX ix_objects_multipart_upload_id ON objects (multipart_upload_id);

CREATE INDEX ix_objects_source_key_id ON objects (source_id, object_key, id);

CREATE INDEX ix_objects_audit_started_at ON objects (audit_started_at);

CREATE INDEX ix_objects_audit_progress_at ON objects (audit_progress_at);

CREATE INDEX ix_objects_source_id ON objects (source_id);

CREATE INDEX ix_objects_source_class_key_id ON objects (source_id, storage_class, object_key, id);

CREATE INDEX ix_objects_is_current_revision ON objects (is_current_revision);

CREATE INDEX ix_objects_restore_attempt_id ON objects (restore_attempt_id);

CREATE INDEX ix_objects_wave_id ON objects (wave_id);

CREATE INDEX ix_objects_restored_at ON objects (restored_at);

CREATE INDEX ix_objects_previous_object_id ON objects (previous_object_id);

CREATE INDEX ix_objects_it_archive_key_id ON objects (source_id, archive_status, object_key, id) WHERE is_current_revision = true AND storage_class = 'INTELLIGENT_TIERING';

CREATE INDEX ix_objects_restore_expires_at ON objects (restore_expires_at);

CREATE INDEX ix_objects_transferred_at ON objects (transferred_at);

CREATE INDEX ix_objects_superseded_at ON objects (superseded_at);

CREATE INDEX ix_objects_transfer_started_at ON objects (transfer_started_at);

CREATE TABLE transfer_dispatch_batches (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	wave_id BIGINT,
	task_id BIGINT,
	priority_band VARCHAR(16) NOT NULL,
	priority_score INTEGER NOT NULL,
	object_limit INTEGER NOT NULL,
	byte_limit BIGINT NOT NULL,
	object_count INTEGER NOT NULL,
	bytes_planned BIGINT NOT NULL,
	worker_target INTEGER NOT NULL,
	active_workers INTEGER NOT NULL,
	effective_worker_cap INTEGER NOT NULL,
	observed_lane_mbps FLOAT NOT NULL,
	observed_per_raiju_mbps FLOAT NOT NULL,
	observed_at TIMESTAMP WITH TIME ZONE,
	host_capacity_factor FLOAT NOT NULL,
	host_capacity_reason TEXT,
	marginal_gain_mbps FLOAT NOT NULL,
	autoscale_reason TEXT,
	state VARCHAR(24) NOT NULL,
	reason TEXT NOT NULL,
	preempted_batch_id BIGINT,
	started_at TIMESTAMP WITH TIME ZONE NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id),
	FOREIGN KEY(task_id) REFERENCES tasks (id)
);

CREATE INDEX ix_transfer_dispatch_batches_source_started ON transfer_dispatch_batches (source_id, started_at);

CREATE INDEX ix_transfer_dispatch_batches_wave_id ON transfer_dispatch_batches (wave_id);

CREATE INDEX ix_transfer_dispatch_batches_wave_started ON transfer_dispatch_batches (wave_id, started_at);

CREATE INDEX ix_transfer_dispatch_batches_started_at ON transfer_dispatch_batches (started_at);

CREATE INDEX ix_transfer_dispatch_batches_source_id ON transfer_dispatch_batches (source_id);

CREATE INDEX ix_transfer_dispatch_batches_state ON transfer_dispatch_batches (state);

CREATE INDEX ix_transfer_dispatch_batches_priority_band ON transfer_dispatch_batches (priority_band);

CREATE INDEX ix_transfer_dispatch_batches_completed_at ON transfer_dispatch_batches (completed_at);

CREATE INDEX ix_transfer_dispatch_batches_observed_at ON transfer_dispatch_batches (observed_at);

CREATE INDEX ix_transfer_dispatch_batches_preempted_batch_id ON transfer_dispatch_batches (preempted_batch_id);

CREATE INDEX ix_transfer_dispatch_batches_task_id ON transfer_dispatch_batches (task_id);

CREATE TABLE destination_validation_findings (
	object_id BIGINT NOT NULL,
	source_id INTEGER NOT NULL,
	status VARCHAR(32) NOT NULL,
	observed_size_bytes BIGINT,
	PRIMARY KEY (object_id),
	FOREIGN KEY(object_id) REFERENCES objects (id) ON DELETE CASCADE,
	FOREIGN KEY(source_id) REFERENCES sources (id) ON DELETE CASCADE
);

CREATE INDEX ix_destination_findings_source_status ON destination_validation_findings (source_id, status, object_id);

CREATE TABLE multipart_checkpoint_parts (
	object_id BIGINT NOT NULL,
	part_number INTEGER NOT NULL,
	etag VARCHAR(255) NOT NULL,
	size_bytes BIGINT NOT NULL,
	checksum_sha256 VARCHAR(256) NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (object_id, part_number),
	FOREIGN KEY(object_id) REFERENCES objects (id) ON DELETE CASCADE
);

CREATE TABLE import_pipeline_items (
	id BIGSERIAL NOT NULL,
	pipeline_run_id BIGINT NOT NULL,
	object_id BIGINT NOT NULL,
	sequence INTEGER NOT NULL,
	wave_id BIGINT,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_import_pipeline_item_object UNIQUE (pipeline_run_id, object_id),
	FOREIGN KEY(pipeline_run_id) REFERENCES dynamic_pipeline_runs (id),
	FOREIGN KEY(object_id) REFERENCES objects (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id)
);

CREATE INDEX ix_import_pipeline_items_wave_id ON import_pipeline_items (wave_id);

CREATE INDEX ix_import_pipeline_items_object_id ON import_pipeline_items (object_id);

CREATE INDEX ix_import_pipeline_items_pipeline_run_id ON import_pipeline_items (pipeline_run_id);

CREATE INDEX ix_import_pipeline_items_run_sequence ON import_pipeline_items (pipeline_run_id, sequence);

CREATE TABLE restore_object_results (
	id BIGSERIAL NOT NULL,
	attempt_id BIGINT NOT NULL,
	object_id BIGINT NOT NULL,
	task_status VARCHAR(32) NOT NULL,
	http_status INTEGER,
	error_code VARCHAR(128),
	error_message TEXT,
	report_key VARCHAR(2048),
	report_etag VARCHAR(128),
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(attempt_id) REFERENCES restore_attempts (id),
	FOREIGN KEY(object_id) REFERENCES objects (id)
);

CREATE INDEX ix_restore_object_results_object_id ON restore_object_results (object_id);

CREATE INDEX ix_restore_object_results_attempt_id ON restore_object_results (attempt_id);

CREATE TABLE transfer_queue_items (
	id BIGSERIAL NOT NULL,
	project_id BIGINT,
	source_id INTEGER NOT NULL,
	wave_id BIGINT NOT NULL,
	object_id BIGINT NOT NULL,
	size_bytes BIGINT NOT NULL,
	available_at TIMESTAMP WITH TIME ZONE NOT NULL,
	restore_expires_at TIMESTAMP WITH TIME ZONE,
	predicted_transfer_seconds FLOAT NOT NULL,
	priority_score INTEGER NOT NULL,
	priority_band VARCHAR(16) NOT NULL,
	state VARCHAR(32) NOT NULL,
	lease_token VARCHAR(64),
	lease_owner VARCHAR(128),
	lease_expires_at TIMESTAMP WITH TIME ZONE,
	attempts INTEGER NOT NULL,
	retry_at TIMESTAMP WITH TIME ZONE,
	dispatch_batch_id BIGINT,
	preemption_cooldown_until TIMESTAMP WITH TIME ZONE,
	preemption_successor_item_id BIGINT,
	preemption_requested_at TIMESTAMP WITH TIME ZONE,
	decision_reason TEXT,
	priority_details_json TEXT NOT NULL,
	last_dispatched_at TIMESTAMP WITH TIME ZONE,
	preemption_count INTEGER NOT NULL,
	transferred_at TIMESTAMP WITH TIME ZONE,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	CONSTRAINT uq_transfer_queue_wave_object UNIQUE (wave_id, object_id),
	FOREIGN KEY(project_id) REFERENCES migration_projects (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id),
	FOREIGN KEY(object_id) REFERENCES objects (id),
	FOREIGN KEY(dispatch_batch_id) REFERENCES transfer_dispatch_batches (id)
);

CREATE INDEX ix_transfer_queue_dispatch ON transfer_queue_items (source_id, state, priority_score, restore_expires_at, id);

CREATE INDEX ix_transfer_queue_items_state ON transfer_queue_items (state);

CREATE INDEX ix_transfer_queue_items_created_at ON transfer_queue_items (created_at);

CREATE INDEX ix_transfer_queue_items_lease_token ON transfer_queue_items (lease_token);

CREATE INDEX ix_transfer_queue_items_lease_expires_at ON transfer_queue_items (lease_expires_at);

CREATE INDEX ix_transfer_queue_items_source_id ON transfer_queue_items (source_id);

CREATE INDEX ix_transfer_queue_items_retry_at ON transfer_queue_items (retry_at);

CREATE INDEX ix_transfer_queue_items_wave_id ON transfer_queue_items (wave_id);

CREATE INDEX ix_transfer_queue_wave_state ON transfer_queue_items (wave_id, state, id);

CREATE INDEX ix_transfer_queue_items_dispatch_batch_id ON transfer_queue_items (dispatch_batch_id);

CREATE INDEX ix_transfer_queue_items_object_id ON transfer_queue_items (object_id);

CREATE INDEX ix_transfer_queue_items_preemption_cooldown_until ON transfer_queue_items (preemption_cooldown_until);

CREATE INDEX ix_transfer_queue_items_restore_expires_at ON transfer_queue_items (restore_expires_at);

CREATE INDEX ix_transfer_queue_items_preemption_successor_item_id ON transfer_queue_items (preemption_successor_item_id);

CREATE INDEX ix_transfer_queue_items_priority_score ON transfer_queue_items (priority_score);

CREATE INDEX ix_transfer_queue_items_preemption_requested_at ON transfer_queue_items (preemption_requested_at);

CREATE INDEX ix_transfer_queue_items_available_at ON transfer_queue_items (available_at);

CREATE INDEX ix_transfer_queue_items_last_dispatched_at ON transfer_queue_items (last_dispatched_at);

CREATE INDEX ix_transfer_queue_items_transferred_at ON transfer_queue_items (transferred_at);

CREATE INDEX ix_transfer_queue_items_priority_band ON transfer_queue_items (priority_band);

CREATE INDEX ix_transfer_queue_items_project_id ON transfer_queue_items (project_id);

CREATE TABLE discovery_changes (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	discovery_job_id BIGINT,
	object_key VARCHAR(2048) NOT NULL,
	change_type VARCHAR(32) NOT NULL,
	previous_size_bytes BIGINT,
	current_size_bytes BIGINT,
	previous_etag VARCHAR(128),
	current_etag VARCHAR(128),
	previous_version_id VARCHAR(1024),
	current_version_id VARCHAR(1024),
	previous_last_modified TIMESTAMP WITH TIME ZONE,
	current_last_modified TIMESTAMP WITH TIME ZONE,
	reprocessed_object_id BIGINT,
	reprocessed_at TIMESTAMP WITH TIME ZONE,
	detected_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(discovery_job_id) REFERENCES discovery_jobs (id),
	FOREIGN KEY(reprocessed_object_id) REFERENCES objects (id)
);

CREATE INDEX ix_discovery_changes_object_key ON discovery_changes (object_key);

CREATE INDEX ix_discovery_changes_detected_at ON discovery_changes (detected_at);

CREATE INDEX ix_discovery_changes_discovery_job_id ON discovery_changes (discovery_job_id);

CREATE INDEX ix_discovery_changes_source_detected ON discovery_changes (source_id, detected_at);

CREATE INDEX ix_discovery_changes_reprocessed_object_id ON discovery_changes (reprocessed_object_id);

CREATE INDEX ix_discovery_changes_source_id ON discovery_changes (source_id);

CREATE TABLE transfer_lane_decisions (
	id BIGSERIAL NOT NULL,
	project_id BIGINT,
	source_id INTEGER NOT NULL,
	queue_item_id BIGINT NOT NULL,
	priority_score INTEGER NOT NULL,
	reason TEXT NOT NULL,
	candidates_json TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(queue_item_id) REFERENCES transfer_queue_items (id)
);

CREATE INDEX ix_transfer_lane_decisions_created_at ON transfer_lane_decisions (created_at);

CREATE INDEX ix_transfer_lane_decisions_queue_item_id ON transfer_lane_decisions (queue_item_id);

CREATE INDEX ix_transfer_lane_decisions_source_id ON transfer_lane_decisions (source_id);

CREATE INDEX ix_transfer_lane_decisions_project_id ON transfer_lane_decisions (project_id);

CREATE TABLE transfer_lane_segments (
	id BIGSERIAL NOT NULL,
	source_id INTEGER NOT NULL,
	wave_id BIGINT NOT NULL,
	queue_item_id BIGINT NOT NULL,
	worker_slot INTEGER,
	started_at TIMESTAMP WITH TIME ZONE NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	bytes_transferred BIGINT NOT NULL,
	object_count INTEGER NOT NULL,
	entry_reason TEXT NOT NULL,
	exit_reason TEXT,
	nearest_expiry_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(source_id) REFERENCES sources (id),
	FOREIGN KEY(wave_id) REFERENCES waves (id),
	FOREIGN KEY(queue_item_id) REFERENCES transfer_queue_items (id)
);

CREATE INDEX ix_transfer_lane_segments_queue_item_id ON transfer_lane_segments (queue_item_id);

CREATE INDEX ix_transfer_lane_segments_started_at ON transfer_lane_segments (started_at);

CREATE INDEX ix_transfer_lane_segments_source_id ON transfer_lane_segments (source_id);

CREATE INDEX ix_transfer_lane_segments_wave_started ON transfer_lane_segments (wave_id, started_at);

CREATE INDEX ix_transfer_lane_segments_source_started ON transfer_lane_segments (source_id, started_at);

CREATE INDEX ix_transfer_lane_segments_completed_at ON transfer_lane_segments (completed_at);

CREATE INDEX ix_transfer_lane_segments_wave_id ON transfer_lane_segments (wave_id);

CREATE TABLE raijin_schema_revisions (
	version INTEGER NOT NULL,
	applied_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP NOT NULL,
	description TEXT NOT NULL,
	checksum VARCHAR(64),
	PRIMARY KEY (version)
);

INSERT INTO aws_connections (id, label, secret_ocid, aws_account_id, default_region, control_bucket, migration_role_arn, batch_operations_role_arn, discovery_requests_per_second, restore_poll_requests_per_second, restore_poll_concurrency, sts_endpoint_url, s3_endpoint_url, s3control_endpoint_url, s3_addressing_style, tls_ca_bundle_path, archived_at, created_at) VALUES (1, 'fixture-main21', 'test-only-no-cloud', '123456789012', 'us-east-1', 'fixture-control', '', '', 10, 10, 10, NULL, NULL, NULL, 'auto', NULL, NULL, '2026-12-05 17:00:33.357894');

SELECT setval(pg_get_serial_sequence('aws_connections','id'),1,true);

INSERT INTO maintenance_control (id, active, generation, execution_id, state, target_revision, updated_at) VALUES (1, false, 0, NULL, 'NORMAL', NULL, '2026-12-05 17:00:33');

INSERT INTO migration_projects (id, name, status, selection_policy, continuous_transfer_drain_requested, continuous_transfer_drain_requested_at, continuous_transfer_drain_completed_at, archived_at, created_at, updated_at) VALUES (1, 'Fixture main21', 'CONFIGURED', 'DEADLINE_FIRST', false, NULL, NULL, NULL, '2026-12-05 12:00:00', '2026-12-05 12:00:00');

SELECT setval(pg_get_serial_sequence('migration_projects','id'),1,true);

INSERT INTO sources (id, name, s3_bucket, s3_prefix, aws_region, aws_bucket_region, aws_connection_id, aws_connection_region_id, aws_endpoint_snapshot_json, migration_project_id, destination_bucket, destination_prefix, destination_identity_copy, transfer_strategy, status, business_priority, continuous_transfer_drain_requested, continuous_transfer_drain_requested_at, continuous_transfer_drain_completed_at, discovery_requested_at, discovery_started_at, discovery_elapsed_seconds, discovery_completed_at, discovery_error, discovery_continuation_token, discovery_prefix_index, discovery_pages_completed, discovery_objects_inserted, discovery_size_bytes, discovery_inventory_objects, discovery_storage_classes_json, last_discovery_mode, discovery_generation, archived_at, destination_validation_at, destination_observation_at, destination_validation_status, destination_missing_count, destination_size_mismatch_count, destination_metadata_mismatch_count, destination_extra_count, destination_found_count, destination_found_bytes, destination_missing_bytes, destination_size_mismatch_bytes, completion_estimate_created_at, completion_estimated_transfer_seconds, completion_estimate_json, created_at) VALUES (1, 'fixture-source', 'fixture-bucket', '', 'us-east-1', NULL, 1, NULL, '{}', 1, 'fixture-destination', '', false, 'AFTER_ALL_RESTORED', 'DISCOVERED', 999, false, NULL, NULL, NULL, NULL, 0.0, NULL, NULL, NULL, 0, 0, 0, NULL, NULL, NULL, NULL, 0, NULL, NULL, NULL, NULL, 0, 0, 0, 0, NULL, NULL, NULL, NULL, NULL, NULL, '{}', '2026-12-05 12:00:00');

SELECT setval(pg_get_serial_sequence('sources','id'),1,true);

INSERT INTO wave_creation_configurations (id, source_id, mode, pipeline_run_id, parameters_json, size_unit, revision, legacy, activated_at, created_at, updated_at) VALUES (1, 1, 'legacy', NULL, '{}', 'TB', 1, true, '2026-12-05 12:00:00', '2026-12-05 12:00:00', '2026-12-05 12:00:00');

SELECT setval(pg_get_serial_sequence('wave_creation_configurations','id'),1,true);

INSERT INTO waves (id, source_id, name, max_bytes, restore_days, restore_tier, transfer_release_policy, status, batch_job_id, batch_job_status, manifest_key, manifest_etag, last_poll_at, poll_count, pipeline_run_id, creation_configuration_id, availability_head_requests, availability_poll_elapsed_seconds, availability_throttle_retries, last_availability_poll_objects, last_availability_poll_seconds, planner_mode, predicted_transfer_seconds, prediction_samples, predicted_restore_first_seconds, predicted_restore_complete_seconds, predicted_restore_confidence_seconds, active_transfer_workers, planned_restore_at, restore_submission_deadline_at, planned_transfer_start_at, restore_observed_at, first_restore_available_at, last_restore_available_at, transfer_observed_started_at, transfer_observed_completed_at, transfer_clock_held, restore_reapproval_required, restore_reapproval_reason, restore_reapproval_detected_at, created_at) VALUES (1, 1, 'fixture-wave', 1073741824, 7, 'BULK', 'AS_OBJECTS_AVAILABLE', 'TRANSFERRED', NULL, NULL, NULL, NULL, NULL, 0, NULL, 1, 0, 0.0, 0, 0, 0.0, 'MANUAL', 0.0, 0, 0.0, 0.0, 0.0, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, false, NULL, NULL, '2026-12-05 12:00:00');

SELECT setval(pg_get_serial_sequence('waves','id'),1,true);

INSERT INTO objects (id, source_id, is_current_revision, previous_object_id, superseded_at, object_key, destination_object_key, version_id, size_bytes, etag, storage_class, archive_status, last_modified, metadata_json, tags_json, source_checksum, destination_checksum, checksum_algorithm, restore_requested_at, restore_attempt_id, restored_at, restore_expires_at, transferred_at, transfer_started_at, transfer_elapsed_seconds, planned_transfer_seconds, transfer_progress_bytes, transfer_progress_at, transfer_rate_mbps, delivery_integrity_algorithm, delivery_integrity_checksum, delivery_integrity_status, delivery_integrity_verified_at, multipart_upload_id, multipart_part_size, multipart_parts_json, multipart_updated_at, audit_started_at, audit_progress_bytes, audit_progress_at, audit_rate_mbps, integrity_verified_at, integrity_error, state, wave_id) VALUES (1, 1, true, NULL, NULL, 'fixture-object', '', NULL, 722, NULL, 'STANDARD', NULL, NULL, '{"fixture":"main21"}', '{}', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0.0, 0.0, 0, NULL, 0.0, NULL, NULL, 'OCI_ACCEPTED', NULL, NULL, NULL, '{}', NULL, NULL, 0, NULL, 0.0, NULL, NULL, 'TRANSFERRED', 1);

SELECT setval(pg_get_serial_sequence('objects','id'),1,true);

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (1, '2026-12-05 17:00:33', 'Initial versioned Raijin production control-plane schema', '2911e11d002d7d9f6bf72219178a97275c0589d82c2158fefacb0302e7dc902c');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (2, '2026-12-05 17:00:33', 'Add append-only production schema metadata', '6f9a9134291e435951c869f071f54e1d18cb708bcce03b18416d5ebc21263f15');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (3, '2026-12-05 17:00:33', 'Add immutable checksums to production schema revision history', 'a13e4d0982a78c0259bfbb86c84ebfd17fe5933da74f63034c6c7d6519c35e7d');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (4, '2026-12-05 17:00:33', 'Add durable import-driven continuous pipeline items', 'b43c5bd1d4371da79bf5dcddc915fea9039ddd2c78a9de37955c73756bbdb89d');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (5, '2026-12-05 17:00:33', 'Store encrypted OCI diagnostic bundle PAR', '1043faeaf57db273494b6588911af30767c49d5cb7f8c38870e406f3f860fb3c');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (6, '2026-12-05 17:00:33', 'Store OCI diagnostic bundle PAR prefix', '8344880fddb8e792bd1f7c81e36cff90a2c329bc0f10543815badd6549828d9c');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (7, '2026-12-05 17:00:33', 'Store S3 Intelligent-Tiering archive access status', '29da17d7a5a78181696d71f0cd938c8a48bf6126e256d67bb659f2763ae84877');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (8, '2026-12-05 17:00:33', 'Store latest sanitized AWS permission report per migration project', '1eaf825d921bdb5f106728442406b608a4511e492f7b2fef46c64c81b5ba30fd');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (9, '2026-12-05 17:00:33', 'Add AWS connection regional profiles and persisted role configuration', '86ec25069f7f3e92eeeb0c3778cefcdac2d0f022dde9c977c602063144f9c0ab');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (10, '2026-12-05 17:00:33', 'Allow discovery job modes longer than 32 characters', '3d93e4954eeb0968609e7361094c4fe3008db758a1f6263d87507c12ac4702fc');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (11, '2026-12-05 17:00:33', 'Persist discovery checkpoint bytes and current prefix', '51376a3501e83925bf35e1290e7cf94178bbf635d8d11bdf62b3c93ff5e88089');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (12, '2026-12-05 17:00:33', 'Persist targeted discovery candidate total and processing start for bounded ETA', 'a7c62fe2a3d6be646f4fc027153f62b579daca8c8211761da5502e82d1fe860a');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (13, '2026-12-05 17:00:33', 'Count durable task failures separately from task claims', '684deb2813f7cc2686d0a27a6247820df9c40076a38c98c6496973581329b532');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (14, '2026-12-05 17:00:33', 'Store object-level OCI reconciliation exceptions for current inventories', '7bd94798682391346e211751a2b2ea8021d233658cd16ca41bc92431d0f23959');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (15, '2026-12-05 17:00:33', 'Preserve immutable AWS permission report snapshots per validation execution', 'ed8c32def5bb8f6d5fafdca3521c4f5102a8fc731d57a6a4d3c352a8779a60ce');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (16, '2026-12-05 17:00:33', 'Preserve failed import wave evidence and idempotent successor pipeline recovery', 'c4083c8318a19a91ef2d20328f9ea56bdf063ff74a30774da8b469d23eff5276');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (17, '2026-12-05 17:00:33', 'Cache completed source inventory counts and storage-class totals for bounded console reads', '06bca3c6531c7022c5be5c7304adffb072037909ae06effc62d7e3237bb0125e');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (18, '2026-12-05 17:00:33', 'Run legacy destination routing and transfer project backfills once before API startup', 'efcffb1d0199b777f49e30184234be5da548d314be0458054632c0ece4f28dc2');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (19, '2026-12-05 17:00:33', 'Add persistent maintenance barrier, executor acknowledgements and operation registry', '6690404e7b07584806ba437bf75473fcd67db0abb4036a637a113c39d7f44b81');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (20, '2026-12-05 17:00:33', 'Persist scoped AWS STS authentication blocks with explicit validated administrative unlock', '24bbd5d1524962fe2be3163975a69b307404aca2aea8c2a9227e59083ec92ed3');

INSERT INTO raijin_schema_revisions (version, applied_at, description, checksum) VALUES (21, '2026-12-05 17:00:33', 'Persist source wave configurations, serial pipeline admission and generation completion', '818809036cd6d17dd297d3711b976ef020dc28a7e9160d87f2cad5503f7e5a6f');
