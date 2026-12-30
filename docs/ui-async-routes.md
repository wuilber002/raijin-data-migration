# Contrato HTTP das leituras da console

Rotas FastAPI em `/api/`: GET, HEAD e outros métodos que declaram
`managed_read`. Inclui downloads, streams e rotas internas. Os POST gerenciados
são a prévia de importação e os totais por configuração. A lista não autoriza
repetir mutações ou abrir streams automaticamente.

A coluna de opções reflete parâmetros de consulta declarados, não o caminho
executado. Um traço não implica consulta cara nem ausência de proteção.
O uso pela interface, projeções, limites e SSE são tratados separadamente
no [inventário por área](ui-async-inventory.md). Não há acesso ao banco
ou requisição por rota para montar a lista.

Para revisar diferenças, execute em ambiente de teste na raiz do projeto:
`DATABASE_URL=sqlite:// POSTGRES_PASSWORD_FILE=/dev/null PYTHONPATH=. python3 tests/test_ui_async_route_inventory.py`.
Confira o consumidor e o fallback antes de atualizar as linhas abaixo.
Classifique cada método e caminho uma única vez na
[matriz de contextos](ui-async-read-matrix.md).

| Método e caminho | Opções de leitura | Função |
| --- | --- | --- |
| `GET /api/active-operations` | managed_read | `app.main.active_operations` |
| `GET /api/activity-refresh-settings` | — | `app.main.get_activity_refresh_settings` |
| `GET /api/admin/active-sessions` | managed_read | `app.main.console_active_sessions` |
| `GET /api/admin/application-logs/download` | — | `app.main.console_download_application_logs` |
| `GET /api/admin/application-logs` | — | `app.main.console_get_application_logs` |
| `GET /api/admin/auth-audit` | managed_read | `app.main.console_auth_audit` |
| `GET /api/admin/auth-security-summary` | managed_read | `app.main.console_auth_security_summary_view` |
| `GET /api/admin/auth-settings` | — | `app.main.console_get_auth_settings` |
| `GET /api/admin/aws-connections/{connection_id}/regions/{region_id}/s3-endpoint-rollout` | — | `app.main.preview_s3_endpoint_rollout` |
| `GET /api/admin/console-read-models` | — | `app.main.console_read_models_status` |
| `GET /api/admin/diagnostic-bundle` | — | `app.main.diagnostic_bundle_status` |
| `GET /api/admin/executive-automation/preview` | — | `app.executive_automation_http.preview` |
| `GET /api/admin/executive-automation` | — | `app.executive_automation_http.status` |
| `GET /api/admin/executive-report-configurations/projects` | managed_read | `app.executive_report_http.catalog` |
| `GET /api/admin/executive-report-configurations/{identity}/download` | — | `app.executive_report_http.download` |
| `GET /api/admin/executive-report-configurations` | managed_read | `app.executive_report_http.configurations` |
| `GET /api/admin/maintenance/preview` | — | `app.main.preview_maintenance` |
| `GET /api/admin/postgres-backup/buckets` | managed_read | `app.backup_config_http.buckets` |
| `GET /api/admin/postgres-backup/configuration` | managed_read | `app.backup_config_http.configuration` |
| `GET /api/admin/sessions/history` | managed_read | `app.main.console_session_history` |
| `GET /api/admin/sessions` | managed_read | `app.main.console_list_sessions` |
| `GET /api/admin/updates/backup-progress` | — | `app.main.console_update_backup_progress` |
| `GET /api/admin/updates/checkpoints` | — | `app.main.console_update_checkpoints` |
| `GET /api/admin/updates/release-notes` | — | `app.main.console_last_update_notes` |
| `GET /api/admin/updates/stream` | — | `app.main.console_stream_update_state` |
| `GET /api/admin/updates` | — | `app.main.console_get_update_state` |
| `GET /api/admin/users` | managed_read | `app.main.console_list_users` |
| `GET /api/admin/web-bind/addresses` | — | `app.main.console_get_web_bind_addresses` |
| `GET /api/admin/web-bind` | managed_read | `app.main.console_get_web_bind` |
| `GET /api/auth/me` | — | `app.main.console_auth_me` |
| `GET /api/auth/mfa/enrollment/qr` | — | `app.main.console_mfa_enrollment_qr` |
| `GET /api/auth/profile` | — | `app.main.console_get_profile` |
| `GET /api/aws-connections/region-catalog` | managed_read | `app.main.get_aws_region_catalog` |
| `GET /api/aws-connections/{connection_id}/auth-blocks` | managed_read | `app.main.preview_aws_auth_blocks` |
| `GET /api/aws-connections/{connection_id}/configuration` | — | `app.main.get_aws_connection_configuration` |
| `GET /api/aws-connections/{connection_id}/cost-pricing` | — | `app.main.get_cost_pricing` |
| `GET /api/aws-connections/{connection_id}/operational-limits` | — | `app.main.get_aws_connection_operational_limits` |
| `GET /api/aws-connections/{connection_id}/permission-template` | — | `app.main.get_aws_connection_permission_template` |
| `GET /api/aws-connections/{connection_id}/regions` | managed_read | `app.main.list_aws_connection_regions` |
| `GET /api/aws-connections/{connection_id}/roles` | managed_read | `app.main.get_aws_connection_roles` |
| `GET /api/aws-connections` | managed_read | `app.main.list_aws_connections` |
| `GET /api/aws-secrets` | managed_read | `app.main.list_aws_secret_cache` |
| `GET /api/console-exports/capabilities` | managed_read | `app.console_export_http.capabilities` |
| `GET /api/console-exports/{identity}/download` | — | `app.console_export_http.download` |
| `GET /api/console-exports/{identity}` | managed_read | `app.console_export_http.status` |
| `GET /api/console-exports` | managed_read | `app.console_export_http.listing` |
| `GET /api/deep-audits` | managed_read | `app.main.deep_audits` |
| `GET /api/discovery-queue` | managed_read | `app.main.discovery_queue` |
| `GET /api/events.csv` | — | `app.main.export_events` |
| `GET /api/events` | managed_read | `app.main.list_events` |
| `GET /api/executive-export-settings` | — | `app.executive_export_http.settings` |
| `GET /api/executive-exports/{job_id}/download` | — | `app.executive_export_http.download` |
| `GET /api/executive-exports/{job_id}` | — | `app.executive_export_http.status` |
| `GET /api/flight-board/availability` | — | `app.main.flight_board_availability` |
| `GET /api/flight-board` | managed_read, published_only | `app.main.flight_board` |
| `GET /api/global-aws-pricing` | — | `app.main.get_global_aws_pricing` |
| `GET /api/maintenance` | — | `app.main.get_maintenance_status` |
| `GET /api/migration-projects/{project_id}/archive-preview` | managed_read | `app.main.project_archive_preview` |
| `GET /api/migration-projects/{project_id}/aws-operational-certifications/{wave_id}/stream` | — | `app.main.stream_aws_operational_certification` |
| `GET /api/migration-projects/{project_id}/aws-operational-certifications/{wave_id}` | — | `app.main.get_aws_operational_certification` |
| `GET /api/migration-projects/{project_id}/aws-permission-batches/{batch_id}/stream` | — | `app.main.stream_aws_permission_batch` |
| `GET /api/migration-projects/{project_id}/aws-permission-batches/{batch_id}` | — | `app.main.get_aws_permission_batch` |
| `GET /api/migration-projects/{project_id}/aws-permission-probes/{job_id}/stream` | — | `app.main.stream_aws_permission_probe` |
| `GET /api/migration-projects/{project_id}/aws-permission-probes/{job_id}` | — | `app.main.get_aws_permission_probe` |
| `GET /api/migration-projects/{project_id}/aws-permission-probes` | — | `app.main.list_aws_permission_probes` |
| `GET /api/migration-projects/{project_id}/aws-permissions-preview` | managed_read | `app.main.preview_aws_permission_report` |
| `GET /api/migration-projects/{project_id}/aws-permissions-report/runs/{run_id}` | — | `app.main.get_migration_project_aws_permission_report_run` |
| `GET /api/migration-projects/{project_id}/aws-permissions-report/runs` | — | `app.main.list_migration_project_aws_permission_report_runs` |
| `GET /api/migration-projects/{project_id}/aws-permissions-report` | managed_read | `app.main.get_migration_project_aws_permissions_report` |
| `GET /api/migration-projects/{project_id}/aws-permissions-template` | — | `app.main.get_migration_project_aws_permission_template` |
| `GET /api/migration-projects/{project_id}/closure-preview.pdf` | — | `app.main.migration_project_closure_preview_pdf` |
| `GET /api/migration-projects/{project_id}/closure-preview` | managed_read | `app.main.migration_project_closure_preview` |
| `GET /api/migration-projects/{project_id}/closure-reports/{report_id}/package` | — | `app.main.download_project_closure_package` |
| `GET /api/migration-projects/{project_id}/closure-reports/{report_id}/pdf` | — | `app.main.download_project_closure_pdf` |
| `GET /api/migration-projects/{project_id}/closure-reports/{report_id}` | — | `app.main.get_project_closure_report` |
| `GET /api/migration-projects/{project_id}/closure-reports` | — | `app.main.list_project_closure_reports` |
| `GET /api/migration-projects/{project_id}/executive-exports` | — | `app.executive_export_http.history` |
| `GET /api/migration-projects/{project_id}/executive-summary.csv` | — | `app.main.export_migration_project_executive_summary` |
| `GET /api/migration-projects/{project_id}/executive-summary` | — | `app.main.migration_project_executive_summary` |
| `GET /api/migration-projects/{project_id}/inventory.csv` | — | `app.main.export_migration_project_inventory` |
| `GET /api/migration-projects/{project_id}/lane-decisions` | — | `app.main.migration_project_lane_decisions` |
| `GET /api/migration-projects/{project_id}/summary` | managed_read | `app.main.migration_project_report` |
| `GET /api/migration-projects/{project_id}/wave-groups` | — | `app.main.migration_project_wave_groups` |
| `GET /api/migration-projects/{project_id}/waves` | managed_read | `app.main.list_project_waves` |
| `GET /api/migration-projects` | managed_read | `app.main.list_migration_projects` |
| `GET /api/objects/{object_id}` | — | `app.main.object_detail` |
| `GET /api/observability/details/{indicator}` | managed_read | `app.main.observability_details` |
| `GET /api/observability/text/{kind}/{identity}` | — | `app.main.observability_text` |
| `GET /api/observability` | managed_read | `app.main.observability` |
| `GET /api/oci/buckets` | managed_read | `app.main.list_oci_bucket_cache` |
| `GET /api/oci/iam-preflight` | — | `app.main.oci_iam_preflight` |
| `GET /api/operational-alerts` | managed_read | `app.main.operational_alerts` |
| `GET /api/operations` | managed_read | `app.main.operations_route` |
| `GET /api/pipeline-runs/{run_id}/recovery-preview` | managed_read | `app.main.import_pipeline_recovery_preview` |
| `GET /api/platform/status` | — | `app.main.platform_status` |
| `GET /api/readiness` | — | `app.main.oci_readiness` |
| `GET /api/restore-monitor` | managed_read | `app.main.restore_monitor` |
| `GET /api/settings` | — | `app.main.get_settings` |
| `GET /api/sources/{source_id}/completion-statistics/text` | — | `app.main.source_completion_text_part` |
| `GET /api/sources/{source_id}/completion-statistics` | managed_read | `app.main.source_completion_report` |
| `GET /api/sources/{source_id}/cost-estimate` | managed_read | `app.main.get_source_cost_estimate` |
| `GET /api/sources/{source_id}/deep-audit-preview` | managed_read | `app.main.source_deep_audit_preview` |
| `GET /api/sources/{source_id}/discovery-changes` | managed_read | `app.main.source_discovery_changes` |
| `GET /api/sources/{source_id}/inventory.csv` | — | `app.main.export_inventory` |
| `GET /api/sources/{source_id}/inventory` | managed_read | `app.main.list_inventory` |
| `GET /api/sources/{source_id}/pipeline-history` | managed_read | `app.main.source_pipeline_history` |
| `GET /api/sources/{source_id}/pipeline-runs/{run_id}/launch` | — | `app.main.pipeline_launch_status` |
| `GET /api/sources/{source_id}/project-move-eligibility` | managed_read | `app.main.get_source_project_move_eligibility` |
| `GET /api/sources/{source_id}/report.csv` | — | `app.main.source_report_csv` |
| `GET /api/sources/{source_id}/report` | — | `app.main.source_report` |
| `GET /api/sources/{source_id}/summary` | managed_read | `app.main.source_summary` |
| `GET /api/sources/{source_id}/throughput-samples` | managed_read | `app.main.source_throughput_samples` |
| `GET /api/sources/{source_id}/wave-configurations/{configuration_id}/waves` | managed_read | `app.main.configuration_waves` |
| `GET /api/sources/{source_id}/wave-configurations` | managed_read | `app.main.list_wave_configurations` |
| `GET /api/sources/{source_id}/waves/dynamic-preview` | managed_read | `app.main.preview_dynamic_waves` |
| `GET /api/sources/{source_id}/waves/heads` | — | `app.main.list_wave_heads` |
| `GET /api/sources/{source_id}/waves/import-discovery/{draft_id}` | — | `app.main.import_discovery_status` |
| `GET /api/sources/{source_id}/waves/missing-reports/{report_id}.csv` | — | `app.main.download_import_missing_report` |
| `GET /api/sources/{source_id}/waves/prefix-suggestions` | — | `app.main.pipeline_suggestions` |
| `GET /api/sources/{source_id}/waves/preview` | managed_read | `app.main.preview_automatic_waves` |
| `GET /api/sources/{source_id}/waves` | managed_read, published_only | `app.main.list_waves` |
| `GET /api/sources` | managed_read | `app.main.list_sources` |
| `GET /api/stream/operations` | — | `app.main.stream_operational_changes` |
| `GET /api/task-details/{task_id}` | managed_read | `app.main.task_details` |
| `GET /api/tasks.csv` | — | `app.main.export_tasks` |
| `GET /api/tasks` | managed_read | `app.main.list_tasks` |
| `GET /api/transfer-file-history` | managed_read | `app.main.transfer_file_history` |
| `GET /api/transfer-queue/retries` | — | `app.main.transfer_queue_retries` |
| `GET /api/transfer-queue` | managed_read | `app.main.transfer_queue` |
| `GET /api/transfer-rate-hour` | — | `app.main.transfer_rate_hour` |
| `GET /api/transfer-throughput-history/current` | — | `app.main.current_transfer_frame` |
| `GET /api/transfer-throughput-history` | managed_read | `app.main.transfer_throughput_history` |
| `GET /api/update-readiness` | — | `app.main.console_update_readiness` |
| `GET /api/waves/{wave_id}/copy-retry-preview` | managed_read | `app.main.copy_retry_preview` |
| `GET /api/waves/{wave_id}/cost-estimate` | managed_read | `app.main.get_wave_cost_estimate` |
| `GET /api/waves/{wave_id}/deep-audit-preview` | managed_read | `app.main.deep_audit_preview` |
| `GET /api/waves/{wave_id}/manifest.csv` | — | `app.main.wave_manifest` |
| `GET /api/waves/{wave_id}/objects` | managed_read | `app.main.wave_objects` |
| `GET /api/waves/{wave_id}/report/archive/file` | — | `app.main.wave_archived_report_file` |
| `GET /api/waves/{wave_id}/report/archive/page` | managed_read | `app.main.wave_archived_report_page` |
| `GET /api/waves/{wave_id}/report/failures/file` | — | `app.main.wave_failure_report_file` |
| `GET /api/waves/{wave_id}/report/failures/page` | managed_read | `app.main.wave_failure_report_page` |
| `GET /api/waves/{wave_id}/report/history/{kind}` | — | `app.main.wave_report_history_page` |
| `GET /api/waves/{wave_id}/report/text/{kind}/{identity}/{field}` | — | `app.main.wave_report_text_chunk` |
| `GET /api/waves/{wave_id}/report` | managed_read | `app.main.wave_report` |
| `GET /api/waves/{wave_id}/reprocess-preview` | managed_read | `app.main.reprocess_preview` |
| `GET /api/waves/{wave_id}/restore-attempts/{attempt_id}/diagnosis` | — | `app.main.wave_restore_attempt_diagnosis` |
| `GET /api/waves/{wave_id}/restore-attempts/{attempt_id}/reasons` | managed_read | `app.main.wave_restore_reason_page` |
| `HEAD /api/console-exports/{identity}/download` | — | `app.console_export_http.download` |
| `HEAD /api/executive-exports/{job_id}/download` | — | `app.executive_export_http.download` |
| `POST /api/sources/{source_id}/wave-configurations/{configuration_id}/data-totals` | managed_read | `app.main.calculate_wave_configuration_totals` |
| `POST /api/sources/{source_id}/waves/prioritized-import/preview` | managed_read | `app.main.preview_prioritized_wave_import` |
