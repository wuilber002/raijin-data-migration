# Raijin UI localization audit

Track small releases here. A catalog match is not a runtime check. Use the
production markup and the browser fixtures for both directions, including
open hints, partially entered values and API-backed updates. Do not translate
customer data, IDs, storage classes, protocol codes or log contents.

| Surface | Progress | Evidence / remaining scope |
| --- | --- | --- |
| Wave monitoring controls | Checked | Shared compact pager, 390/1440 px, EN/PT, direct jumps, pending and failed reads. See test_restore_monitor_browser.py. |
| Header, Status and Queue | In review | Static labels, field hints and loading states in test_console_locale_audit_browser.py. Review generated panels separately. |
| Queue transfer and file histories | Checked | test_console_locale_audit_browser.py checks both charts in EN/PT with real catalogs, live switches during load and after a failed refresh, keyboard selection, numbers, singular counts, partial intervals, warnings and no extra API calls. test_transfer_history_browser.py covers delayed responses, empty and invalid data, navigation and focus. |
| Operational settings, AWS, OCI and cost | In review | Static operational labels, 19 hints and dialog headings covered. Check dynamic validation and confirmation separately. |
| Migrations | In review | Static project and source controls, pipeline history, inventory filters, report headings and task controls. Check dynamic creation, reports, exports, audit and recovery. |
| Sign-in | Checked | test_console_export_login_browser.py loads the served document with no console session. Covers live language switching, password visibility and keyboard hint, required fields, password change and reuse, challenge, enrollment, recovery codes, protected returns and update overlay. The two catalogs are filtered once per process; no extra API calls or access to protected asset routes. |
| User menu, profile and MFA | Checked | test_console_locale_audit_browser.py covers live language switching on the served shell with the account controller, field errors, last-use dates, the authenticator limit popup, setup and recovery. The existing two-item list is reformatted in place; no profile refetch or repeat enrollment. test_console_sessions_browser.py covers closing while reads are pending. |
| User administration | Checked | test_console_locale_audit_browser.py and test_action_menu_browser.py cover role codes, unsaved changes, action menus, protected users, create/edit/reset and deletion prompts. Language switches preserve credentials and names without replaying requests. |
| Session administration | Checked | Status summary and settings tabs, history, expiry, eight revocation reasons, dates, roles and restricted actions. test_console_locale_audit_browser.py switches languages during a delayed revocation and after failure; test_console_sessions_browser.py covers paging, pending reads and keyboard focus. |
| Authentication audit | Checked | test_console_locale_audit_browser.py covers applied vs draft filters, email actors, language changes during a pending read, escaped target names, codes, dates, invalid filters and empty results. test_frontend_contract.py checks both catalogs against the event codes emitted by the API, including P0. |
| Security alerts | Checked | test_console_locale_audit_browser.py checks localized counts, retained alerts after failure, keyboard focus, popup labels, dismissal and navigation to audit filters. test_console_sessions_browser.py covers coalescing, delayed reads, recovery and partial responses. |
| General settings | In review | test_console_locale_audit_browser.py covers password history, Queue timeline, IP options, unsaved fields, the endpoint confirmation phrase, rejected and accepted simulated requests and redirect countdown. test_console_sessions_browser.py covers late reads and network failures. Check shared delayed and stale reader notices separately. |
| Application logs and diagnostic bundle | Checked | test_console_locale_audit_browser.py switches EN/PT without replacing raw logs, losing the PAR prefix or repeating requests. Covers empty results, collection conflicts, HTTP rejection and the save-only action. test_console_panel_reads_browser.py and test_diagnostic_telemetry_browser.py cover polling, telemetry selection, upload and clipboard messages. |
| Standalone diagnostics | In review | test_diagnostics_browser.py covers live changes during collection, fallback when catalogs fail, replacement of the PAR and retry. Review remaining host errors. |
| Operational dialogs | Pending | Backups, updates, maintenance, notifications and About. |
| Dynamic panels and cross-cutting controls | Pending | Status, queue, generated dialogs, menus, tables, chart labels, dates, counts and error paths. |
