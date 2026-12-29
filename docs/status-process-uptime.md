# Status process uptime

Branch/worktree: feature/status-process-uptime, .worktrees/status-process-uptime.
Scope: change the existing Status card, not the transfer/maintenance protocol.

- [x] Reuse host container observations and actual PostgreSQL postmaster start.
  Collect runtime/timer active clocks in one bounded systemd call, off HTTP.
- [x] Read only a bounded prepared envelope in the existing platform feed.
- [x] Format y/d/h/m/s, using 365-day years and retaining lower zero units.
- [x] Show a per-component list, distinguish unit active time from process time,
  retain authenticated web restart audit, and freeze stale counters.
- [x] Verify live ticking, restart isolation, both locales and narrow layouts.

No extra browser/API poll per component, process list/arguments/environment
inspection, cloud access, database migration or production deployment.
Publication to main has not been requested for this new UI task.

The existing platform-status feed also carries the live API clock, independent
of migration aggregates and their ETags. Confirmed later container restarts or
stops overrule old API samples. Redraws/language changes never extend freshness.
The PostgreSQL clock requires actual postmaster evidence; loss of that probe
freezes the previous clock rather than reverting to an older container start.
Unknown starts remain unknown, including Podman's uninitialized year-0001 time.

Validation:
- Process clocks/startup/profile tests: 37 passed.
- Chromium health-panel and uptime regressions: 35 passed.
- Final focused Chromium recheck: seven passed.
- Existing static Status/activity layout contracts: two passed.
- Real full-page layout verified at 320, 430, 768, 1024, 1101 and 1467 px,
  including year-long values, both locales, restart popups and no overflow.
- Python compilation, stdlib-host Python 3.6 syntax and JavaScript checks passed.
- A broader contract run had 340 passes and two existing failures. Both were
  reproduced unchanged on base 10a02a03:
  test_remote_discovery_has_a_durable_observable_queue_and_adaptive_throttle
  (legacy source-text assertion), and
  test_postgres_claims_lock_only_non_nullable_task_and_discovery_tables
  (CaptureSession lacks execute for the existing Express artifact lookup).
  Neither unrelated contract nor business behavior was changed here.

Reports and a simulated-data screenshot are kept under ignored .pytest_cache/.
The full CI suite is not claimed. This branch is ready for review/publication;
no remote branch/main push or production update is included.
