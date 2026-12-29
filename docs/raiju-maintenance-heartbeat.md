# Raiju maintenance liveness and workload follow-up

Tracking: RAIJU-MAINTENANCE-LIVENESS.
Branch/worktree: fix/raiju-maintenance-heartbeat, .worktrees/raiju-maintenance-heartbeat.

- [x] Identify the stale timestamp: guarded_worker writes participation only
  at admission/final acknowledgement; a continuous Raiju unit can last hours.
- [x] Add a cooperative 15-second pulse at lane lease-renewal boundaries,
  committed with that turn. No timer, new connection, lease, admission,
  participant generation/state transition or operation reclamation.
- [x] Guard the exact operation/process/component/protocol/generation.
  Skip locked participants, retain the global maintenance barrier and only
  acknowledge HELD after the admitted operation really finishes.
- [x] Reassess source #29 and wave counters against e9531cdb. Paused-only
  pipelines are already excluded before history reads and again by the domain
  helper. No pause is cleared and no production data is rewritten.
- [x] Align the small-wave queue fallback with the existing (wave_id,state,id)
  index and exclude terminal history; retain the 2,000 active-row envelope.
- [x] Test SQLite/PostgreSQL liveness, barriers, rollback, owner replacement,
  locked rows and long-running dispatcher integration.
- [x] Verify release/schema for main publication.

Delivery target: main. Publication is complete when this revision is contained
in origin/main; production deployment is not part of this delivery.

The provided maintenance evidence corroborates the code diagnosis: Raiju's
last_seen_at is within one millisecond of its same-process, same-generation
operation start, nearly six hours before bundle capture. A fresh pulse proves
that the coordinator committed a turn, not that bytes advanced or that a safe
maintenance checkpoint was acknowledged.

The last provided bundle predates release e9531cdb. It cannot demonstrate
post-update performance or the current state of source #29. After deployment,
compare fresh like-for-like windows: no replan attempts for paused-only runs,
history read duration/age/reasons, source-wave-statistics timeout frequency,
point freshness/coverage and Raiju BUSY last_seen_at alongside durable leases.
Large-wave points still wait for covered prepared data rather than scanning raw
inventory. No UI reader promotion, larger SQL/work_mem limit, cloud/production
operation or weakened restore gate is included.

Completed local checks:
- Heartbeat and wave-statistics regressions: 35 passed, one SQLite skip.
- Real dispatcher with mocked providers: four PostgreSQL scenarios passed,
  four SQLite concurrency skips.
- Paused-only planning and legitimate reentry: 11 passed.
- General maintenance/admission/recovery suite: 110 passed.
- Total targeted regressions: 160 passed, five expected SQLite skips.
- Python compilation, JavaScript syntax, release schema and whitespace checks
  passed. The full CI suite is not claimed.
Reports are persisted under ignored .pytest_cache/*.xml.
