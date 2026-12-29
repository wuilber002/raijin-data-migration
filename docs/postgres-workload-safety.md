# PostgreSQL workload safety delivery

Tracking: POSTGRES-ADAPTIVE-WORKLOAD.
Branch: fix/postgres-adaptive-workload-safety-delivery.
Persistent worktree: .worktrees/postgres-adaptive-workload-safety-delivery.
Do not use the dirty primary worktree or ephemeral /tmp predecessors.

- [x] Exclude paused/terminal-only runs from controller source selection and
  recheck eligibility before historical reads.
- [x] Read-only independent history snapshot, 20-second between-query budget,
  at most three seconds per SQL statement (respect stricter operator limits).
  Keep the existing 30-second evidence and five-second publication fences.
  Back off 30–300 seconds on repeated unchanged history failures.
- [x] Retain sustained pressure signals from the preceding hour through idle
  backup/drain time, requiring fresh current headroom and database identity.
  Keep existing resource caps, DBA overrides, rollback marker and host reserves.
- [x] Replace unbounded wave statistics with covered prepared counters and a
  complete fallback capped at 2,000 objects/queue rows; preserve last good data.
- [x] Recreate regression coverage; run isolated SQLite and PostgreSQL tests.
- [x] Validate release notes/schema for main publication.

Delivery target: main. Publication is complete only when this revision is
contained in origin/main; no production deployment is included.

No production deployment, cloud operations, UI reader promotion or changes to
P0/restore admission are authorized by this delivery. No global work_mem/SQL
timeout increases, WAL/fsync changes or automatic restarts.
The general UI localization audit remains paused.

Two prior sessions lost ephemeral /tmp worktrees before publication. Their
uncommitted changes were not published. This persistent worktree is the only
continuation of this delivery; acceptance tests were rerun here.

Validation completed locally:

- Workload, statistics, adaptive tuning and forecast/concurrency suite:
  85 passed, 26 skipped.
- Controller, source-lock boundaries, host resources and diagnostics suite:
  122 passed, 18 skipped.
- Additional final read-budget tests: two passed, two SQLite skips.
- Final applied-versus-raw expiry/timing comparison: one passed.
- Skips above are the SQLite variants of PostgreSQL-specific lock/snapshot
  proofs; the corresponding real local PostgreSQL variants ran successfully.
- JavaScript syntax (21 inline scripts plus first-party assets), Python
  compilation, release trailers, release schema and diff whitespace passed.

These are targeted regressions, not a claim that the entire CI suite ran.
Reports remain in ignored .pytest_cache/*.xml for interruption recovery.

Implementation is committed locally. Timestamp probes use existing wave/time
indexes without an extra ID sort: equal deadlines need no identity ordering.
No expensive fallback is triggered when an expiry/completion is outside the
bounded page; the previous point remains stale instead.

Offline replay at bundle capture time: 120 host samples, 50 valid windows,
cpu=false, memory=true, vacuum=true, analyze=true. This is not a live policy
decision; the controlled update must reevaluate fresh observations.
