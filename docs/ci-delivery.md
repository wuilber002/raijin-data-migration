# CI delivery policy

Develop on a separate branch and run the local checks in AGENTS.md.
When publication is authorized, fast-forward main directly without waiting
for a PR or remote Validate. Keep GitHub Actions running asynchronously.
Respect branch protection and report local checks separately from remote CI.
Only report CI success for a successful run on the exact published SHA.

- FAST checks notes, schema, JS, compilation, imports, manifest, locale,
  update readiness and the selector itself. Target: 1–3 minutes.
- TARGETED runs up to three groups in parallel with applicable Terraform checks.
  Changed test modules run directly; shared or unknown code adds contract tests.
  Maintain GROUPS and RULES in scripts/ci_plan.py as modules change.
  Targets: five minutes routine, ten for high risk. These are not guarantees.
- Full regression is independent: critical pushes, hourly consolidation at
  minute 37 UTC, nightly at 04:17 UTC, or manual dispatch. Six disjoint file
  groups run the legacy Python suite, not a substitute for a live PostgreSQL
  or browser acceptance environment. Optional fixtures retain their prerequisites.
  Browser tests selected by TARGETED opt into Chromium.
- Compare reports only from complete batches. Repeated failures still fail.
  Check the first failing case against its parent on the same runtime. Record
  SHA, failing node, reproduction, owner and acceptance before classifying
  noncritical historical failures. Stop further releases on confirmed new
  critical failures (data loss, authentication, restore, dispatch, migration
  or update safety). Fix in a branch and rerun before resuming.
- Inspect workflow summaries and seven-day JUnit artifacts. Review the slowest
  cases and rebalance groups from measured timings if size-based estimates skew.
  The first run has no baseline. No workflow changes the VM or deploys code.

## Local reproduction

Set BASE_REV and HEAD_REV to the complete revisions. Use GITHUB_EVENT_NAME=pull_request
for a three-dot diff. Run the FAST commands in .github/workflows/validate.yml,
then run GITHUB_OUTPUT=/dev/stdout python3 scripts/ci_plan.py plan.
Run python3 scripts/ci_plan.py target --index N for each emitted index in an
isolated environment (browser groups install Playwright); use full with indices
0 through 5 for regression. Each process writes results.xml in its working
directory, so keep parallel workers isolated. Check Terraform when selected.
