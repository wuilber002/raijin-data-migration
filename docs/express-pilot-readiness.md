# Express P0 pilot readiness

> Historical reference only. Schema 178 retires this pilot. Do not use these
> activation instructions. Use the [continuous pipeline](express-continuous-pipeline-plan.md).

**Decision: no live approval by default.** Keep `PILOT_ENABLED = False`.
OCI evidence verifies an acknowledged commit whose receipt the test discarded;
it does not resolve an operation still in flight. The legacy build flag
does not describe UI authorizations. In the diagnostic bundle, check
`runtime.json` → `express_ui_single_file` for the UI capability and
`express_grants` for preparation and dispatch decisions. An unrevoked
decision alone does not prove that a transfer is eligible or running.

## Admin-controlled single-file pilot (schema 172)

This release supersedes the separate preparation and transfer builds for
one inventoried file only. Updating creates an empty scope table, not an
authorization. The frozen artifact instructions below concern older builds.
Never change source code or flags to start this flow.

1. As ADMIN, open the idle source's wave configurations. Under **P0 · Prepare
   one file**, paste the exact, case-sensitive S3 key (no bucket or URI).
   Choose a current unreserved STANDARD file larger than 16 MiB at the
   bucket root (e.g. `file.bin`) or in a folder (e.g. `shared/file.bin`).
   Do not add a leading slash.
   **Check locally** reads only the inventory. Confirm the source and size.
2. **Authorize and check in S3** grants preparation for one hour and queues
   a conditional HEAD on that file. No LIST, restore or transfer. Refresh
   the list for the preview. **Create single-file wave** reserves only the
   checked file. Refresh again until preparation completes. If interrupted,
   revoke and check the same key before resuming the existing job.
3. **Finish preparation** revokes the preparation grant; it does not delete
   the wave. Check the discovery number and size in **P0 · Authorize one
   transfer**. The server binds the batch and candidate fingerprints from
   verified materialization, never from the browser. No second build.
4. Choose **Authorize for one hour** and confirm the single-file transfer.
   This is an administrator decision, not an attestation of UI-ASYNC acceptance,
   a release rollback rehearsal, OCI write access or instantaneous spare capacity.
   Keep rollout reviews separate from individual authorizations. The server
   verifies the frozen source, OCI route, file and restore protection index.
   A missing or incompatible index blocks authorization (see below).
   Shin can process the authorized local PREPARE_STANDARD task while Sei polls
   another wave. Both use the same task lease and durable checkpoints. Neither
   queues an AWS restore or grants a transfer slot by preparing the file.
5. Watch the Queue. Workers can wait for a safe window. **Revoke authorization**
   blocks new admissions and writes; already-issued calls may settle.
   Keep multipart checkpoints and incomplete reservations. Expiry, maintenance,
   build or host boot changes require revocation and a fresh review before
   resuming. Revoke after completion and check the delivery status.

Scope: one prepared file at a time, not a continuous P0 or a second wave
on an already busy source. The existing incremental prefix ownership rules
still apply. An unfinished prepared wave cannot be replaced by a new file.
Do not delete a checkpoint, reservation or wave to bypass the hold.

## RC2 exact-file selection

### Inventory shortcut (follow-up to frozen RC2)

On a build containing the shortcut, open the selected source's wave
configurations as ADMIN. In **P0 · Prepare one file → File from inventory**,
paste one literal, case-sensitive S3 key such as `shared/file.bin`. Do not
include the bucket or encode the path. Choose **Check locally**. The source
must be idle. Use a current, unreserved STANDARD file larger than 16 MiB
at the bucket root or in a folder. Other files are not selected. No key,
ETag or route is returned in the check response. Do not share the input.

For the equivalent read-only check on the VM, use Bash. Replace 20 with
the verified source ID. To collect the ten-minute observation after a
successful check, repeat the command with `--observe` after the source ID.
The observer resolves the key again at the end and rejects identity changes.

```bash
IFS= read -rs -p 'Exact S3 key: ' p0_key
printf '\n'
printf '%s\n' "$p0_key" | sudo podman exec -i -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_first_file --source-id 20
unset p0_key
```

Only the separately approved preparation build can issue a one-hour grant.
It resolves the key again under the source lock and checks the original
fingerprint. Use the incremental configuration with P0, run manual discovery,
and include the listed file in the preview (it is already in inventory).
Do not choose new files only. Verify exactly one object before proceeding.
Transfer still requires a separate approved batch and dispatch authorization.

### Private proposal compatibility

The disabled observer candidate `release/express-one-file-rc2` adds one
alternative to the isolated prefix. Confirm the installed revision first.
Use the same read-only handoff below with the RC2 revision and a fresh
private proposal. In **P0 · Prepare one file** choose **Exact file**.
For both the inventory locator and full proposal, set
`"selection": "EXACT_KEY"` and omit `prefix_uri`. Keep the literal, case-sensitive
S3 `key` (not a URI, not URL-encoded) and all other identity and route fields.
Example for the local inventory check:

```json
{
  "project_id": 2, "source_id": 20, "bucket": "example-source",
  "selection": "EXACT_KEY", "key": "shared/file.bin",
  "destination_bucket": "example-target", "destination_prefix": ""
}
```

The full proposal also requires `size_bytes`, `storage_class`, `etag` and
`last_modified`. The file must be STANDARD, larger than 16 MiB and otherwise
eligible. Omit `prefix_uri` to derive the routing boundary: the immediate
parent for nested keys, or the literal key itself for root objects on
builds with root-object support. A supplied URI must match that boundary.
Only the exact key is checked with HEAD. Prefix mode still requires a
non-root folder. Do not reuse evidence from a prefix selection.

Only on a separately authorized preparation build, save the configuration
using the active grant, then run manual discovery. Exact mode uses
`HeadObject` with `IfMatch` on the approved key instead of LIST. A failed
or mismatched HEAD stops preparation; there is no listing fallback.
The preview, operator choice, revocation, dispatch and capacity gates below
still apply. Omitting `selection` in the CLI retains the exclusive-prefix
behavior. Neither mode authorizes transfer.

## RC1 read-only handoff

The frozen observer release is `release/express-one-file-rc1`. Record
its full commit ID. Confirm the installed revision on the VM matches
it before collecting evidence. Do not deploy or enable a different
build to bypass a hold. No candidate? Stop here. Do not repeat the
generic shadow run. Use only a private, approved, single-file prefix.

1. On the VM, prepare the [private proposal](#check-the-proposed-file-before-creating-a-batch)
   in a restricted directory. Verify the project, source, exact STANDARD
   file revision (>16 MiB) and expected OCI route independently. Use the
   optional inventory lookup only if necessary. Do not share the proposal.
2. Run this once from that directory for an **unprepared** file. Use a
   fresh output path. No cloud request or database write is needed.

   ```sh
   sudo podman exec -e PYTHONPATH=/app raijin-app python3 -c \
     'from app.runtime_context import RAIJIN_BUILD_REVISION; print(RAIJIN_BUILD_REVISION)'
   ```

   Only if the revision matches and both controls are off:

   ```sh
   sudo podman exec -i -e PYTHONPATH=/app raijin-app \
     python3 -m app.express_first_file --observe < candidate.json > express-shadow.json
   ```

3. On exit 1 or 2, stop and run the standalone local check to identify
   the hold. On exit 0, generate the normal diagnostic bundle immediately
   on the same boot and revision. Review the observer JSON and bundle in
   an authorized environment; do not attach the raw proposal or credentials.

   ```sh
   python3 scripts/express-pilot-evidence.py express-shadow.json BUNDLE.zip --express-only
   ```

4. Review the actual candidate, not the reference file. A completed run
   is not a capacity pass. Stop if evidence is missing, stale, inconsistent,
   or does not show sustained safe capacity. This command does not validate
   UI-ASYNC, rollback or authorization. Record them separately in the
   [operational checklist](#operational-evidence-still-required).

## Dispatcher contract and remaining validation

**Manual recovery:** Express P0 is STANDARD-only. Do not reprocess a
restore, queue one manually, or restart evidence collection for these waves.
The preview and mutation endpoints reject those requests with HTTP 409
(`EXPRESS_RESTORE_FORBIDDEN`), including when the pilot is off. A mixed
manual queue request is rejected as a whole; queue ordinary waves separately.
For an eligible failed copy, correct the cause and use **Retry failed copy
(without a new restore)**. This does not approve dispatch or clear an
uncertain provider outcome. A parked checkpoint is not a failed copy.

**STANDARD_SOURCE_MISMATCH:** Check the original approved key, revision,
size, modification time and storage class. An archive indicator or a
restore in progress or completed is not proof of a STANDARD file. Do
not issue a restore, clear a deadline or discard multipart receipts.
A contradictory listing stops before preview. A conflicting S3 read
stops the affected copy with its checkpoint intact. If the identity
changed, stop and review the approval; do not retry a replacement as
the original. Use copy-only retry only after confirming the same file
and correcting the cause. An inconsistent queue expiry blocks admission
even with the pilot disabled; reconcile its provenance separately.
An uncertain OCI operation still requires the assisted recovery path.

**Changed route:** A queued P0 task can remain READY without being
runnable. Compare the current S3 bucket, configured source prefixes,
STANDARD selection and OCI bucket/prefix with the frozen wave and the
approved batch. A mismatch parks preparation and dispatch before paging,
without spending retries or overwriting checkpoints. Do not edit the
frozen policy to match a new destination. Restoring the approved route
only restores eligibility; the final batch, grant and budget checks
still apply.

**Recovered lease with an unsettled window:** A P0 file may appear as
`MULTIPART_RESUME` without being runnable. A reservation, including an
expired window or a zero-byte commit, keeps P0 out of ready counts and
new dispatcher scheduling until settlement. Ordinary files on the same
or another source can still use the lane. The reservation itself is not
released by a task retry, a lease timeout or a restart. Never delete it
to make the count change. An armed commit requires reconciliation with
the delivery receipt; confirming a part cannot release it.

Do not delete a P0 wave or use import-pipeline recovery to recreate it.
These actions return `EXPRESS_BATCH_OWNED` (HTTP 409) because the original
batch owns the wave even while paused or disabled. Preserve the existing
wave, batch, queue and receipts. For planned stops use the dispatch
revocation and maintenance procedure below.

For an individual wave, **Pause** stops admission without cancelling
the queue. Allow any operation already in flight to settle. Resuming
the project does not release this hold. **Resume** on the same wave
requires a recorded Express pause, the matching single-file pilot build
and a consistent local checkpoint. An interrupted STANDARD preparation
can be reclaimed after its lease expires. Wait for active leases and
multipart reservations to settle; never delete unresolved evidence.
A confirmed delivery is closed without another upload. Resume does not
issue or renew a grant, bypass a retry deadline or open a transfer window.
If the previous grant is still valid, eligible work can proceed. Revoke
it first when an independent approval is required before restarting.

In the pilot build, open **Queue → Express** on the promoted global
panel. The summary counts paused waves. Expand it to identify wave IDs
by batch and project or source holds by configuration. Global drain is
reported separately. A timestamped reservation is a past decision, not
a new dispatch. A paused wave can still show workers settling a lease.
After a pause or resume, wait for a new publication. Stale indicators are
historical; no listed holds does not mean the batch is authorized.

An observation is not a renewable lease. For measured capacity the
publication timestamp must match the observation. Expiry cannot exceed
either that observation plus 30 seconds or the newest physical sample
plus 30 seconds. If the sample timestamp and the recorded input disagree,
do not start a new restore on this estimate, reserve a part or commit.
Wait for a new consistent publication. The ordinary cold-start exception
for missing measurements does not grant Express work. Rehearse using
`test_restore_admission_rejects_mismatched_or_extended_publication`,
`test_republication_cannot_extend_part_or_commit_capacity` and
`test_sei_rechecks_deferred_express_pressure_before_new_restore`.

1. Pass the exact queue item and lease token from the live P0 dispatch path to
   the durable window adapter. Scope it to eligible STANDARD multipart
   objects. Cover both anchor and borrowed slots, and never route ordinary
   jobs through the Express gate.
2. Recheck the current restore budget, outstanding claims and pause/drain
   state before each batch and before commit. Park at a durable checkpoint
   when work no longer fits; do not consume an ordinary retry for a safe
   pause. Keep ambiguous reservations fenced; do not substitute the ungated
   path when the gate refuses.
   The last preflight also compares the dispatch batch, queued size,
   absence of a restore deadline and the object state observed at grant
   time. A valid lease alone cannot authorize a stale part or commit.
   Treat `restore_reapproval_required` as a hold even when the wave status
   still looks runnable. On a STANDARD-only Express wave this is an
   inconsistency to investigate, not an instruction to request a restore.
   Keep existing leases and uncertain reservations charged. Before any
   further dispatch, verify that the hold was resolved through the normal
   lifecycle and that the scope, grant, checkpoint and budget still match.
   Do not clear the flag manually or replay an unconfirmed request.
3. Complete the real scheduler and dispatcher rehearsal against a disposable PostgreSQL
   database with mocked providers: lease contention, budget expiring after
   claim, restore pressure during upload, worker restart, wrong scope,
   ambiguous commit and exactly-once assisted settlement. Confirm no new
   claim after a hold, and no regression in ordinary FIFO, retry preference
   or restore urgency. Keep the live pilot disabled.

For an ongoing dispatch, the observer includes outstanding STANDARD bytes
in every restore window. Only the matching dispatch may reuse that charge,
up to the smaller of the batch and the recorded remainder. The physical
cutoff and the durable reservation always cover the full batch. Old snapshots
without individual charges remain conservative. A newly arrived peer is
priced separately. No occupancy adjustment can override an AT_RISK point.

The same overlap limit applies before scheduling or issuing a new
temporary restore. Reconciliation can reopen missing parts after the
last publication. If a live lease appears in that publication, charge
any reserved bytes beyond its proven STANDARD remainder. Without exact
evidence, keep the entire reservation in addition to published occupancy.
An unpublished lease already contributes its full size. Lease loss alone
does not release an outstanding reservation.

Before scheduling or issuing a new temporary restore, a parked scoped
upload contributes only its remaining bytes if all local part numbers
start at one without gaps, sizes match the frozen part geometry, ETags
are nonblank, checksums have the expected format and the receipt total
matches progress. Otherwise budget the full queued size. An unresolved
part reservation still consumes its non-preemptible share; its owner
receives no checkpoint discount. Retry horizons remain in force.
This is an estimate, not OCI verification or permission to commit.
Raiju must still reconcile the upload before reusing any part.
Rehearse with `test_restore_pressure_counts_only_checkpointed_resume_remainder`
and `test_sei_reuses_manifest_when_confirmed_express_parts_release_capacity`.

For a scoped pilot, a queued file can delay a **new** temporary restore
only if both availability and any retry are strictly before the current
dispatch authorization expires. A retry at the exact expiry cannot run.
Never advance the retry or assume a renewal. After an explicit reissue
the next preflight uses the new deadline. A failed control read holds the
decision; a live lease or unresolved part reservation still consumes
capacity even after revocation. This rule does not cancel existing jobs
or permit a transfer. Rehearse with
`test_restore_pressure_stops_at_dispatch_expiry` and the
`retry_at_grant_expiry` case in `test_restore_preparation.py`.

To reproduce the reopened-part handoff, use the disposable loopback
`maintenance_test` database and `RAIJIN_TEST_POSTGRES_URL` described below.
Run `python3 -m pytest tests/test_express_raiju_restart.py -k 'postgres and reconciled_parts_hold' -rs`
and require one pass, not a skip. The simulated destination reports four
missing parts after the observer published only one byte outstanding.
While Raiju resends those parts, a separate Sei process must leave the
restore READY with zero attempts and no job. After a checkpoint and a
single commit, the test advances the clock to the scheduled retry without
rewriting the task. Require one simulated submission using the original
manifest, capture of both pending volumes and no work on the idle restart.
This does not verify remote settlement or real request latency.

The isolated in-flight pressure rehearsal uses real Raiju dispatch and
multipart execution, a shared PostgreSQL database, and simulated providers.
While a part is in flight, a competing reservation is refused and a restored
item becomes urgent. The dispatcher retains the four confirmed checkpoints,
releases the reservation and lease without a retry, and starts neither the
next part nor commit. The fixture keeps the urgent item in retry backoff so
the test covers the veto separately from dispatching that restored item.
The tiny test payloads and simulated timings are not production guard values.

For the eligible-restore handoff run
`python3 -m pytest tests/test_express_raiju_restart.py -k 'urgent_restore and postgres' -rs`
with the disposable PostgreSQL setup below. Require two passes. In one
case the other source becomes urgent during four parallel parts. In the
other it becomes urgent after commit intent is durable but **before**
the SDK call. Both runs require a new Raiju process to serve the restored
file on the next turn, keep every saved receipt, then resume the original
upload and commit once. No live calls, worker shutdown signal or manual
release is used to trigger this handoff. Never treat a commit that may
have reached OCI as an unissued intent.

For a lost commit response, run
`python3 -m pytest tests/test_express_raiju_restart.py -k 'postgres and lost_commit' -rs`.
The simulated provider builds the receipt from the five uploaded parts and
creation metadata, then raises a timeout. Require a parked item without a
retry, durable evidence unchanged after another Raiju process and a stale
maintenance heartbeat rejected before HEAD. A read-only verification must
leave the evidence intact. Require one assisted delivery, a rejected replay,
one wave completion across two controller passes, and no additional remote
work after release. This covers a committed object, not an ambiguous part;
the synthetic heartbeat and provider are not evidence for live approval.

The assisted path compares all part receipts before and after the HEAD,
including each ETag. If any changes, preserve the reservation and investigate.
On apply, the same transaction saves the verified part evidence for later
Deep Audit, records the delivery and retires the working checkpoints. Verify
alone never repairs missing or stale audit JSON. Run
`python3 -m pytest tests/test_express_commit_recovery.py -k 'deep_audit or checkpoint_etag_change'`
to exercise the handoff and a concurrent receipt change with simulated OCI.
Recovery does not run Deep Audit automatically.

Immediately before each Express UploadPart or CommitMultipartUpload,
check restore pressure against the submissions accounted for by the
grant. A new submission, urgent restore or inconclusive SQL check
prevents a new call; it cannot cancel one already in flight. Changes
after the read snapshot can only be detected on a later check.
If polling advances an issued wave before consolidation, its successful
submission must still appear in the budget used for admission. This also
applies to partial restore failures and paused waves with a Batch job.
A later snapshot cannot authorize a part under an older grant. Legacy
STANDARD-only completions without a job do not require restore capture.

For waiting or leased work, use the earlier of its queued expiry and
the current RESTORED or TRANSFERRING object's expiry in the same wave.
Another worker taking the lease does not free the link. A lease whose
current object has reached TRANSFERRED or VERIFIED is reconciliation
work, not an urgent copy. Occupancy checks still apply. A missing queue
deadline must not hide the object's deadline. Charge the same item's copy
and retry time before testing slack. Do not edit deadlines or resubmit
restores to clear a hold. Once the risk clears, all other gates still apply.

If both deadlines are missing on a queued or leased GLACIER or
DEEP_ARCHIVE copy, Express waits for evidence. Check the restore poll
and the current object revision. An unknown expiry is not proof of
expiration. STANDARD and Intelligent-Tiering copies need no temporary
expiry. A current RESTORED Glacier or Deep Archive object on a non-archived
source is also protected before queue insertion or after queue cancellation.
Use the same object's planned copy time (minimum one second) and retry
allowance (at least 60 seconds or 20% of the estimate, whichever is larger)
before comparing slack to the six-hour protection band. A missing or
invalid estimate on a dated restore also holds Express. Do not sum object
service times across workers or add them to the cumulative byte forecast.
The sparse check cannot substitute for a new poll.

Before a dispatch build on an existing installation, check the sparse
index `ix_objects_express_slack` with `python3 -m app.express_restore_index check`
inside raijin-app. The older `ix_objects_express_undated` alone does not
cover dated work. Neither the update nor the preparation command drops it.
Fresh installations include it. MISSING or INCOMPATIBLE blocks dispatch,
not revocation. For MISSING only, during a separately approved window with
adequate disk and I/O capacity, run `python3 -m app.express_restore_index prepare --confirm`.
Building the partial index concurrently scans the inventory and can consume
substantial I/O. It is not part of automatic updates. Recheck for READY. Investigate interrupted
or incompatible builds separately; never drop an index automatically.

The diagnostic bundle records `express_restore_index` in `runtime.json`.
The offline review reports `bundle_restore_index` and flags
`operational_checklist.restore_protection_index` unless the index was READY
on the matching revision and boot. Older bundles or failed catalog reads
are UNCONFIRMED. A runtime mismatch is RUNTIME_NOT_MATCHED. This is a
point-in-time observation, not authorization. Recheck before dispatch.

Rehearse locally with the isolated PostgreSQL fixture:

```sh
python3 -m pytest tests/test_express_priority.py tests/test_express_dispatch_window.py \
  tests/test_express_raiju_restart.py \
  -k 'queue_risk_veto_matches or earlier_object_deadline or urgent_lease or undated or prequeue or (not sqlite and (refill_cannot_hide or risk_with_mixed_deadlines or stale-deadline or urgent-lease or sdk_boundary_reads))' -rs
```

Require the independent polling transaction to block the claim and no
simulated part or commit to start after a newly urgent deadline is
observed. Queue and prequeue checks must run in one SQL statement. In
the refill race, a second connection moves an already urgent restore to
the queue during the read. Neither an Express claim nor a new temporary
restore may pass. This protects the handoff, not changes after the
statement's snapshot. The live check stops at the first queue veto without
sorting. Keep the horizon aligned with the maximum bonuses in
`transfer_priority`. A clean queue can still require an indexed object
probe for every waiting or leased item. Compare the clean and urgent
plans separately and repeat with representative load before pilot approval.

Changing the operating reserve affects the next live risk check, even
when the dispatcher already has an older settings object in memory.
An increase observed between the risk check and the final settings read
defers the decision (`RESTORE_RISK`); the next cycle must check the new
value. This does not revoke an issued request. Reproduce the race with
`python3 -m pytest tests/test_express_priority.py tests/test_express_dispatch_window.py -k 'buffer_increase or (buffer-change and not sqlite)' -rs`
using the isolated database. A separate writer must be able to move a
ten-hour deadline into the protected band before either admission.
Repeat at each remote write boundary. With a margin increase committed
before the final read snapshot, expect no CreateMultipartUpload after
the local marker, no UploadPart after the source read, and no commit
after saving intent. Only clear evidence for a call proven not to have
started. Keep the upload and its two confirmed parts in the commit case.

A failed budget calculation or publication can leave a recent snapshot
in storage. A later failure marker in the same generation disqualifies
that point even if its physical samples are unchanged. Expect
`NO_CURRENT_POINT` in the observer, no new grant and a hold before the
next provider write when the failure is visible to its final check.
Only physical measurements strictly newer than the failure count toward
recovery. Rebuilding the budget with an earlier or same-time sample
leaves the count at zero. The first new healthy measurement still means
`RECOVERING`; another distinct healthy measurement within the validity
window is required. Do not edit the marker, remove checkpoints or restart
transfers. Check the consolidator for `Express observation failed: prepare`
or `publish` and confirm that the measurement timestamps advanced twice.
Neither a recovery nor a stable point authorizes pilot activation.

The same two-measurement rule applies when the last saved observation
cannot be trusted. A disagreement between its stored publication time
and the observation time, an extended lifetime, or an invalid rate,
window or confirmation count cannot confirm the next sample. Expect
`RECOVERING` on the first healthy input and no additional transfer
attempt. A newly detected risk is published immediately even if the
old observation cannot be decoded. Rehearse locally with
`pytest tests/test_express_priority.py tests/test_express_queue.py tests/test_restore_slack.py -k 'unpaired_history or unreadable_previous or invalid_history'`.

An interrupted Sei task can still have issued a temporary restore.
The observer normally reports `NO_ESTIMATE` / `INTERRUPTED_SUBMISSION` for a
possible send, partial application, unreadable receipt or more than 16
interrupted receipts in scope. This is not proof of AWS acceptance,
availability or expiry. The live check reads the same bounded progress
fields alongside the active-task check; a previously healthy snapshot
does not bypass it. An explicitly unissued manifest and Intelligent-Tiering
alone do not imply a timed restore. Ordinary admission without Express
demand is unchanged.

An independent shortfall takes precedence over `NO_ESTIMATE`. When
the known load already consumes the safety margin, the observer keeps
`AT_RISK`. If the worst window is partial, inspect
`diagnostics.worst_at_risk_window.pending_uncertainty` in the capture
or `observer.critical_window.pending_uncertainty` in the paired review.
The figures cover known work only. No missing request time is inferred
and an incomplete wave's pending groups are not priced. The Queue warning
identifies partial volume without presenting a spare rate or a precise
slack figure. Both outcomes veto Express. Reconciliation and two distinct
fresh healthy samples are still required before resuming.
Run `python3 -m pytest tests/test_express_shadow.py -k partial_restore_pressure -rs`
with the isolated PostgreSQL fixture to verify both databases.

Keep the pilot off and reconcile the original task and job before
re-evaluating. Starting another task does not clear the original receipt.
Do not delete receipts, repeat CreateJob or infer success from a pause.
Reproduce locally with `tests/test_restore_preparation.py -k
'interrupted_temporary_submission or pause_during_create_job'` and
`tests/test_express_shadow.py -k interrupted_submission`.

PostgreSQL uses a read-only repeatable-read transaction, closed before
provider I/O, with at most 250 ms per statement and 100 ms per lock wait
(or tighter existing limits). A simulated timeout after saving commit
intent prevented the commit and retired the unissued intent.
The same identity query checks every field of the saved commit intent.
Before issuance, cancellation can retire only that exact intent, or
an empty commit grant if no intent was written. Missing, replaced or
mixed evidence stays fenced; generic batch settlement cannot clear an
armed commit. No transaction spans a call to the provider.

After OCI returns success, the live worker checks the pinned project,
source, wave, dispatch batch, route and object revision in the transaction
that records delivery. A pause alone does not invalidate the receipt.
On `COMMIT_IDENTITY_CHANGED`, do not retry the commit or clear the
reservation. Preserve the intent and checkpoints for review.

Schema 169 adds a nullable dispatch fingerprint to Express commit intents.
New workers persist it before the provider call. It covers the original
item, project, source, wave, dispatch batch, object revision, route and part
size. It is a local consistency check, not an OCI receipt or authorization.
Assisted verification and application compare it before HEAD and again
afterwards. A mismatch (`LOCAL_IDENTITY_CHANGED`) or a pre-upgrade intent
without this evidence (`NO_DISPATCH_IDENTITY`) leaves the upload fenced.
Do not populate historical fingerprints from current inventory or retry
the commit. Escalate for independent review. Use a schema-compatible
disabled build for reversal and take fresh rollback captures after upgrade.

The same snapshot checks the durable reservation token and bytes, plus
a bounded read of the other leased queue items. Charge the entire batch
and any peer bytes missing from the original observation. Do not charge an
already observed batch twice or extend the original cutoff on departure.
When lease evidence becomes inconsistent, wait for a new grant.

Before each part or commit, the same identity query also checks that
the restore budget still has its original generation, version and
computation timestamp under a healthy controller. An unrelated advance
of the controller version does not invalidate it. A replacement budget,
even with unchanged throughput samples, or a suspended or missing
publication yields `NEW_INPUT`. This check reads metadata only; it
does not reload the payload or hold a lock across the provider call.
Changes after the read snapshot can only be detected at the next check.

Local benchmark without an approved batch fingerprint: 40 preflights,
100,000 measurements and 8,000 non-urgent queued restores. The initial
join implementation measured p95 81.92 ms, maximum 112.43 ms, but a
separate concurrent regression recorded an identity statement timeout.
With an independent reservation existence check inside that statement,
40 complete preflights measured p95 213.28 ms, maximum 271.38 ms.
The timeout applies per SQL statement, not to the whole preflight.
Runs were not load-matched; these figures exclude provider I/O and are not a
production latency bound. Include the approved batch fingerprint and
representative concurrent load when calibrating the pilot guard.

Reproduce the combined PostgreSQL rehearsal with
`tests/test_express_pilot_scope.py::test_scoped_concurrent_part_preflight_at_pilot_cap`.
It creates a test-only approval for 100 STANDARD objects, injects a
stable observation and checks four simultaneous part starts per grant.
The timer excludes reservation, payload I/O, checkpoints and commit;
the frozen clock deliberately isolates query cost from budget expiry.
An independent version change in the batch must prevent commit.

The last read-only transaction uses transaction-local
`join_collapse_limit=1` to bound planning of the seven-table identity
join. This does not change global planner settings or raise either timeout.
Check `EXPRESS_IDENTITY` separately from `EXPRESS_SCOPED`: the former
measures cursor time for the identity statement, while the latter covers
the complete preflight. `EXPRESS_MEMBERSHIP` measures the bounded batch
membership query; `EXPRESS_RISK_CONCURRENT` measures the live restore
veto. These cursor timings exclude the coordinator's reservation checks.
The long-history test checks indexed queue and
object lookups while the reservation still exists. A query after release
could skip both lookups and would not be representative.

If the issue cutoff passes between two parts, the live coordinator closes
the window to further starts. It may release the exact reservation only
when every request that entered the SDK has a successful receipt saved
in the database. The next lease reconciles the same upload before
sending missing parts. A peer that never started does not require a
receipt. The in-memory record of starts does not survive process death
and must not be inferred from a partial set of saved parts on restart.

A final preflight veto applies to all not-yet-issued parts in the same
grant. A concurrent positive read cannot reopen it, even if PostgreSQL
has recovered from a timeout. The worker drains requests already started
and saves their receipts. Resuming missing parts requires a fresh grant.
The local fence does not resolve a lost provider response.

Before each part, the worker checks all the admitted part numbers,
request IDs, upload IDs and byte counts in the same database snapshot as
the grant. A missing, extra or changed row or a conflicting commit intent
blocks issuance. Settlement requires the same set, even after a local veto.
The isolated orphan recovery path accepts only exact independent request
evidence for a part batch, never a blanket assertion or missing traces.
Do not reconstruct evidence from the reservation being reviewed. Older
untraced part reservations stay held. No automatic OCI verifier exists.

After OCI accepts a commit, the worker verifies the lease, source, upload
and persisted intent and retires the grant in the delivery transaction.
Both normal delivery and assisted recovery require a commit-only grant:
zero parts, zero reserved bytes and no part request for its token. A
matching HEAD does not resolve conflicting part evidence. Leave the hold
in place for investigation; do not discard the request or retry the commit.
A database rollback leaves the hold and checkpoints in place. A restart
after a successful transaction can use normal completed-lease reconciliation
without a second OCI commit. This is not a cleanup for historical holds.
An expired lease does not reopen a delivered object during the dispatcher's
30-second settlement grace. Recovery skips a locked delivery and reconciles
the lease on a later pass using the original transfer timestamp. A stale
resume row for a delivered file does not count as future Express demand.
Neither the grace period nor lease expiry establishes a missing receipt.

If an Express row looks runnable but the queue or object has a transfer
timestamp, or the object has any final delivery field (status, verification
time, algorithm or checksum), do not retry it or infer success. Reconcile
the conflicting records first. Per-part checksums alone are not final
delivery evidence. An inconsistent first-dispatch row is excluded as
`UNMATCHED_QUEUE`, not measured as waiting. Live leases and unresolved
reservations still count under the existing capacity rules. A conflict
detected after sending a commit preserves its intent and checkpoints;
assisted recovery cannot overwrite the conflicting receipt.

If the dispatcher survives a lost database acknowledgment, only the same
lease and a matching object, size, timestamp, and accepted multipart
checksum allow it to record success. An OCI timeout is not this case:
it still requires independent evidence.

The scoped restart rehearsal uses the normal 16 MiB multipart threshold,
one 64 MiB + 1 byte STANDARD object and a fixed test approval. The worker
checkpoints the first four parts before shutdown. With approval removed,
with an incorrect fingerprint, and during restore pressure, fresh worker
processes issue no simulated provider calls. Restoring the original scope
and healthy budget permits only the last byte and one commit.

During incremental or Express multipart copying, Raiju compares each
GET response with the requested byte interval, total and part sizes,
and the initial HEAD (ETag, version when present, LastModified and
STANDARD storage). It checks the response before consuming its body
or issuing that part to OCI. A mismatch requires operator review
(`IncrementalSourceMismatch`); compare the approved object with the
current source and retain existing checkpoints. Do not clear an
uncertain reservation. The check uses existing response headers, not
another provider call. It does not prove content integrity on its own
or replace destination receipts and checksum verification.

The dispatcher can screen a short tail or a commit only if the local
receipt prefix agrees with the frozen geometry and saved byte count.
Both the selector and the restore budget require nonblank ETags and
canonical Base64 part checksums. Otherwise the selector budgets a full
part and restore admission retains the full file. This is a scheduling hint, not proof
of delivery: the worker still reconciles the remote parts, reserves the
actual bytes and checks the commit window separately. A narrower screen
does not relax the pilot's whole-file observation requirement.

On an open upload, a malformed local receipt cannot authorize reuse.
Only a fresh part grant allows the worker to replace that part from the
pinned source. Local commit assembly finishes before the shared grant.
An uncertain request is different: its existing hold stays in force,
and assisted commit recovery rejects malformed evidence before OCI HEAD.

If the oldest part cannot fit, the selector can skip peers whose minimum
part charge is at least as large. It still checks smaller files, different
frozen widths and possible short tails or commits, in original order.
The eight-probe limit remains; a progress counter alone cannot discount
a part or authorize a transfer.

The isolated process restart rehearsal also stops a Raiju between simulated
OCI part acceptance and the local checkpoint. Lease expiry does not clear
the reservation. With the old process fenced and independent settlement
evidence supplied only by the simulated destination, the restarted copy
reuses confirmed parts, resends the unconfirmed part, and commits once.
A missing upload or a changed source identity is refused. Production still
has no verifier that can automatically clear an uncertain part reservation.

### Evidence for an ambiguous part on OCI

- Run `scripts/inspect-express-window.sql` read-only first. With the trace
  schema installed, a reservation adds a redacted `part_trace_state` row.
  `LOCAL_SHAPE_MATCH` checks the number of requests, distinct IDs, upload,
  aggregate size, queue/object alignment, part widths (including the
  short tail) and local checkpoint consistency. A blank ETag or malformed
  Base64 SHA-256 receipt is a local conflict. It cannot detect a
  substitution with identical shape. `sampled_parts_without_checkpoint`
  lists part numbers with no local receipt, not failed uploads. A local
  checkpoint is not bound to a specific SDK attempt. `NO_PART_BATCH`
  is not evidence of a completed commit. If requests are missing, extra,
  mixed with an intent or otherwise inconsistent, keep the reservation and
  investigate. Both views inspect at most five rows: four allowed parts
  plus one overflow indicator. Never treat the sample as complete after
  `PART_LIMIT_EXCEEDED`. No state authorizes replay or release.
- The Python SDK accepts an `opc_client_request_id` for tracing. It is
  not an idempotency key or a status API. Express persists one ID per
  admitted part before starting the batch and disables automatic SDK
  retries on that part. Ordinary transfers are unchanged. Use
  `inspect-express-window.sql` with `-v include_support_request_ids=1`
  only in a restricted support session; prefer the default redacted view.
  Older reservations may not have IDs. An ID records a reserved request;
  it does not prove that an SDK call was issued.
- Listing multipart parts is a view of uploaded parts, not a fence on
  requests in flight. Object Storage service logs are best-effort: a
  missing entry is not evidence. Do not infer settlement from a quiet
  interval, 404, lease expiry, or a stable part list.
- The OCI guide describes abort as destructive cleanup and says canceled
  upload IDs cannot be reused. Abort is not checkpoint-preserving recovery.
  Do not call it on an operational hold unless an independently reviewed
  procedure explicitly authorizes discarding that upload. Do not use it
  as a substitute for commit reconciliation.
- For a real uncertain part, ask OCI Support to confirm the terminal
  disposition of the exact requests for the upload, including whether any
  can still modify it. Require a worker fence separately. Do not enable
  automatic release without a documented, testable provider contract.
  See the [support request template](express-oci-support-request.md).

References: [OCI multipart API](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/usingmultipartuploads_topic-Using_the_Multipart_Upload_API.htm),
[Python SDK UploadPart](https://docs.oracle.com/en-us/iaas/tools/python/latest/api/object_storage/client/oci.object_storage.ObjectStorageClient.html#oci.object_storage.ObjectStorageClient.upload_part),
[Object Storage service logs](https://docs.oracle.com/en-us/iaas/Content/Logging/Reference/details_for_object_storage.htm).

## Approval gates for one real batch

| Gate | Required evidence |
| --- | --- |
| Exact scope | Approve one project/source, one S3 prefix, the OCI route, a fixed object list or one bounded discovery batch, and a maximum byte/object budget. Candidate source is `grar-migracao-final-genesis`; the real prefix and route are not assumed. Only STANDARD; no archive restore, remapping or shadow-to-live promotion of other sources. |
| Artifact | All affected workers run the same approved revision. Explicitly identify how new Express work is stopped and keep a disabled artifact compatible with the installed schema. Do not activate archived cases or the ordinary-transfer improvement plan. |
| Capacity | A recent observer capture on that exact revision/VM under representative load, with fresh samples and a real `WOULD_FIT` result for the chosen first batch after charging current leases and restore demand. An old or partial estimate is not admission evidence. Use the Express-only review; UI-ASYNC remains a separate pending acceptance. |
| Isolation and baseline | No unresolved Express hold. Record normal-lane throughput, restore risk and the current backlog before starting. Start with one Express object at a time and require operator presence. Do not give the entire expected 400 TB an open-ended approval. |
| Reversal and authorization | Rehearse blocking new work, draining and rolling back on the same schema in isolation. A separate operator approval is required for the live batch and its stop conditions. |

### Optional exact-key inventory lookup

If the operator knows the proposed key and route but not the recorded
size, check that one file on the VM with both approvals absent. This
does not search a prefix, start discovery, contact AWS or OCI, or create
a batch. Keep the locator private. Supply only these seven fields
(synthetic example; same key and URI conventions as the full check):

```json
{
  "project_id": 7, "source_id": 12, "bucket": "example-source",
  "prefix_uri": "s3://example-source/approved/",
  "key": "approved/one.bin",
  "destination_bucket": "example-target", "destination_prefix": ""
}
```

```sh
sudo podman exec -i -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_first_file --inventory-only < locator.json
```

- Exit 0, INVENTORY_MATCH: one locally eligible STANDARD revision.
  Keep the exact byte count and inventory_fingerprint for comparison.
  The recorded version can be stale. This is not a successful preflight:
  local_checks_passed is false and --candidate-report rejects this output.
- Exit 1: NOT_IN_INVENTORY means no local record, not absence from AWS.
  Obtain the independent handoff below. For REVIEW_REVISION or other
  holds, reconcile the conflict first. Never choose a different key
  automatically or clear old work.
- Exit 2: invalid input or unavailable check. No result is confirmed.

### Check the proposed file before creating a batch

Use the normal build with both approvals absent. On the VM, prepare a
private UTF-8 JSON file (16 KiB maximum) from the approved handoff and
the expected route. Keep it out of Git, diagnostic attachments and shell
history. The following values are synthetic. Use the literal key, a
URI-encoded prefix ending in /, exact decimal bytes, and a timestamp
with timezone. Use UTC (`Z`) or a valid numeric offset (for example,
`-03:00`). The ETag may be bare or surrounded by one matching pair of
double quotes. Preserve case and any multipart suffix. Raijin rejects
unbalanced quotes, whitespace, non-printable or non-ASCII characters
and tags over 128 characters. Do not substitute a reference size or
guess the ETag. If the proposal is rejected, check the original metadata;
do not trim, truncate or edit the tag to make it fit.

```json
{
  "project_id": 7, "source_id": 12, "bucket": "example-source",
  "prefix_uri": "s3://example-source/approved/",
  "key": "approved/one.bin", "storage_class": "STANDARD",
  "size_bytes": 50000000000, "etag": "example-only",
  "last_modified": "2026-12-24T12:30:00Z",
  "destination_bucket": "example-target", "destination_prefix": ""
}
```

```sh
sudo podman exec -i -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_first_file < candidate.json > first-file-check.json
```

If an inventory match was recorded, add `--expected-fingerprint HEX`
to this full check, using its inventory_fingerprint. Supply the exact
metadata independently from the handoff. Stop if the file or route
changed, even when the byte count is identical.

This is a read-only PostgreSQL snapshot, not discovery. It uses the
local connection, region and frozen endpoint, checks the expected S3
and OCI route and looks up at most two inventory rows by exact key.
It cannot verify that AWS has the file, that it is alone in the prefix,
or that OCI has not already received it outside Raijin.

- Exit 0: NEW (unknown locally) or AVAILABLE (matching inventory).
  Store the redacted report locally. Repeat with
  `--expected-fingerprint HEX` using the returned `candidate_fingerprint`
  to detect changed input or local routing. Review any state change too.
  The fingerprint identifies the proposed FirstBatch request, not a
  materialized batch. Never use this report as `--candidate-scope`.
- Exit 1: stop for local review. The first rehearsal conservatively
  excludes occupied or draining sources, overlapping incremental
  configurations (including a previously configured identical prefix),
  and sources with more than 100 incremental configurations. Preserve
  the existing jobs and receipts. Do not release a drain to force a pass.
  Check the destination across projects. An active overlapping route
  blocks preparation. Identity copies reserve the whole bucket even
  when archived; an identity copy cannot share it with any other
  source, including archived ones. More than 256 relevant peers also
  blocks review rather than relying on incomplete results. These checks
  return ROUTE_OR_SOURCE_UNAVAILABLE before preparation or
  DESTINATION_CONFLICT when checking a frozen batch.
  DESTINATION_CONFLICT can also mean a different S3 key in the same
  source already maps to this OCI key locally. For example, a leading slash
  in an S3 key is stripped when assigning the destination. Historical
  mappings and legacy records with an empty destination also count.
  Stop and review the mapping and any existing delivery evidence. Do not
  delete records, change keys or resubmit to force approval. A conflict
  discovered by the preparation worker stops the job with
  EXPRESS_DESTINATION_CONFLICT. A later conflict invalidates the frozen
  scope; inspect it again if dispatch reports PILOT_SCOPE_UNVERIFIED.
  This is not a remote existence check and cannot detect unlisted keys.
  A REVIEW_STATE result or a PRIOR_COPY_EVIDENCE hold after preparation
  can indicate residual restore, progress, multipart or destination
  integrity records. Preserve them for reconciliation with the original
  transfer; never clear them to retry as a new upload. An inventory
  checksum or planned duration alone does not imply prior copy work.
- Exit 2: malformed input or unavailable check, including query timeout.
  There is no positive evidence. The PostgreSQL statement and lock
  budgets are at most 250 ms and 100 ms respectively.

No result grants preparation or transfer permission. If restore pressure
has changed, use the same size for the next shadow observation. Check
the actual frozen route and first-file identity separately before approval.

### Preparing the first file without authorizing dispatch

**Admin console, schema 171.** In Configure wave, open P0 · Prepare one file
and select the same private JSON as for the first-file CLI check (16 KiB
maximum). The explicit check submits the proposal only to the local API.
No credentials belong in this file. It is not a remote validation or a
substitute for the CLI evidence. Normal releases allow review only and
perform no authorization lookups when the configuration list opens.

On separately approved builds, the admin panel warns when a decision from
the other phase remains unrevoked, including an expired one. If the
transfer release does not match the outstanding batch, it cannot revoke
that batch. Stop and follow the original approved revocation procedure;
do not authorize another batch, edit the database, or switch releases
without an approved maintenance plan. Refresh after revocation. The
server checks the controls again when receiving a decision.

On preparation and transfer builds, an open multipart reservation blocks
new grants across sources, even after expiry or for a zero-byte commit.
The panel reports `MULTIPART_PENDING` when the prior decision is cleared
but its reservation is not. An otherwise valid preparation is suspended
(`MULTIPART_HELD`); revoke it before resolving the hold. An authorized
transfer can still finish its own work. Revocation remains available and
does not clear a reservation. Inspect the lane as described below before
requesting another grant. Refresh after reconciliation.

**Previous dispatch held (`PREVIOUS_DISPATCH_HELD`).** A revoked
transfer can still own a worker or upload even when the lane has no
part reservation. In particular, a marker saved before CreateMultipartUpload
without a returned upload ID is not proof that nothing happened.
This blocks preparation and replacement of the dispatch decision for
another batch, including on another source. If preparation was already
authorized, its scope is withheld and the operator can still revoke it.
The original artifact retains its own checkpoint and reauthorization
rules; a valid parked upload must resume there, not under a new job.

Review the original grant, queue lease, membership and upload evidence
read-only. Missing or ambiguous membership, incomplete receipts and
unreleased leases (including expired ones) require investigation. A
clean, unstarted object or matching local completion records with a
verified multipart receipt and no active checkpoint can clear this
particular check. Retained audit JSON alone does not block a completed
delivery. This check covers the most recent recorded dispatch, not
earlier overwritten decisions or remote OCI state. Do not clear a
marker, replace a job or restart an upload to bypass it.

If a preparation or dispatch panel times out reading dependent metadata,
Raijin retries **only the decision read**, under the same PostgreSQL
limits (100 ms lock, 250 ms statement, or less if already restricted).
`REVOKE_ONLY` allows an admin to revoke the matching decision, not
to issue a grant. `CONTROL_UNAVAILABLE` offers neither action. Neither
message proves the worker stopped or that the checkpoint is settled.
Refresh after the contention clears and verify the decision again.
If the decision row itself cannot be read, the page read fails; do not
use retained data to authorize or revoke. These display-only checks do
not change worker eligibility, maintenance admission or the audit trail.

The isolated operational rehearsal replaces the frozen preparation
artifact with a separately reviewed preparation-only build. It cannot be
enabled by API or environment. It is not eligible for observer evidence.
The approval and revocation actions are ADMIN-only. One one-hour grant
can exist at a time; it binds the release, source, route, prefix, exact
revision and size. The private proposal stays in the database until revoked;
revocation clears the proposal and keeps the revision and audit trail.
No discovery starts automatically. Expiry, build changes or mismatched
metadata block work. A LIST already in flight cannot be recalled; Raijin
rechecks the grant before saving results. Revoke after preparation and
return to the same-schema observer release before collecting evidence.
Never delete a parked job or clear prior checkpoints to repeat a listing.
This control does not grant transfer permission or enable recurring batches.

**Interrupted preparation.** Revoke the previous grant (including an
expired one) and review the original file again before granting anything
else. Only the most recently revoked identity can use this recovery.
Verify the original job number in the confirmation. A ready job may run
immediately; a paused preview still requires the operator's choice. If no
page was committed, the same job must issue LIST again. A saved page
is checked against the original file and is not listed again.
An unrelated, changed, running or terminal job cannot be adopted.

The normal build has neither preparation nor transfer approval. The
isolated rehearsal in `tests/test_express_first_batch.py` simulates a
separately authorized preparation build using a mock provider. Do not
commit customer keys, endpoints or credentials. There is no runtime
override. Preparation requires both a frozen `FirstBatch` and explicit
preparation approval, with **both** transfer gates absent. Supplying
both kinds of approval disables both modes.

1. Before any live listing, obtain separate approval for the project,
   source, AWS bucket, connection/region and endpoint snapshot, exact
   prefix, OCI destination and route, and one STANDARD key with known
   size, ETag and UTC LastModified. In prefix mode use an isolated, non-root prefix
   containing only that multipart file, without a folder marker. Check
   the source is free to materialize a wave. An estimated size alone
   is not evidence. An ETag here is a listing identity, not proof of
   integrity or of the current remote revision at transfer time.
2. Use the existing manual incremental configuration (priority zero)
   and discovery flow. In prefix mode the worker requests at most two entries to detect
   overflow, never follows continuation tokens, and requires one exact
   match. Before saving a page, Raijin requires the returned bucket name,
   prefix and MaxKeys to match the request, exactly one entry and no
   pagination, grouping or start offset. A missing or conflicting scope
   stops preparation before preview. Check the approved route and the
   provider response; do not bypass the check or assume an empty prefix.
   Keep the normal historical preview and operator decision.
   If the only approved file predates the configuration, **New files
   only** excludes it. **Include listed history** allows preparation
   of the reviewed file, not its transfer. Neither choice is automatic.
   The modal does not offer another discovery after this single-use
   listing. Refresh the list to follow the existing job.
   Repeated requests on the configuration return the original job,
   including after failure. A scope change requires a new review.
3. Reconciliation checks the staged observation again. Materialization
   and final scope inspection share a transaction. A failed inspection
   rolls back the new object, run and wave. A successful inspection
   does not release the scheduler. No further discovery, restore or
   copying is authorized by the preparation. An unassigned inventory
   row with prior transfer progress, multipart state or a restore link
   needs review, not a new wave. Preserve the original receipts and
   investigate ownership rather than clearing fields to force admission.
   The inspection below and
   all other approval gates still apply before a separate transfer build.

First-file availability is not reserved by the preflight. The preparation
worker checks again before opening the listing client and, under the
source lock, before reserving the file. If a paused source, a drain, another active or
paused discovery, an unfinished wave or pipeline, or missing settings
prevent preparation, the same job returns to READY with
`EXPRESS_PREPARATION_HELD`. It can retry after 30 seconds without
spending an attempt. Keep the original configuration and preview.
No approved work is displaced; do not release a drain to force progress.
This check does not cancel an already issued LIST. A saved listing must
still pass identity and scope checks. A cancelled or replaced claim
cannot be requeued by the old worker. The isolation rule applies only
to the approved first-file rehearsal, not to ordinary incremental batches.

After materialization, a paused source or project, or an archived project,
also prevents a new Express dispatch. A claimed STANDARD preparation
that observes this hold can return to READY with `PILOT_SCOPE_UNVERIFIED`.
Check the source, project and frozen approval before resuming. Keep the
original task and multipart receipts. Do not manually release reservations:
the hold is not evidence that an already issued write failed. Once eligible,
the same item must still pass the current restore and capacity checks.

Rehearse the handoff on disposable PostgreSQL with
`python3 -m pytest tests/test_express_raiju_restart.py -k 'postgres and restart_raiju_with_pressure' -rs`.
Require both passes. Starting with transfer disabled, each case prepares
one file, applies a separate simulated approval and runs the scheduler.
New Raiju processes must preserve the same item and approval through a
stop, disabled build, mismatched approval, a paused source or archived
project, restore pressure and recovery. Require no provider calls while
held and no retransmission of the four confirmed parts after release.
The narrow recovery window fits the final byte but not a full part.
Providers, clocks and rates are simulated; this is not an operational
reversal or evidence of capacity on the host.

### Inspecting the frozen batch

For an already materialized candidate batch, run the following from the
application runtime against PostgreSQL, replacing the example scope and
limits with the operator's exact values (use `--route ''` for the root):

```bash
python3 -m app.express_pilot_scope --job-id 123 --project-id 1 --source-id 2 \
  --prefix 'approved/' --destination 'target-bucket' --route '' \
  --max-objects 1 --max-bytes 50000000000 --require-all-multipart \
  --expected-candidate CANDIDATE_FINGERPRINT
```

For the first file use its exact size, not an approximate cap. Replace
`CANDIDATE_FINGERPRINT` with the successful pre-discovery
`candidate_fingerprint`. Require `first_file_checked: true` in this
inspection. It checks the saved request ID, one page, one staged entry
without exclusions, and reconstructs the original identity from the
listing and local route. A generic inspection without this option is
still available for other batches but is insufficient for this handoff.
The separately approved transfer artifact must set
`ApprovedBatch.expected_candidate` to this same candidate value and
`expected_fingerprint` to the returned **batch** fingerprint. A bound
fingerprint cannot be reused by dropping the candidate check.

#### Repeating the observation after preparation

Once the first wave exists, the original pre-discovery availability
check should refuse its reserved object. If the build or VM boot
changed, do not reuse a report from the previous runtime. Do not
recreate the wave, clear checkpoints or repeat discovery.

With **both approvals absent**, use the original proposal fingerprint
and the independently recorded batch fingerprint. Run the inspection
above in the current container with both additional options:
`--expected-fingerprint BATCH_FINGERPRINT --require-unstarted`. Use
the exact same arguments for the two inspections below. Write the
first successful JSON result to a fresh private `before.json`.
Require `first_file_checked: true` and `unstarted_checked: true`.
Use only a single scheduled wave with an assigned STANDARD file and
no task, queue entry, checkpoint or copy evidence. A competing job,
maintenance, drain, changed route or mismatched identity stops this
procedure. Do not use this simulation for an upload already in progress.

```sh
sudo podman exec -i -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_shadow --count 121 --interval 5 --explain \
  --prepared-scope < before.json > express-shadow.json
```

After a successful capture, repeat the inspection into a fresh
`after.json` and collect the diagnostic bundle immediately. Review
with `python3 scripts/express-pilot-evidence.py express-shadow.json BUNDLE.zip --express-only --candidate-scope after.json`.
Require `candidate_scope.prepared_scope_matches: true`. Missing or
changed bindings (`PREPARED_SCOPE_UNBOUND`, `PREPARED_SCOPE_CHANGED`)
and an unverified final state (`UNSTARTED_SCOPE_UNCONFIRMED`) require
review. Do not substitute the earlier inspection. These are two local
snapshots, not a lock, proof of continuous inactivity or proof of
remote state. No permission, capacity or rollout gate is relaxed.

#### Scope inspection guarantees and limits

The check uses one read-only snapshot, including when the pilot is disabled.
It verifies finalized discovery, the staged identities, P0 wave membership,
absence of restore evidence, and the total byte/object caps across the whole
job. Every run must still belong to the parent configuration and use the
approved STANDARD prefix. The child configuration must match the batch,
parent revision, route and frozen wave policy. Missing ownership or unreadable
child parameters (including over 32,768 characters) block verification;
review the original batch before considering any retry. The inspection
won't print keys or route values. Exit 0 means the inspected scope
matched, 1 means it didn't, and 2 means the check was unavailable. The object
cap is limited to 100 for this inspection. It is not enforcement or approval
and does not require creating a live batch just to run the check.
Only standard preparation is expected: any restore submission or polling
task on a batch wave, even a canceled or failed one, or a restore attempt
linked from a member prevents verification. This indicates conflicting
local records, not proof of an AWS operation. Unrelated waves may restore
normally.
Save the successful report as part of the approval evidence. Re-run with
the same arguments and `--expected-fingerprint` set to its
`scope_fingerprint` to check for drift since inspection. The fingerprint
binds the exact database object identities, frozen route and caps; it does
not validate S3 remotely, acquire a lease, or authorize a dispatch.

#### One-file dispatch authorization

Schema 171 adds an empty, revocable transfer grant. It never seeds an
approval. Keep the normal observer release until all entry criteria are
met. Preparation and transfer grants are mutually exclusive across all
sources. Revoke the previous grant in its own artifact before switching,
even after expiry. Concurrent requests for a new grant can conflict;
refresh and confirm the recorded decision before retrying. Revocation
does not require the grant issuance lock. Never install a transfer build as a way to
obtain missing observer evidence.

Only in the separately approved transfer artifact, an ADMIN can open
**Configure wave → P0 · Authorize one transfer** on the exact source.
Check the project, source, job, bytes and build against the signed-off
record. The five checkboxes are operator attestations, not automated
tests. Keep the UI-ASYNC acceptance, destination check, measured spare
capacity, rollback evidence and attended-pilot approval separately.
The action does not perform discovery, check OCI or request a restore.
It may let a queued worker start immediately. The first grant requires
one unstarted multipart file with both matching fingerprints.

On an approved transfer build the panel also checks the restore protection
index in the same database read. If the index is missing, incompatible or
unconfirmed, the panel withholds the checklist and authorization button.
An existing grant is not automatically revoked. Its expiry and revocation
action remain visible. Revoke it before remediation: restoring the index
alone could otherwise let work resume under a still-valid grant. Refresh
the list after remediation. No index operation runs from this panel.

The one-hour limit is wall time. A changed boot, build or maintenance
generation invalidates the grant. Revocation blocks new work at the
next check; it cannot recall a request already sent or past its final
check. A dispatcher cannot inherit a later grant. Before creating an
upload, sending parts or committing, Raiju checks authorization in
the risk snapshot and once more in a separate short transaction.
No database lock spans a cloud call. The isolated queue benchmark
exercises the two singleton lookups and transaction-local timeout
setup on successful write preflights with simulated cloud clients.

After a lost web response refresh the list and inspect the state before
doing anything else. Revoke the old grant, including an expired one,
using the artifact for that exact batch before changing scope. Confirm
that leases have drained and all uncertain reservations are resolved
before considering a new, independently reviewed grant. Keep the
existing job and checkpoints. Do not delete a reservation to unblock
authorization. No automatic renewal or expansion to another file.

Revocation acknowledges only the decision and revision. The subsequent
configuration refresh reads checkpoint and reservation status separately,
so a lock on either table cannot roll back the revocation. For the same
revoked one-file artifact, check:

- `CHECKPOINT_HELD`: inspect the exact item read-only. Missing upload
  identity, a creation marker without a reply, orphaned parts or progress,
  or invalid part geometry can prevent a new grant. Do not start a second upload.
- `LIFECYCLE_HELD`: the previous grant is revoked. Check the project and
  source, the pipeline and wave, and the global, project and source drain
  settings. Only a scheduled or in-progress run without a completion
  timestamp may proceed. Check the wave's reapproval flag even if its
  status still says `TRANSFER_DRAINING`. Refresh after resolving the hold;
  lifting a hold does not renew a revoked grant.
- `DELIVERY_RECORDED`: both the queue and object record a completed
  delivery. The local multipart receipt must include a verification
  timestamp no later than object completion and a canonical Base64
  SHA-256 digest (32 bytes, without the OCI part-count suffix). Retained
  audit history is expected. This is a structural check, not a new check
  at OCI; no new grant should be issued.

Neither the panel nor a successful structural check replaces the
independent batch, part receipt, lease and restore-capacity checks.

An execution hold is not an authorization change. An unexpired, unrevoked
grant can become usable again after a pause. Revoke explicitly to prevent
that. A stopped run no longer competes for a new transfer or delays new
restores on the basis of queued files alone. Existing leases and uncertain
reservations still count toward committed demand. The worker rechecks
the run before preparing or issuing more work, not when settling a
response already received.

If the earlier dispatcher drained, allow a normal controller cycle to
release the existing queue item after reauthorization. Do not recreate
the discovery, wave or transfer task by hand.
The controller can record zero eligible workers when the last ordinary
transfer finishes during revocation. With a positive host limit and no
active or observed leases, this known empty-lane state permits screening
one scoped file again. It does not grant a lease, bypass the restore
budget or increase the controller target. To reproduce the interruption
on disposable PostgreSQL with simulated providers, run
`pytest tests/test_express_raiju_restart.py -k 'postgres and urgent_restore_preempts and revoke'`.

The normal artifact ships with no approved batch and no operator approval.
An approved, already materialized batch is a transfer-only scope. Incremental
configuration, preview choices and listing requests are read-only in this
mode. Kō skips other incremental jobs without consuming their cursor or
preventing ordinary discovery. The planner revalidates run membership and
the batch fingerprint. An approval for a transfer is not an approval to
stage the first batch or list the prefix again.
With a scoped pilot, ready counts and dispatcher creation exclude P0
objects from other jobs, projects or sources and objects too small for
multipart. The 64-task page still admits a P0 anchor if the same source
can serve ordinary work. These filters do not check live capacity or
authorize an upload.
Either the wave policy or its incremental run recording P0 is enough
to exclude the wave from ordinary dispatch, including on rollback.
Neither record alone is enough to grant scoped Express admission.
On rollback, Sei skips queued P0 STANDARD preparations before its 64-task
page. It can reclaim an interrupted preparation to release the lease, not
to advance it. If the scope check fails after claim, expect a READY task
with `PILOT_SCOPE_UNVERIFIED`, no extra failure or charged attempt, and
the last committed preparation receipt intact. Time alone cannot release
this hold without the correct transfer approval. Do not resubmit it as
a restore. Polling of previously accepted ordinary jobs remains eligible.
Keep charging existing leases if the wave policy is lost. Raiju also
rejects a protected multipart file without its window before starting
source I/O. Investigate missing or conflicting records; do not downgrade
the wave or clear checkpoints to force a retry.

In a separately approved pilot artifact the dispatcher restricts selection
to one explicit batch, source and project. The advisory selector checks
the first fitting candidate's fingerprint before asking another source
to yield. An unverifiable batch does not displace ordinary work.
The dispatcher independently rechecks the fingerprint before claiming
and starting the copy, before each reservation, and again
at the SDK boundary for part uploads and the final commit.
A new multipart upload is also gated after source metadata and OCI client
preparation, with SDK retries disabled for creation on the Express path.
Before creation, the worker saves a local marker and uses it to correlate
the OCI request ID. After the marker commits, the worker rechecks the
lease, route, pilot scope, maintenance, restore pressure and budget,
including time to checkpoint the first part. No database transaction
spans the OCI call. A change after that last read can still race the call.
Only the creating worker, on a veto before entering the SDK, can retire
its own unused marker if the object identity is unchanged and no upload
ID or part evidence exists. This is not restart recovery.

A marker without an upload ID blocks new attempts,
including on the ordinary copy path. Treat this as unconfirmed creation:
the call may have completed or may never have started. Preserve the
marker and request evidence; do not clear or delete anything automatically.
If it needs investigation, run `inspect-express-window.sql` with
`-v queue_item_id=ID`. The item result can report
`EXPRESS_CREATE_UNCONFIRMED` even if there is no global reservation.
The separate `multipart_evidence` field describes only the local record:

- `NO_UPLOAD_IDENTITY` means neither an ID nor a marker is recorded and
  the local part checkpoint is empty. It does not prove absence at OCI.
- `LOCAL_DELIVERY_RECORDED` means the queue and object both record the
  completed multipart delivery and no working part rows remain. The part
  width and audit JSON can outlive the upload. This is not an audit of
  the JSON, a fresh OCI check or authority to release a reservation.
- `INCOMPLETE_DELIVERY_RECEIPT` means both sides report completion but
  the accepted multipart receipt has missing, late or malformed evidence.
  Keep the wave on hold. Do not grant a replacement batch, edit timestamps,
  or restart the upload. Reconcile the original evidence independently.
  The delivery report excludes these P0 files as `UNCONFIRMED_RECEIPT`.
- `ORPHANED_PART_EVIDENCE` means nonzero transfer progress, a part width,
  legacy part data or saved part rows remain without an upload ID or
  marker. A byte count alone is not a receipt. Preserve it. Do not
  create a new upload or clear the evidence to unblock the queue.
- `PART_LIMIT_EXCEEDED` means the frozen part width would need more than
  10,000 parts for the recorded size. Do not resize an existing upload.
- `EMPTY_UPLOAD_ID`, `MISSING_UPLOAD_MARKER` and `INVALID_PART_WIDTH`
  identify incomplete resumptions. `QUEUE_OBJECT_MISMATCH` means the
  source, wave or size changed. Preserve the evidence and investigate.
- `LOCAL_RESUME_FIELDS_PRESENT` does not prove that the remote upload
  exists, that parts match or that a retry is safe.

An incomplete upload is excluded from future scoped dispatch and demand.
An existing lease or unresolved reservation still counts against restore
capacity. Do not clear either based on this output.

Only in a restricted support session, add
`-v include_support_request_ids=1` to reveal its client request ID.
The marker timestamp is not proof the call was issued or settled.
A mismatch parks the work; it does not cancel an in-flight provider call.
The scoped pilot only dispatches multipart objects (larger than 16 MiB
at the current executor threshold). Smaller objects can be present in an
inspected batch but will not dispatch, fall back to ordinary copies, or
count as future Express demand. Choose only multipart objects when
defining a batch whose completion is required for the pilot.
The inspection reports the count and bytes at or below the direct-copy
threshold without identifying the individual keys. With
`--require-all-multipart`, such a batch fails the check and no
fingerprint is printed.
This does not replace the other gates or authorize preparing a live batch.

For the first file, keep the successful standalone check private for
the later scope comparison. On an observer build, use the same private
proposal as input to the integrated check below. Add
`--expected-fingerprint HEX` to pin the previous candidate fingerprint.
Use a new output path for each run and check the exit status.

```sh
sudo podman exec -i -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_first_file --observe < candidate.json > express-shadow.json
```

The command checks the route and exact key in separate read-only
transactions before and after 121 polls at five-second intervals. The
report contains a correlation tag and `candidate_file.local_review`
(local state and two timestamps), not the key or fingerprint. This
checks the two endpoints, not continuous availability or cloud state.
Exit 0 means the observation completed, even if capacity was unsafe.
Exit 1 means the initial check held or the final evidence changed.
Exit 2 means invalid input or an unavailable check. On either failure
discard the output and repeat the standalone check to review the hold.
Do not combine this mode with `--inventory-only`.

For historical diagnostics, `express_shadow --explain --candidate-report`
still accepts the redacted standalone report on stdin. It does not
repeat the preflight and provides no `local_review`. The report must
come from the same build and VM boot. For any bound
input, the collector requires an observer build before sampling and again
before emitting the tagged result. A configured scope or approval alone
is enough to refuse the run, even if the effective switches are off.
On refusal, discard the empty output and check the installed artifact;
do not substitute an unbound simulation. The collector
uses the exact byte count and derives a correlation tag from that size
and the proposed request. For general
simulations only, use `--candidate-bytes BYTES` instead of
`--candidate-report`. Either mode adds a separate `candidate_file`
summary and preserves the standard 50 GB comparison. It reads neither
the object nor its name and does not prove scope, live lease eligibility,
part or commit timing, or production readiness. A positive sampled margin
does not replace a current dispatch guard. Pair the JSON with the original
bundle from the same boot and revision.
For the first single-file batch, pass the saved scope inspection JSON to
`scripts/express-pilot-evidence.py --candidate-scope scope.json`. The
report compares the observed byte count with the one inspected object and
flags mismatches, multi-object batches and missing candidates. Require
one wave, a one-object limit, an exact byte cap and no direct-copy
objects or bytes. The local inspection must include valid project, source
and job IDs and the current multipart threshold. If the final review
reports `FIRST_FILE_LIMITS_UNCONFIRMED`, recheck the original limits and
repeat the read-only inspection; do not edit the report. A generic
or older inspection results in `FIRST_FILE_BINDING_UNCONFIRMED`; repeat
the read-only inspection with the original candidate fingerprint.
The review also compares the proposal tags. Missing tags (including
size-only simulations) yield `FIRST_FILE_OBSERVATION_UNBOUND`. Different
tags yield `FIRST_FILE_OBSERVATION_MISMATCH`, even for equal sizes.
Do not edit or transplant tags. They correlate local inputs, not proof
of a remote object's identity, a signature or an authorization.
The scope report must identify the same VM boot and build revision as the
observer and bundle. Rerun inspections made by earlier versions that do
not emit these fields. Inspect the finalized batch again after the
observer finishes, with the expected fingerprint if already recorded.
The review flags a missing capture time or a capture before that point.
This establishes order, not that the scope remained unchanged afterward.
Check `candidate_file.ending_fit` as well as the longest historical fit.
When a stable budget cannot cover a whole file, check the optional
`shortfall_window` under `candidate_file` or `reference_file`. Each
uses that file's worst observed margin, not the most recent poll.
Subtract the observation age and rounded-up file copy seconds from the
positive published slack. Zero is insufficient. The wave breakdown covers
protected work through the binding deadline, not the proposed file.
This differs from `worst_at_risk_window`, where protected work already
exhausted capacity at publication. Missing detail is not proof of a fit.
Also check `candidate_file.multipart_size_eligible`: a file at or below
the direct-copy threshold can fit the observed time budget but is not
eligible for the multipart pilot.
For multipart candidates, `new_upload_simulation` counts stable polls by
the number of parts (0–4) that could fit a **new** STANDARD upload using
the configured part size. `partial_only_polls` counts fits when the whole
file did not fit. Unknown input is not zero capacity. This upper bound
uses the published occupancy only, not later leases, provider receipts
or a resumed upload's part size. Polls can overlap: never sum these as
bytes transferred or treat them as authorization. This diagnostic does
not remove any whole-file or operational readiness checks.

Inspect `new_upload_simulation.ending_window` separately. A file can fit the
restore budget even when the publication expires too soon to start a single
part and preserve the checkpoint guard. `parts` is the final upper bound:
zero means no part fits, null means unmeasured. `polls`, `seconds` and
`distinct_measurements` describe the uninterrupted tail with at least one
part fitting at the same `configured_part_mib`. A missed interval of more
than twice the polling period, a non-increasing timestamp, a configuration
change or loss of a confirmed opportunity resets the run. Repeated reads
of one physical measurement do not confirm it. Older reports without the
window yield `MULTIPART_END_UNMEASURED`. A guard different from the current
simulation contract yields `MULTIPART_GUARD_MISMATCH`.

Two positive polls alone do not establish a continuous opportunity.
The collector breaks the streak if publication or measurement time
goes backwards, or if the previous estimate expires by the next
publication. The whole-file streak also stops when its remaining
margin runs out. The multipart streak uses the strict latest start
time for **one** part plus checkpoint guard, not the whole batch.
An interruption in capacity does not increment the polling-gap counter.

Even two stable readings start separate runs if the tenant, projection
generation, last failed publication or bandwidth cap differs. The previous
newest physical sample must remain in the three-sample history, with no
corrections to overlapping measurements. The collector uses those inputs
in memory only. Any `NO_ESTIMATE` poll leaves `RESTORE_BUDGET_UNAVAILABLE`
in the evidence checklist even after recovery; inspect `no_estimate_reasons`
to distinguish stale inputs from uncertain occupancy or a cap change.
These are sampled opportunities, not proof of continuous service between
polls. Earlier reports do not contain the per-poll cutoffs needed to
reconstruct this check; use a current observer for pilot evidence.

A candidate that fit earlier but stopped fitting by the end of the
collection does not establish capacity for the next step. A latest fit
seen on only one physical measurement is also insufficient. Older
captures without this field remain readable but cannot verify ending fit.

Check `observer.freshness.expired_with_newer_input_seen_before_expiry`
in the offline review. It counts expired polls for which the same newer
measurement (ID, timestamp and rate) was already visible in an earlier
unexpired read of that same publication. Compare with
`expired_with_newer_input`: the remainder lacks that evidence, not
necessarily the measurement itself. Missing in older reports means unknown.
These are polls, not distinct incidents or expired restores. They do not
establish why publication lagged. Do not increase the TTL to cover them.

Check `lane_cadence_gaps` separately from the observer and UI assessments.
The review only pairs lane cadence with a shadow window if the bundle and
observer report the same build and VM boot. Overlapping timestamps alone
do not establish that the lane measurements came from the observed runtime.
It flags missing or truncated measurement history, the absence of even a
potential eligible pair, and any interval at least as long as the snapshot
TTL, including before the first and after the last physical sample. A small
gap P95 alone can hide a large unobserved part of the window. These are
coverage warnings, not proof of a provider outage or pilot readiness.
For a matched window, `throughput_profile` reports measured Mbps and
samples at or below 2 Mbps with a positive worker count. The longest
sampled low-rate run is broken by unknown or idle worker counts, duplicate
timestamps, or gaps reaching the TTL. This is an offline comparison aid,
not a scheduling threshold or proof that the workers occupied every slot.

The same review includes `multipart_calibration` for the observer interval.
Select Raiju transfer telemetry in the diagnostic bundle and choose a log
period covering the entire shadow capture. A missing telemetry member,
truncated log export, unmatched runtime, or interval without samples is
reported separately from lane cadence. During observe-only operation,
ordinary multipart samples are useful as baseline; no Express reservation
or commit evidence should be inferred from them.

For part batches, compare `groups` by lane, parallelism and byte band.
`ordinary` and `express` are sampled independently, including failures in
`incomplete_groups`. Older rows with a recorded Express guard identify
Express work. Other unlabelled rows remain `legacy`, not proof of ordinary
traffic. `ORDINARY_BATCH_BASELINE_MISSING` means there was multipart data
but no complete, identified ordinary batch to use as a baseline.

Paired timings exclude batches and reservations that started before the
observation, using the log timestamp as an approximate end. Reservation
`elapsed_ms` spans admission through settlement, including the part batch.
Do not add the batch duration again. Older reservations lacking this span
are excluded from paired percentiles (`RESERVATION_DURATION_UNCONFIRMED`).
Check `EXPRESS_BATCH_DURING_OBSERVATION` and
`EXPRESS_RESERVATION_DURING_OBSERVATION` even without a commit. A record
ending inside the interval still raises an alert if its timing was excluded.
These sampled events can overlap; they do not count distinct files, prove
that a provider finished a request or establish inactivity when absent.

For instrumented multipart commits, `commit_phases` separates ordinary
and Express copies, recorded and unconfirmed receipts, and whether the
SDK returned successfully. Times are in milliseconds. `before_call_ms`
includes final admission and local checks; `provider_response_ms` measures
the SDK call, not service-side processing. `after_response_ms` ends at
local receipt confirmation or failure. When the call raises, the report
shows `until_call_failed_ms` instead: the remote outcome is unknown.
A veto before the call emits no commit sample. Legacy `commit_outcomes`
cannot identify the lane and may include local checks in the call time.
Paired reviews exclude samples whose elapsed time reaches before the
observer start using the log timestamp as an approximate end, not a
provider clock. Review `MULTIPART_COMMIT_UNCONFIRMED` and
`EXPRESS_COMMIT_DURING_OBSERVATION` before interpreting a baseline.
These samples do not establish delivery or authorize retries.

The same report shows `shared_slot_admissions` for instrumented dispatcher
windows contained in the observation. A start is counted only after the
owner submits a copy in a surplus slot after offering capacity to the guest.
It does not prove completion. Missing telemetry is not zero starts, and the
reported counts are sampled, not durable totals.
The reader skips one known journal mirror for each matching container
stdout record at the same UTC second. It reports skipped mirror lines
separately and keeps repeated samples within either stream when unpaired.
Compare starts with `shared_slot_refill_checks`: a check means spare
capacity remained after the guest was offered work and the dispatcher
reached the owner priority check. A check does not imply the owner had
eligible work or that it was safe to take the slot. No instrumented
checks does not prove the correction failed; it may not have been exercised.
The review also checks the Raiju container lifetime against the observer
interval. It rejects multipart timings as paired evidence if the captured
container started after observation began. Missing or stale host metadata
leaves the baseline explicitly unconfirmed. Container continuity is not
proof of uninterrupted worker-process activity or of an OCI outcome.

When the observer reports a critical restore window, `backlog_only` compares
its cumulative deadline volume with the observed conservative rate and the
remaining wall time. Its minimum Mbps is a lower bound: no Express traffic,
in-flight occupancy, retry time or safety allowance is added. It is not a
bandwidth setting or an admission recommendation.

When the observer can reproduce the reported slack, it includes
`cost_inputs`. The offline review independently checks the calculation
at publication time (not at the later poll) and reports
`critical_window.protected_load`. Only occupied bytes outside the protected
restore forecast are added. Copy time is rounded up once for the combined
volume, and the safety margin is deducted once. `occupancy_tipped_window`
means the same backlog at the same rate had positive slack without that
additional load, but none with it. This is not a recommendation to stop
copies. Missing inputs on older captures are unknown, not zero.

When present, `critical_window.rate_inputs` identifies the three physical
rates, configured bandwidth cap and active aggregate forecast used for that
point. The budget still uses 90% of the lowest applicable rate. The field is
diagnostic only and is not available on older snapshots. The internal
budget must reconcile to its stored inputs; older points cannot exceed
the measured and configured ceilings. If those checks fail, wait for
two healthy fresh observations. Do not edit or renew a stored point.

After upgrading, the private observation must include the independent
remaining volume of temporary restored copies (`restored_bytes`) and
the pending restore total. A positive point from an older worker that
lacks this evidence cannot grant capacity or contribute to recovery.
Check that the consolidator and workers run the same revision if
`INVALID_POINT` persists after fresh publications. Do not clear leases
or checkpoints. A known risk still blocks admission immediately.

## Stop and reverse

- Stop new Express discovery and admissions if measurements expire, the
  controller cannot prove available capacity, protected restores move into
  risk, the route changes or an OCI outcome becomes uncertain. Respect any
  operator pause or drain. Do not interrupt ordinary copies.
- Let known in-flight work reach a safe boundary. Keep uncertain reservations
  and/or checkpoints. A missing object, lease timeout or idle worker alone
  is not proof that a prior request cannot still change remote state.
- Revert to a prevalidated P0-disabled artifact through controlled maintenance
  with the same schema. Do not downgrade the database, release reservations
  by SQL, delete staged backlog or reclassify work. Compare bounded captures
  with the [reversal procedure](express-continuous-pipeline-plan.md#evidências-do-ensaio-de-reversão).
  Verify ordinary transfers resume and the identified P0 backlog remains
  fenced before considering a new approval.
- Revoke preparation and dispatch in their respective artifacts **before**
  switching builds. If a grant cannot be revoked, keep the lane held and
  investigate. Do not clear the control rows manually. Expiry, maintenance
  and a changed boot are not revocation evidence.
- Use rollback evidence format 15 on schema 171 or later. Recapture both
  sides with the same SQL if either file predates format 15. Record both
  batches in each phase while the hold is active. Check that all six
  worker components have acknowledged the open maintenance run within
  the last 30 seconds, with one build revision per phase. The two
  baselines must agree on that revision. A stale or future timestamp,
  mixed builds or inconsistent maintenance records invalidate the capture.
  Check the workers and host/database clocks before retrying; never
  edit timestamps. These acknowledgements are point-in-time evidence,
  not proof of continued liveness or permission to resume. Both
  `preparation_off` and `dispatch_off` must be true. The global
  `authorization_fingerprint` detects replaced or lost revoked controls
  even for another source. An empty control is safe for this comparison
  but does not prove that revocation itself was exercised. Check
  `discovery_scope_fingerprint` for request, job scope, preview decision
  and summary changes. The current summary can point to a newer listing
  on the same configuration. It must be preserved across maintenance.
  Require `run_ownership_verified` in both captures. An admitted batch
  needs at least one run; each link must retain its P0 priority, parent
  owner, source and STANDARD incremental child. The wave membership
  fingerprint covers the run's lifecycle, planner and selection, the
  child configuration, the wave's reapproval hold and the latest matching
  operator pause or resume marker on a paused wave. The coverage flag
  `operator_wave_pause` indicates that a pause marker was present, not
  that a checkpoint is valid. Compare the source and project pause,
  archive and drain state via `owner_holds_fingerprint` and the global
  drain via `global_drain_fingerprint`. The two batches must agree on the
  global drain and, for the same configuration, owner holds. Matching evidence
  can preserve a pause; it never authorizes resumption. The comparison
  does not replace the worker's full scope and parameter validation.
  A missing summary invalidates the capture. Only a `LISTING` cursor
  counts toward staged discovery coverage: a `LISTED` cursor identifies
  a reconciled key, not a pending page. Format 8
  cannot detect a changed dispatch batch or stale lease fields on a parked
  item. Format 9 fingerprints the current dispatch batch, lease owner, token
  and deadline without exporting their values. Matching captures indicate
  preservation only, not a valid identity or permission to resume. Format 7
  cannot rule out restore polling tasks, object restore links or a restore
  deadline on the queue item. Such records invalidate even identical
  snapshots; they do not prove AWS accepted a request. A STANDARD
  availability timestamp alone is not a restore request.
  Format 13 compares the Deep Audit part receipts and part width after
  commit, even when the upload ID and working parts have been retired.
  It also compares checksum metadata, retry policy and reasons. Only
  fingerprints leave the database. Changes in serialized text, including
  formatting, require review. If the combined part JSON, priority JSON,
  decision reason and integrity error exceed 64 MiB for the batch,
  the capture is marked truncated and cannot establish preservation.
  Working parts left without an upload ID are checked for changes, but
  they never satisfy the parked checkpoint requirement.
  The capture checks up to 10,000 import links and 1,024 preparation
  tasks. A receipt field over 32,768 characters invalidates the capture.
  `import_membership` and `sei_receipt` in baseline coverage indicate
  presence, not correctness or progress. For an interrupted STANDARD
  rehearsal require both, compare before/after, then check the parked
  task and the single queue insertion separately after authorized recovery.
  A Batch restore task invalidates the Express capture even before submission.
  The comparison also detects changes to staged
  discovery rows and to the global reservation, commit intent, or part-request
  trace, even if the reservation belongs to a different batch. It does
  not expose request IDs or establish any remote outcome.

No new OCI test or change on the production VM is required to start the
isolated engineering delivery.

## Operational evidence still required

Local regression on `13df3ab1`: all three PostgreSQL process rehearsals
passed (Sei submitting once after recovery; Raiju resuming at the last part
and committing once; process death after remote part acceptance retaining the
reservation until independently verified in the simulator). No cloud call
or live activation was performed.

To repeat the integrated reversal rehearsal locally, use a disposable
PostgreSQL database named `maintenance_test` on loopback and set
`RAIJIN_TEST_POSTGRES_URL` to its SQLAlchemy psycopg URL. Run
`python3 -m pytest tests/test_express_rollback_sql.py -k 'two_batch and postgres' -rs`
and require all five cases to pass, not skip. This test uses a separate schema, mock
providers, a synthetic schema receipt and new Python processes for the
two maintenance phases and release. It verifies the CSV comparison and
ordinary delivery with Express disabled after a clean stop, an operator
pause or a lost creation, part or commit response. In the operator pause
case, releasing maintenance must not release the paused wave or change
its saved parts, even when the original approval is presented again.
A lost creation response must leave
the original marker and `EXPRESS_CREATE_UNCONFIRMED`, but no upload ID,
lane reservation or parts. Require `--require-unconfirmed-create` for
this pair. The general pilot review must still report insufficient
checkpoint coverage: a marker alone does not establish copied bytes.
For lost part and commit responses, both batches
see the same lane-wide `express_reservation` in `baseline_coverage`.
The part case retains `express_part_requests`; the commit case retains
`express_commit_intent` and all five parts, including the one-byte tail.
Only the batch holding that reservation reports `express_reservation_in_batch`.
No uncertain outcome permits automatic replay after release, even with the
original approval. The flags do not establish the OCI outcome. The rehearsal
does not replace the host update, service restart or remote integrity checks.

Use the following order. Stop at a failed gate; no result in this list
authorizes a production write by itself.
In the JSON review, `operational_checklist` groups evidence gaps by
decision. Manual gates remain listed even when the paired files pass
their checks; do not interpret an empty category as approval.
The bundle reports the application's Express switch separately from its
revision. For the observe-only step verify `bundle_pilot_mode=DISABLED`.
Older bundles lack this evidence. This switch comes from the application
process collecting the bundle, not from each worker; verify installation
and worker acknowledgements separately in the reversal rehearsal.
The observer records separate first/last process readings for transfer
(`express_pilot_switch`) and preparation (`express_preparation_switch`).
The bundle reports `express_pilot_enabled` and `express_preparation_enabled`
for the application producing it. Review both modes: transfer disabled
alone does not establish that a build cannot list the approved prefix.
The checklist flags missing, enabled or changed readings separately from
the bundle. Older captures have unconfirmed preparation state. Only
booleans are collected, never the approved route or file identity. Two
disabled readings are not proof of worker state between polls; the
command remains read-only regardless of either switch.

Check persisted decisions separately. On schema 171 or later, run
`python3 -m app.express_shadow --count 1` inside the app container
for a quick local check without a candidate. Each `express_grants`
edge and the bundle's `runtime.json` report preparation and dispatch
state and revision plus a redacted `multipart_reserved` flag. Require
the same `ABSENT` (revision 0)
or `REVOKED` decision per control across all three observations.
In `operational_checklist`, review `persisted_preparation_grant` and
`persisted_dispatch_grant` independently:

- `UNREVOKED`: do not proceed. Expiry does not revoke a decision.
  Review the original authorized artifact and follow its revocation
  procedure. Never clear the row by hand.
- `CHANGED`: reconcile intervening decisions even if both endpoints
  show revoked. Repeat the bound check only after resolving the change.
- `UNCONFIRMED`: legacy, inaccessible or inconsistent evidence is not
  proof of absence. Check schema, lock contention and the deployment.

Also require `multipart_reserved: false` at both edges and in the bundle.
Review `operational_checklist.multipart_reservation`: `RESERVED` includes
expired and zero-byte commit reservations, `CHANGED` means the readings
disagree, and `UNCONFIRMED` includes older captures without the flag.
Stop and inspect the lane read-only with `scripts/inspect-express-window.sql`.
Never release a hold based on a timeout or on the absence of grants.
The reservation flag alone does not cover orphaned creation markers.

For a revoked dispatch also require `previous_dispatch_held: false` at
all three readings. `operational_checklist.previous_dispatch` reports
`HELD` for an unresolved last dispatch (including ambiguous membership,
an upload marker or an unreleased lease), `CHANGED` for conflicting
values and `UNCONFIRMED` for missing evidence. Inspect the original
batch before considering a different scope. This is not an inventory
of all uploads. A held or unknown handoff also prevents comparing a
scenario as an inactive baseline.

Bound observations (`--observe`, `--candidate-report` or `--prepared-scope`) stop
before polling when either decision is unknown or unrevoked, the previous
handoff is unresolved, or the lane reservation is present or unknown, and discard
the result if the final read differs or fails. Unbound diagnostics remain
available. These observations neither prove uninterrupted inactivity nor
replace the worker, rollback, UI-ASYNC or explicit authorization gates.

The observer reports P95 and maximum read time and the count of reads
that exceeded its interval. These are observer-side timings, not
consolidator latency. If reads overrun the interval, inspect the
coverage before attributing visibility delay to publication.
The same review can validate original maintenance captures using
`--rollback-discovery BEFORE.csv AFTER.csv` and
`--rollback-multipart BEFORE.csv AFTER.csv`. It invokes the existing
comparison with the corresponding coverage requirement. A preserved
database snapshot does not prove that ordinary work resumed or allow
reopening the pilot.
Missing pairs appear explicitly in the checklist. When both comparisons
pass, `rollback_capture_pairing` distinguishes coverage in the same
maintenance execution from coverage in two separate rehearsals, without
exposing the execution IDs. Separate rehearsals can show preservation in
each scenario, not that both scenarios survived one update together.
The checklist reports `SEPARATE_MAINTENANCE_EXECUTIONS` in this case.
If both baselines already name the target worker build, the checklist
reports `UNCHANGED_WORKER_REVISION`: the data may be `PRESERVED`, but a
restart alone does not prove a transition to the disabled artifact.
For a single execution, use distinct jobs for discovery and parked
multipart. Capture both baselines before either post-update snapshot.
For jobs sharing a configuration, require the same configuration revision,
scope and owner holds; discovery cursors and job-specific summaries can differ.
If these shared fields, the baseline worker revision, generation, schema
history, authorization or global reservation differ, or both
jobs claim the reservation, the checklist flags
`INCONSISTENT_MAINTENANCE_EVIDENCE`. Check the original files and repeat
the isolated rehearsal if needed; do not combine incompatible captures.
The review also compares the rollback target with the revision common to
the observer and bundle. A rollback to a different approved artifact can
still be useful evidence, but requires separate review; the report flags
the mismatch rather than attributing the rehearsal to this installation.
Collect the after-update snapshot only after all six workers acknowledge
the maintenance hold in the target revision after the transition to
`PAUSED_AFTER_UPDATE`. Reusing an earlier acknowledgement is insufficient,
even if it names the correct revision.

1. **Observe with the pilot disabled.** After the restore backlog changes,
   record the installed revision and run the shadow collector for ten
   minutes at five-second intervals. Use `express_first_file --observe`
   with the private first-file proposal on stdin. For an already
   prepared but unstarted wave, follow [the repeat procedure](#repeating-the-observation-after-preparation)
   instead. Generate the diagnostic
   bundle immediately afterward on the same boot and revision. Run
   `scripts/express-pilot-evidence.py` with `--express-only` while UI-ASYNC
   acceptance is deferred. Verify the candidate has a measured fit across
   distinct physical inputs and review the entire window for risk and gaps.
2. **Prove rollback before activation.** In an authorized isolated
   environment, record before/after format-15 captures for the same
   maintenance execution and compatible schema. Confirm the staged
   discovery (`--require-staged-discovery` on a batch with a saved listing
   cursor) and multipart coverage (`--require-checkpoint` on a parked batch),
   with no unexpected
   differences, and ordinary work resuming with P0 parked. The local
   PostgreSQL process rehearsals do not replace this operational test.
   For the lost-create case, capture a baseline with a parked creation
   marker and use `--require-unconfirmed-create` when comparing the files.
   This proves local marker retention only, not whether OCI opened an upload.
3. **Complete the separate UI-ASYNC gate.** Confirm equivalent data for all
   six global panels, publication within 30 seconds, HTTP P95 below 500 ms
   and no recurring consolidation timeouts under simultaneous use. Express
   shadow observations do not promote routes or satisfy this gate.
   For local coverage with the isolated PostgreSQL test database, run
   `pytest -s tests/test_express_raiju_restart.py -k 'postgres and queue-readers'`.
   It uses a persisted test grant, holds four simulated parts at one logical instant, publishes the
   Queue and reads it from eight authenticated sessions before releasing
   the parts and injecting restore pressure. The dispatcher does not renew
   leases during the frozen interval. HTTP timing excludes consolidation,
   the network and the browser; this is not a sustained throughput test.
   Run the process and rollback suites on separate databases or sequentially:
   the consolidator uses a database-wide advisory lock, even in test schemas.

   In the pilot build the Express summary and its restore budget must
   belong to the same publication. A current global Queue does not by
   itself guarantee a current Express estimate. If the two private writes
   diverge, keep the displayed batches for context, but do not infer
   spare bandwidth or a free Raiju. A previous risk warning may remain
   visible until its original expiry. Check the consolidator log for
   `Express observation failed` and the phase (`publish`, `queue-prepare`
   or `queue-publish`). Wait for a matched publication; do not promote a
   route, restart a transfer or request another restore to clear it.
   Rehearse with the isolated test database:
   `pytest -s tests/test_express_queue.py -k incomplete_express`.
4. **Request approval for one batch.** Record the exact project, source,
   prefix, destination and byte/object cap, plus the approved revision and
   disabled rollback artifact. Request separate authorization for the
   bounded pilot, its stop conditions and the operator attending it.
   Only then follow [one-file dispatch authorization](#one-file-dispatch-authorization).
5. **Review before expanding.** Compare ordinary throughput, restore
   deadline risk, waits, retries, occupancy and panel P95 against baseline.
   Prefer [one capture per scenario](#one-capture-per-scenario) for an
   aligned observation, or use the [delivery window report](#delivery-window-report) for the
   completed cohort and the [dispatch window report](#dispatch-window-report)
   for intervals of work. Capture the [first-dispatch backlog](#first-dispatch-backlog)
   separately while each scenario is running. Compare the three files
   [offline](#compare-lane-scenarios-offline), optionally including the
   [sampled restore reserve](#sampled-restore-reserve) and
   [global panel P95](#global-panel-p95).
   Check that the OCI receipts, object counts and durable checkpoints show
   no duplicate delivery, lost work or Express restore. If a part has an
   uncertain result, stop and retain the reservation. Automatic orphan
   recovery remains unproven without independent worker fencing and remote
   settlement evidence for the exact requests.

### One capture per scenario

For global lane comparisons only. No pilot, candidate, cloud credentials,
setup changes or artificial pressure are required to observe existing
ordinary work. This command does not replace a bound first-file
observation, the UI-ASYNC gate or rollback evidence.

Run once during normal work and once in a **separate, non-overlapping**
period of naturally occurring restore pressure. On the second run change
the output filename to `pressure.json`. Keep the files on the host:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_scenario_capture > base.json
```

Allow just over ten minutes per run. The reader samples 121 times at
five-second intervals, takes one global backlog snapshot immediately
after poll 61, then reads delivery, dispatch and restore events after the
605-second interval ends. Its start is 2.5 seconds before the first
sample. One JSON document (up to 64 KiB) goes to stdout; diagnostics go to
stderr. Do not use a TTY or merge the streams. If needed for [panel P95](#global-panel-p95),
save the diagnostic ZIP immediately afterward, not after a later refresh.

Two additional bounded, read-only PostgreSQL snapshots bracket the full
605 seconds, including the half slots outside the first and last polls.
They check the effective dispatch revision on the same snapshot as the
redacted grants. An unrevoked record alone can be expired or belong to
a different build, boot, maintenance generation or approved batch.
The snapshots contain no object keys, grant fingerprints or credentials.

- Exit 0: complete local measurements, **not** safe dispatch or approval.
  A measured negative reserve is still a valid observation.
- Exit 1: keep the JSON. Check `dispatch.lanes` for open segments,
  `delivery` and `dispatch` for missing or partial historical data, and
  `backlog` and `shadow.diagnostics.restore_slack` for live gaps.
  A timed-out historical reader yields null. After open transfers finish,
  refresh both historical reports for exactly the original interval:

  ```sh
  sudo podman exec -i -e PYTHONPATH=/app raijin-app \
    python3 -m app.express_scenario_capture --refresh < base.json > base-final.json
  ```

  Never redirect output over the input. Refresh does not repeat the
  observer or backlog and cannot repair a capped queue, missing polls or
  unsupported history. Retain the first file for review. Repeat live
  observation if necessary. Never treat an empty interval as throughput.
- Exit 2: no usable capture. Check reader revision, boot, clocks,
  PostgreSQL availability and input integrity. Do not combine observations
  from different boots/builds or manually edit the timestamps.

Compare the two files offline (use the refreshed name where applicable):

```sh
python3 -m app.express_lane_comparison --baseline base.json --pressure pressure.json
```

The same optional ZIP flags and comparison checks apply as for the
separate reports below. A single capture always includes shadow and
restore event evidence; never omit these to bypass a comparison failure.

For integrated comparisons (`control_coverage=SCENARIO_EDGES`), inspect
`scenarios.<label>.controls` and the top-level gaps:

- A baseline needs inactive grants, no observed multipart reservation
  and no Express work. A transfer-capable build with dispatch revoked is
  allowed. A pilot needs the same effective dispatch revision on both
  outer reads **and** at least one recorded Express dispatch. A pressure
  run can be inactive or active; check its state before interpreting it.
- Grant revisions must match on all four reads. Preparation must remain
  inactive. A reservation can change during an active transfer. Edge
  sampling does not prove that no transient reservation existed between
  reads or that the operator approved the test.
- Missing controls (including old captures), changed revisions, stale
  grants or contradictory labels make the result incomplete. Refresh
  cannot reconstruct controls. Keep the original measurements; deltas
  are omitted for the affected scenario, or for every scenario if the
  baseline is affected. Repeat the observation after resolving the cause.

### Delivery window report

For each separately approved comparison (baseline, pilot, pressure),
select comparable finished intervals with similar worker capacity and file
mix. Supply ISO timestamps with explicit offsets in `start` and `end`:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_delivery_evidence --start "$start" --end "$end"
```

This takes a read-only PostgreSQL snapshot. No cloud requests, pilot
changes or background collection. The build and boot IDs identify the
reader, not necessarily the workers at delivery time. The interval is
`[start, end)`, at most one hour, based on local object completion time.
The query is bounded to 10,000 receipts and 20,000 matching dispatch
segments. Shorten the interval on a limit or timeout. For adjacent
windows, sum bytes and divide by total elapsed time; do not average P95s.

- `EXPRESS` requires both frozen priority records and a matching STANDARD
  wave without restore markers. `RESTORED` includes restore history without
  expiry. `ORDINARY` is the remaining identifiable non-archive traffic.
  Preexisting objects, unresolved queue rows, incompatible priority records
  and incomplete receipts are excluded with counts. This is a local
  cross-check, not independent verification of remote contents.
- `completed_mbps` counts each eligible file's full bytes once at completion,
  even if it started earlier. Unfinished parts contribute nothing. This
  is not link utilization. `small_files` uses the direct checksum limit.
- `assisted_files` and `assisted_bytes` are **included** in completions,
  not extra transfers. They identify Express commits confirmed after a
  lost response. The completion clock is the time of local settlement, not
  the original OCI request. The worker interval still has zero byte credit;
  the report does not change occupancy, add a retry or invent a new start.
  Older reports lack these counters. Do not infer zero assisted work.
- For an assisted receipt require the queue decision, matching multipart
  verification and settlement times, consistent closed segments and exactly
  one retained `EXPRESS_MULTIPART_COMMIT_RECONCILED` event for that source,
  wave and item. A missing or conflicting event or simultaneous worker
  credit leaves the evidence partial. Check the original records; do not
  resend the object or repeat settlement to repair a report.
- Wait is queue creation to first recorded dispatch for **completed**
  files only, including holds. It cannot rule out starvation of work still
  queued. Redispatch includes checkpoint resumes, not just failures.
  Multiple positive byte credits are an accounting warning, not proof of
  a duplicate cloud upload.
- Only `OBSERVED` exits 0. `PARTIAL` means exclusions, insufficient timing
  evidence or inconsistent byte credits. Review those cases and repeat the
  same window after local finalization. Empty or capped reports are not
  evidence of zero throughput. No result grants admission or pilot approval.

### Dispatch window report

Run the same command with `--dispatches` and the same finished window to
include files that have not completed, even if there were no deliveries:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_delivery_evidence --start "$start" --end "$end" --dispatches
```

This is a separate read-only snapshot. Compare `captured_at` and the
measurement type. The same interval, timeout and classification rules
apply, with a limit of 20,000 dispatch segments, not a receipt limit.

- Starts and exits use separate clocks in `[start, end)`. A dispatch
  ending exactly at the start may contribute an exit event but no time.
  A file spanning the entire window contributes time but no new dispatch.
- `busy_seconds` sums the portions of worker intervals inside the window.
  Divide by elapsed seconds to get `mean_busy_workers` (two simultaneous
  files for the entire window means 2, not 2%). This is recorded work,
  not link utilization, provisioned capacity or proof of bytes delivered.
- Wait is queue creation to first recorded dispatch for initial starts in
  this window, including holds. A prior dispatch outside the window still
  makes a later start a redispatch. Neither report covers never-started
  work. Inspect the live backlog separately before ruling out starvation.
- `retry_returns` counts recorded transient and automatic OCI 401 returns
  to the queue, not SDK attempts. `checkpoint_holds` counts cooperative
  stops and recorded Express window closures, not all redispatches.
- Open, reconciled, overlapping intervals for the same file or inconsistent
  clocks make the affected lane's occupancy unknown and the report
  `PARTIAL`. Wait for finalization and repeat the same window. Unmatched
  records are reported separately. A cap, timeout or missing sample is
  not evidence of idle workers. No result changes admission or authorizes
  a pilot.

#### Retained restore events

The dispatch reader also returns global `restore_events` in the same
read-only snapshot and time range, including when no dispatch completed.
These are **records**, not distinct objects, remote requests or charges:

- `batch_submissions` counts local Batch job submission receipts. It
  does not establish acceptance or availability of every object.
- `individual_accepted`, `individual_in_progress` and `individual_rejected`
  distinguish accepted responses, previous work already running and
  explicit rejection or denial. Other results include checks that
  stopped before submission. An approval is not itself an AWS request.
- `deadline_reapprovals` counts the recorded local deadline transition,
  not the time the temporary copy disappeared in AWS. Other reapprovals,
  including failed availability checks and unfamiliar messages, are
  separate. Do not add these events to expired backlog.
- A missing wave/source association or either frozen Express marker
  requires review. Stop and inspect the wave; never dismiss a P0 restore
  signal because another identity record is missing. Above 10,000
  matching events the reader withholds all event totals. In either
  case a complete dispatch comparison is unavailable.

The offline comparator reports `restore_event_changes` (scenario minus
baseline) once per scenario. Use reports with the same event coverage.
Missing history, an ambiguous submission and retention can hide outcomes;
zero records do not establish no cloud calls. Verify attempts,
per-object evidence and checkpoint continuity separately. Differences
alone do not establish causation.

### First-dispatch backlog

While observing each scenario, take a current snapshot, not a historical
window. No AWS/OCI access, configuration changes or worker claims:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_delivery_evidence --backlog
```

The global and single-wave readers support up to **32,768 open entries**
before excluding previously dispatched work. This limit is separate from
the delivery receipt limit. The operator command uses one read-only
repeatable-read snapshot, fetching up to 2,048 rows at a time and computing
the exact waiting percentile across all pages per lane. No per-file
identifiers are returned. The 250 ms statement and 100 ms lock ceilings
(or stricter local settings) still apply per fetch. A separate two-second
cursor budget is checked between pages and before accepting a result.
The total command time includes initialization and may exceed this budget.

Above the cap, `OBJECT_LIMIT` withholds all counts. A timeout aborts
the report (exit 2). Neither is evidence of an empty queue. For diagnosis
only, add `--wave-id ID`; do not combine snapshots taken at different
times as a global count. This command is not part of screen refresh.

- The report covers AVAILABLE, READY, RETRY_WAIT, MULTIPART_RESUME and
  LEASED rows. Terminal work, including failures and reapproval outside
  the open queue, is not counted. Check the wave report separately.
- `previously_dispatched` counts open rows with both a dispatch timestamp
  and a recorded worker segment. A lease attempt alone is not a dispatch.
  Inconsistent evidence, orphaned multipart progress and unconfirmed
  leases are excluded with `PARTIAL`, not counted as fresh work.
- `pending_files` counts the remaining first-dispatch backlog, grouped
  by lane and one current condition. It includes recorded holds, future
  availability, scheduled retries and reservations. An inactive pilot,
  scope mismatch or outstanding global multipart reservation keeps an
  Express item in `PILOT_HELD`, even if a retry is scheduled.
- `OUTSIDE_DISPATCH_WINDOW` means an otherwise unheld Express item's
  availability or retry is at or after the current authorization deadline.
  Waiting for that timer alone cannot release the file under this grant.
  Review the approved scope and schedule before considering a separate
  authorization. Do not reset the retry or infer a restore expiry. The
  comparison's `outside_dispatch_window_files` is a subset of
  `other_pending_files`, not extra work or an eligible wait.
- `max_age_s` runs from enqueue. Only `WAITING` reports `p95_due_s` and
  `max_due_s`, measured from the latest of enqueue, availability and
  scheduled retry. They include earlier pauses. WAITING does not prove
  dispatch eligibility: budget, credentials, capacity and final worker
  checks still apply. Rising waits with little or no first-dispatch
  activity warrant investigation, not automatic priority escalation.
- The report emits aggregates, not keys or credentials. `EMPTY` means
  no first-dispatch backlog in scope, not no active copies. No status
  grants permission to run a pilot.

### Compare lane scenarios offline

For each scenario, save the global backlog **during** the interval, and
the delivery and dispatch reports for that same interval **after** it
ends. Aim for the same backlog offset. Supply a baseline and at least one
other scenario. A pressure comparison does not require running a pilot.

```sh
python3 -m app.express_lane_comparison \
  --baseline base-delivery.json base-dispatch.json base-backlog.json \
  --pressure pressure-delivery.json pressure-dispatch.json pressure-backlog.json
```

Use `--pilot` with the same three report types only for evidence from a
separately authorized pilot. Labels are operator supplied, not proof of
the switch state. Use one reader revision and boot, disjoint windows of
equal length (up to one hour), no Express completions or dispatches in
the baseline, and complete global reports (64 KiB per file).
Separate reports return `control_coverage=NOT_MEASURED`: use these for
metric analysis only, not to establish pilot or baseline control state.
Do not mix them with integrated captures.

Changes are scenario minus baseline by lane. Missing comparisons are
null. Delivered throughput, dispatch occupancy and queued work describe
different populations. A snapshot of expired work is not an expiry
count over time, and waiting without a recorded first dispatch does not
prove starvation. Check file mix, holds and snapshot offsets first.

Exit 0 means compared, 1 means incomplete (empty report, no common
delivery lane or pilot missing Express dispatch), and 2 rejects invalid
inputs. No result grants pilot permission or replaces UI-ASYNC acceptance.

### Sampled restore reserve

During **each** comparison interval, run the global observer with
`--explain`. This is a measurement, not a dispatch or authorization:

```sh
sudo podman exec -e PYTHONPATH=/app raijin-app \
  python3 -m app.express_shadow --count 121 --interval 5 --explain
```

Save each JSON output separately. Capture the global backlog in another
terminal during that observation. Use the same polling cadence across
scenarios. The first and last polls must both be within the corresponding
delivery/dispatch interval [start, end), within one polling interval of
their respective edges. For example, for 121 polls five seconds apart,
use a 605-second window starting at the first poll rounded down to whole
seconds, provided the last poll falls in its last five seconds. Check
the actual timestamps and wait until the interval ends before reading
completions and dispatches. Do not trim or relabel mismatched evidence.

```sh
python3 -m app.express_lane_comparison \
  --baseline base-delivery.json base-dispatch.json base-backlog.json base-shadow.json \
  --pressure pressure-delivery.json pressure-dispatch.json pressure-backlog.json pressure-shadow.json
```

- `diagnostics.restore_slack` measures the smallest reconciled reserve
  across restore deadlines, minus time elapsed since publication, before
  charging any simulated file. `minimum_at` is a poll time, not an expiry.
  A positive publication can cross zero while still fresh. Nonpositive
  polls are not distinct expirations or proof that Express caused harm.
- The observer counts polls with no protected deadline separately from
  unavailable estimates. A partial or superseded veto still warns, but
  cannot quantify the full reserve. Repeated reads are not independent
  physical measurements. A positive reserve alone does not permit a copy.
- `minimum_slack_change_seconds` is global, not per lane. Negative values
  indicate less sampled reserve than baseline. No measured deadline on
  either side gives a null change; incomplete polling, overruns or
  unavailable samples also flag the scenario as incomplete. Review the
  individual minima even then. Supplying three files for every scenario
  omits the comparison entirely; never infer zero change from omission.

### Global panel P95

Optional offline comparison only. Add a local diagnostic ZIP for every
scenario or for none. Collect each ZIP just after the window ends, on
the same build and VM boot as the readers. No server access or additional
HTTP load is generated by this command. The optional shadow JSON still
works independently of the ZIP:

```sh
python3 -m app.express_lane_comparison \
  --baseline base-delivery.json base-dispatch.json base-backlog.json base-shadow.json \
  --baseline-bundle base.zip \
  --pressure pressure-delivery.json pressure-dispatch.json pressure-backlog.json pressure-shadow.json \
  --pressure-bundle pressure.zip
```

For a separately approved pilot, include `--pilot-bundle` alongside
`--pilot`. The ZIP must cover the **same** [start, end) window as the
dispatch and delivery counts, not the last ten minutes before ZIP creation.
The standalone UI review retains its existing (start, end] convention.

- `scenarios.<label>.http` shows coverage and the six global panel P95s.
  Only persisted GET 200 responses contribute latency. Persisted 304s
  help show coverage, not latency. Project reads do not enter the metric.
- Require at least ten minutes, 20 persisted 200s per panel and gaps
  no longer than 60 seconds including the edges. Process restarts,
  uncertain history retention, unverified routes, missing snapshots,
  pending jobs over 30 seconds, fallback reads, waiting, HTTP errors
  or unhealthy control evidence can make a change unavailable.
- `panel_p95_change_ms` subtracts baseline from the scenario **per panel**.
  Positive means slower. A missing comparison is null, not zero. A P95
  of 500 ms or higher triggers review even if the difference is negative.
  A slow but otherwise comparable measurement retains its numeric change.
  Inspect the gaps even when the command exits 1.
- This measures retained server response timings for one process. It
  does not establish simultaneous users, browser latency, route parity,
  publication delay or absence of recurring timeouts. It does not count
  as UI-ASYNC acceptance or authorize pilot activity.
