# Wave completion golden rule

An ordinary wave receives completion preference when confirmed, prepared
statistics show strictly fewer than 5% of both its files and bytes remain.
Exactly 5% does not qualify. Empty, inconsistent or unavailable totals do not
grant preference. A completed wave has no remaining executable tail.

The rule applies to cross-source selection, source-local claims and cooperative
handoff. It can choose STANDARD files ahead of safe restored backlog, including
tails that previously lost their turn. Existing urgent/critical expiry checks
and unknown-duration restore protections run first. Authorized Express P0
admission retains its existing path and all capacity checks.

Within the ordinary lane: expiry risk, then completion preference, then the
existing retry/fresh alternation and source rotation. Retry/fresh alternation is
preserved within a preferred tail. Admitted objects are not interrupted.
A finishing wave with a live copy retains preference over another finishing
wave. Without an executable tail it cannot reserve the slot. Ties among
equivalent finishing waves retain the existing deterministic source ordering.

Completion preference never authorizes an object: source/project pauses,
drains, endpoint/authentication checks, future retries, expired restores,
uncertain multipart reservations, row locks and worker/byte limits remain
effective. No runnable tail means no reserved idle slot. Pausing or blocking a
wave releases its scheduling preference. No AWS restore is requested by this
rule.

Evidence comes from the existing background source-wave statistics table:
same wave/source/creation identity and current status, no failed/stale flag,
and an observation no older than 90 seconds (nor from the future).
Each read is capped at 256 wave packets and 8 KiB per packet; exceeding these
bounds conservatively declines preference. No raw inventory count or scan is
introduced. A pending or stale measurement falls back to the existing policy.

Global decisions and dispatch batches retain the explicit completion-rule
reason. The Queue translates this reason in EN-US/PT-BR without changing
priority/status colors or using the P0 identity. After deployment, inspect
these recorded reasons and the prepared statistics for the affected waves;
do not infer eligibility from rounded percentages alone.
