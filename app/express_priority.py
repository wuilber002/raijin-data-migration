"""Frozen pipeline decisions. P0 is not a numeric urgency bonus or a lease."""
from dataclasses import dataclass
import json
from math import isfinite

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, CheckConstraint, select

metadata = MetaData()
policies = Table('transfer_wave_priorities', metadata,
    Column('wave_id', BigInteger, primary_key=True),
    Column('source_id', BigInteger, nullable=False),
    Column('pipeline_run_id', BigInteger, nullable=False),
    Column('configuration_id', BigInteger, nullable=False),
    Column('revision', Integer, nullable=False),
    Column('priority', Integer, nullable=False),
    Column('prefix', String(1024), nullable=False),
    Column('bucket', String(255), nullable=False),
    Column('destination', String(255), nullable=False),
    Column('route', String(1024), nullable=False),
    CheckConstraint('priority BETWEEN 0 AND 20'),
    CheckConstraint("priority <> 0 OR length(prefix) > 0"))


@dataclass(frozen=True)
class Decision:
    value: int
    origin: str

    def evidence(self):
        return dict(effective_priority=self.value, priority_origin=self.origin)


def scoring_priority(details, source):
    """P0 never competes on the urgency scale. Only P1–P20 override the bonus."""
    if isinstance(details, dict) and details.get('priority_origin') == 'PIPELINE':
        priority = details.get('effective_priority')
        if type(priority) is int and 1 <= priority <= 20:
            return priority
    return source


def resolve(pipeline, source):
    if pipeline is not None:
        if type(pipeline) is not int or not 0 <= pipeline <= 20:
            raise ValueError('Invalid pipeline priority')
        return Decision(pipeline, 'PIPELINE')
    if source is None or source == 999:
        return Decision(999, 'DEFAULT')
    if type(source) is not int or not 1 <= source < 999:
        raise ValueError('Invalid source priority')
    return Decision(source, 'SOURCE')


def freeze(session, wave, run, config, source):
    """Only new waves receive an explicit decision. No historical backfill."""
    if not config or config.legacy:
        return
    params = json.loads(config.parameters_json)
    if params.get('pipeline_priority') is None:
        return
    from app import main
    priority = resolve(params['pipeline_priority'], source.business_priority).value
    if (not wave.id or not run.id or not config.id or
            not source.id == wave.source_id == run.source_id == config.source_id or
            not wave.pipeline_run_id == run.id == config.pipeline_run_id or
            wave.creation_configuration_id != config.id):
        raise ValueError('Inconsistent pipeline ownership')
    prefix = run.selection_prefix or ''
    if priority == 0 and (config.mode != 'dynamic' or params.get('incremental') is not True
            or not prefix.strip('/') or prefix != params.get('approved_prefix')
            or len(prefix.encode('utf-8')) > 1024 or any(ord(c) < 32 for c in prefix)
            or prefix.startswith(('/', main.pipeline_prefixes.MARKER))
            or not main.source_key_in_scope(source, prefix)
            or run.selection_storage_class != 'STANDARD'
            or params.get('approved_bucket') != source.s3_bucket
            or params.get('approved_destination') != source.destination_bucket
            or params.get('approved_route') != source.destination_prefix):
        raise ValueError('Unapproved Express scope')
    session.execute(policies.insert().values(wave_id=wave.id, source_id=source.id,
        pipeline_run_id=run.id, configuration_id=config.id, revision=config.revision,
        priority=priority, prefix=prefix, bucket=source.s3_bucket,
        destination=source.destination_bucket, route=source.destination_prefix))


def for_wave(session, wave):
    if not wave.pipeline_run_id or not wave.creation_configuration_id:
        return None
    policy = session.execute(select(policies).where(policies.c.wave_id == wave.id)).first()
    if policy and (policy.source_id, policy.pipeline_run_id, policy.configuration_id) != (
            wave.source_id, wave.pipeline_run_id, wave.creation_configuration_id):
        raise ValueError('Wave priority ownership changed')
    return policy


def ordinary(wave_id):
    """P0 cannot bypass shared admission via legacy claims or handoffs."""
    return wave_id.not_in(select(policies.c.wave_id).where(policies.c.priority == 0))


def shared_capacity(session, snapshot, candidate, now, *, claim=False):
    try:
        return _capacity(session, snapshot, candidate, now, claim)
    except (KeyError, TypeError, ValueError, ArithmeticError, AttributeError):
        return 'UNKNOWN_BUDGET'


def _capacity(session, snapshot, candidate, now, claim):
    """Check one physical lane. A claimant must lease in the same transaction.

    Advisory callers never lock. A competing claimant skips the controller,
    then retries on a subsequent turn rather than waiting behind another claim.
    """
    from app import main, restore_slack
    from app.console_read_facts import timestamp
    if snapshot.get('availability') != 'AVAILABLE' or not snapshot.get('payload'):
        return 'UNAVAILABLE'
    budget = snapshot['payload']
    if (not snapshot.get('generation') or type(snapshot.get('version')) is not int
            or snapshot['version'] < 0 or timestamp(snapshot.get('computed_at')) != timestamp(budget.get('observed_at'))):
        return 'UNKNOWN_VERSION'
    observed = timestamp(budget['observed_at'])
    until = timestamp(budget['valid_until'])
    if not observed or not until or not observed < until <= observed + restore_slack.TTL:
        return 'UNKNOWN_BUDGET'
    if budget.get('reason') != 'OBSERVED':
        return 'UNAVAILABLE'
    rate = budget.get('conservative_mbps')
    slack = budget.get('minimum_slack_seconds')
    if (type(rate) not in (int, float) or not isfinite(rate) or rate <= 0
            or not isinstance(budget.get('windows'), list)
            or bool(budget['windows']) != (slack is not None)
            or (slack is not None and (type(slack) not in (int, float) or not isfinite(slack)))):
        return 'UNKNOWN_BUDGET'
    busy = budget.get('occupancy') or {}
    accounted = busy.get('batches')
    if (not isinstance(accounted, dict) or len(accounted) > restore_slack.MAX_ACTIVE
            or busy.get('leased_objects') != len(accounted)):
        return 'OCCUPANCY_UNCERTAIN'
    lane = main.RuntimeLaneControlState
    query = select(lane.approved_workers, lane.effective_worker_cap).where(lane.id == 1)
    if claim:
        query = query.with_for_update(skip_locked=True)
    limits = session.execute(query).first()
    if not limits:
        return 'CONTROLLER_UNAVAILABLE'
    queue = main.TransferQueueItem
    leases = session.execute(select(queue.id, queue.size_bytes, queue.dispatch_batch_id,
        queue.lease_expires_at).where(queue.state == 'LEASED').limit(restore_slack.MAX_ACTIVE + 1)).all()
    if len(leases) >= min(*limits, restore_slack.MAX_ACTIVE):
        return 'NO_WORKER'
    size = candidate.size_bytes
    if type(size) is not int or size < 0:
        return 'UNKNOWN_SIZE'
    for row in leases:
        if (candidate.id == row.id or row.size_bytes < 0 or not row.lease_expires_at
                or timestamp(row.lease_expires_at) <= timestamp(now)):
            return 'OCCUPANCY_UNCERTAIN'
        if str(row.id) not in accounted:
            size += row.size_bytes
        elif not row.dispatch_batch_id or row.dispatch_batch_id != accounted[str(row.id)]:
            return 'OCCUPANCY_UNCERTAIN'
    return restore_slack.simulate(budget, size, now)


def eligible(policy, source, obj):
    from app import main
    return (policy.priority == 0 and policy.wave_id == obj.wave_id
        and policy.source_id == source.id == obj.source_id
        and policy.bucket == source.s3_bucket and policy.destination == source.destination_bucket
        and policy.route == source.destination_prefix and obj.is_current_revision
        and obj.storage_class == 'STANDARD' and not obj.archive_status
        and obj.restore_requested_at is None and obj.restore_expires_at is None
        and obj.object_key.startswith(policy.prefix) and main.source_key_in_scope(source, obj.object_key)
        and obj.destination_object_key == main.resolve_destination_object_key(source, obj.object_key))
