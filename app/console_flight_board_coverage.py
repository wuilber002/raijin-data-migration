"""Fenced historical-coverage audit for one private board lane cohort.

The audit revalidates every persisted reference, its exact frozen lane and the
per-source idle companions in one short PostgreSQL transaction.  It
deliberately does not persist a rollout receipt or approve a reader: the public
DTO remains a separate gate that is not covered here.
"""
import hashlib
import json
import time

from sqlalchemy import select, text

from app import console_flight_board_composition as composition
from app import console_flight_board_control as control
from app import console_flight_board_inputs as board_inputs
from app import console_flight_board_requests as requests
from app import console_flight_board_storage as storage
from app import console_flight_idle_builds as idle_builds
from app import console_flight_lane_builds as lanes
from app import console_read_models as rm
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
SCOPE = 'BOARD_COHORT_HISTORICAL_COVERAGE_PRIVATE'
COVERED = ('objects', 'restore_attempts', 'tasks', 'observed_lane',
           'ready_forecast', 'capacity_basis', 'idle_breakdown')
NOT_COVERED = ('public_dto', 'rollout')
MAX_PACKET = 16384


def _digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    if len(encoded) > MAX_PACKET:
        raise raw.Unavailable('BOARD_COVERAGE_PACKET_EXCEEDS_BUDGET')
    return hashlib.sha256(encoded.encode('ascii')).hexdigest()


def _basis(row, current, job, member):
    try:
        value, encoded = requests._basis(row['basis_json'], current,
            row['source_id'], row['wave_id'], require_current=False)
    except (ValueError, TypeError, KeyError, OverflowError) as error:
        raise raw.Unavailable('BOARD_COVERAGE_BASIS_INCOMPATIBLE') from error
    if (value['version'] != job['source_version']
            or value['waves'] != [[member['id'], member['source_id'],
                                   member['name']]]):
        raise raw.Unavailable('BOARD_COVERAGE_BASIS_CHANGED')
    return value, hashlib.sha256(encoded.encode('ascii')).hexdigest()


def _forecast_rates(job):
    return {source[0]: (source[1], source[3])
            for source in job['cursor']['forecast']['sources']}


def _member(connection, current, job, lane_generation, lane_digest, member,
            rates):
    source, wave = member['source_id'], member['id']
    row = requests._decode(requests._row(
        connection, current, source, wave), current)
    if (row['state'] != 'DONE' or row['phase'] != 'DONE'
            or row['lane_generation'] != lane_generation):
        raise raw.Unavailable('BOARD_COVERAGE_REQUEST_PENDING')
    basis, basis_digest = _basis(row, current, job, member)
    rate = basis['rates'][0]
    expected = rates.get(source)
    bytes_per_second = max(1., float(rate[1]) * 1_000_000 / 8)
    if (expected is None or expected[0] != bytes_per_second
            or expected[1] != rate[2]):
        raise raw.Unavailable('BOARD_COVERAGE_CAPACITY_CHANGED')

    manifest_row = composition._read(connection, source, wave)
    manifest = composition.validate_retirement(manifest_row, source, wave,
        current['tenant_id'], current['generation'], row['execution_id'])
    if (manifest_row['lane_generation'] != lane_generation
            or manifest['lane_digest'] != lane_digest
            or manifest['commit_fenced'] is not True):
        raise raw.Unavailable('BOARD_COVERAGE_MANIFEST_UNFENCED')
    evidence = composition._evidence(connection, current, source, wave,
                                     row['execution_id'])
    if evidence != manifest['evidence']:
        raise raw.Unavailable('BOARD_COVERAGE_EVIDENCE_CHANGED')
    return dict(source_id=source, wave_id=wave,
                execution_id=row['execution_id'],
                basis_digest=basis_digest,
                manifest_digest=_digest(manifest))


def _assess(connection, current, lane_generation):
    """Revalidate one cohort while the caller owns the final raw-change fence."""
    marker = connection.info.get('console_board_coverage_fence')
    if marker is not connection.get_transaction():
        raise RuntimeError('Board coverage requires the fenced transaction')
    storage.preflight(connection, mandatory=True)
    policy = control.get(connection, lock=True)
    if policy['mode'] != 'ACTIVE':
        raise raw.Unavailable('BOARD_COVERAGE_DISABLED')
    job = lanes._get(connection, current, lane_generation)
    if (job['protocol'] != 2 or job['state'] != 'DONE'
            or job['phase'] != 'DONE' or not job['cohort']):
        raise raw.Unavailable('BOARD_COVERAGE_LANE_INCOMPLETE')
    # _lane_packet validates membership and the exact digest.  The complete
    # cohort is then checked member by member below.
    job, lane_digest = composition._lane_packet(connection, current,
        job['cohort'][0]['source_id'], job['cohort'][0]['id'], lane_generation)
    members = job['cohort']
    identities = {(member['source_id'], member['id']) for member in members}
    if len(identities) != len(members):
        raise raw.Unavailable('BOARD_COVERAGE_COHORT_INCOMPATIBLE')

    request_rows = list(connection.execute(select(
        requests.requests.c.source_id, requests.requests.c.wave_id,
        requests.requests.c.state).where(
        requests.requests.c.tenant_id == current['tenant_id'],
        requests.requests.c.generation == current['generation'],
        requests.requests.c.lane_generation == lane_generation)
        .order_by(requests.requests.c.source_id,
                  requests.requests.c.wave_id).limit(len(members) + 1)))
    if ({(row.source_id, row.wave_id) for row in request_rows} != identities
            or len(request_rows) != len(identities)):
        raise raw.Unavailable('BOARD_COVERAGE_REQUEST_COHORT_CHANGED')
    if any(row.state != 'DONE' for row in request_rows):
        raise raw.Unavailable('BOARD_COVERAGE_REQUEST_PENDING')
    manifest_rows = list(connection.execute(select(
        composition.manifests.c.source_id,
        composition.manifests.c.wave_id).where(
            composition.manifests.c.tenant_id == current['tenant_id'],
            composition.manifests.c.generation == current['generation'],
            composition.manifests.c.lane_generation == lane_generation)
        .order_by(composition.manifests.c.source_id,
                  composition.manifests.c.wave_id).limit(len(members) + 1)))
    if ({(row.source_id, row.wave_id) for row in manifest_rows} != identities
            or len(manifest_rows) != len(identities)):
        raise raw.Unavailable('BOARD_COVERAGE_MANIFEST_COHORT_CHANGED')
    if any(raw.pending(connection, source) for source in {value[0]
                                                         for value in identities}):
        raise raw.Unavailable('BOARD_COVERAGE_RAW_PENDING')
    wave_ids = [member['id'] for member in members]
    if connection.execute(select(rm.facts.panel_jobs.c.scope_id).where(
            rm.facts.panel_jobs.c.tenant_id == current['tenant_id'],
            rm.facts.panel_jobs.c.family == board_inputs.FAMILY,
            rm.facts.panel_jobs.c.scope_id.in_(wave_ids)).limit(1)).first():
        raise raw.Unavailable('BOARD_COVERAGE_POINT_PENDING')

    rates = _forecast_rates(job)
    evidence = [_member(connection, current, job, lane_generation,
                        lane_digest, member, rates) for member in members]
    try:
        idle_evidence=idle_builds.attached_results(
            connection,current,lane_generation)
    except (rm.ProjectionUnavailable, ValueError) as error:
        raise raw.Unavailable('BOARD_COVERAGE_IDLE_INCOMPLETE') from error
    if ({item['source_id'] for item in idle_evidence}
            != {member['source_id'] for member in members}):
        raise raw.Unavailable('BOARD_COVERAGE_IDLE_COHORT_CHANGED')
    idle_evidence=[dict(source_id=item['source_id'],
                        sampled_at=timestamp(item['sampled_at']).isoformat(),
                        idle_breakdown=item['idle_breakdown'])
                   for item in idle_evidence]
    # Re-read the sealed lane after all independent references were compared.
    final = lanes._get(connection, current, lane_generation)
    if composition._lane_digest(final) != lane_digest:
        raise raw.Unavailable('BOARD_COVERAGE_LANE_CHANGED')
    packet = dict(protocol=PROTOCOL, scope=SCOPE,
        tenant_id=current['tenant_id'], generation=current['generation'],
        lane_generation=lane_generation, source_version=job['source_version'],
        sampled_at=timestamp(job['sampled_at']).isoformat(),
        covered=list(COVERED), not_covered=list(NOT_COVERED), evidence=evidence,
        idle_evidence=idle_evidence,
        historical_coverage_verified=True, coverage_verified=False,
        reader_approved=False)
    _digest(packet)
    return packet


def assess_fenced_in_own_transaction(engine, lane_generation, *,
                                     budget_seconds=2.):
    """Run the non-persisting cohort audit under the existing final fence."""
    if (type(lane_generation) is not str or len(lane_generation) != 32
            or any(character not in '0123456789abcdef'
                   for character in lane_generation)
            or type(budget_seconds) not in (int, float)
            or isinstance(budget_seconds, bool)
            or not .1 <= float(budget_seconds) <= 30.):
        raise ValueError('Invalid board coverage audit')
    with rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise raw.Unavailable('BOARD_COVERAGE_ROOT_BUSY')
        connection.info['console_projection_budget'] = (
            connection.get_transaction(), time.monotonic() + float(budget_seconds))
        connection.execute(text("SET LOCAL lock_timeout='100ms'"))
        connection.execute(text("SELECT set_config('statement_timeout', :timeout, true)"),
            {'timeout': str(max(100, int(float(budget_seconds) * 1000))) + 'ms'})
        current = rm.state(connection)
        storage.preflight(connection, mandatory=True)
        if control.get(connection, lock=True)['mode'] != 'ACTIVE':
            raise raw.Unavailable('BOARD_COVERAGE_DISABLED')
        composition._commit_fence(connection)
        connection.info['console_board_coverage_fence'] = connection.get_transaction()
        return _assess(connection, current, lane_generation)
