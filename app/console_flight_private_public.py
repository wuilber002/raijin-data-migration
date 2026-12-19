"""Pure adapter from one verified private manifest to the public envelope.

This module performs no I/O and grants no reader approval.  A protected
publication owner must first prove storage verification and exact scope
identity, then compare this result with the legacy response during rollout.
"""
from sqlalchemy import func, select

from app import console_flight_private_dto as private
from app import console_flight_public_scope as public


MAX_PUBLIC_PAGES = 4096


def empty(*, scope_type, scope_id, source_name, now, truncated=False):
    """Reproduce the legacy early-return envelope for a scope without waves."""
    if (scope_type not in ('GLOBAL', 'SOURCE', 'RUN', 'PROJECT')
            or type(scope_id) is not int
            or (scope_type == 'GLOBAL') != (scope_id == 0)
            or scope_type != 'GLOBAL' and scope_id <= 0
            or type(truncated) is not bool
            or (scope_type in ('SOURCE', 'PROJECT'))
            != (source_name is not None)
            or source_name is not None and (
                type(source_name) is not str or not source_name)):
        raise ValueError('Invalid empty private public scope')
    return {'waves': [], 'generated_at': now, 'truncated': truncated,
            'source_id': scope_id if scope_type == 'SOURCE' else None,
            'project_id': scope_id if scope_type == 'PROJECT' else None,
            'source_name': source_name}


def _pages(values, kind, names):
    if type(values) is not list:
        raise ValueError('Invalid private public page collection')
    output = []
    expected_after = 0
    for value in values:
        page = private.validate_lane_page(value, kind, names)
        if page['after'] != expected_after:
            raise ValueError('Private public page chain changed')
        output.extend(page['items'])
        if page['next'] is None:
            expected_after = None
        elif expected_after is None:
            raise ValueError('Private public page follows EOF')
        else:
            expected_after = page['next']
    if values and expected_after is not None:
        raise ValueError('Incomplete private public page chain')
    return output


def compose(*, scope_type, scope_id, membership, truncated, manifest, waves,
            observed_pages, forecast_pages, now):
    """Compose public data from canonical verified private values only."""
    if (scope_type not in ('GLOBAL', 'SOURCE', 'RUN', 'PROJECT')
            or type(scope_id) is not int
            or (scope_type == 'GLOBAL') != (scope_id == 0)
            or scope_type != 'GLOBAL' and scope_id <= 0
            or type(membership) is not list or type(truncated) is not bool):
        raise ValueError('Invalid private public scope')
    manifest = private.validate_paged_manifest(manifest)
    materials = [private.validate_wave(value) for value in waves]
    identities = [item.get('wave_id') for item in membership
                  if type(item) is dict]
    if (len(identities) != len(membership)
            or any(set(item) != {'wave_id', 'source_id'}
                   for item in membership)
            or len(set(identities)) != len(identities)
            or sorted(identities) != [item['wave_id'] for item in materials]
            or manifest['wave_count'] != len(materials)
            or manifest['wave_descriptions'] != [[
                item['wave_id'], item['source_id'], item['wave']['name']]
                for item in materials]
            or manifest['observed_page_count'] != len(observed_pages)
            or manifest['forecast_page_count'] != len(forecast_pages)):
        raise ValueError('Private public membership changed')
    owners = {item['wave_id']: item['source_id'] for item in membership}
    if any(owners.get(item['wave_id']) != item['source_id']
           for item in materials):
        raise ValueError('Private public ownership changed')
    names = {item['wave_id']: item['wave']['name'] for item in materials}
    observed = _pages(observed_pages, 'OBSERVED', names)
    forecast = _pages(forecast_pages, 'FORECAST', names)

    source_id = scope_id if scope_type == 'SOURCE' else None
    project_id = scope_id if scope_type == 'PROJECT' else None
    source_name = None
    if scope_type == 'SOURCE':
        values = {item['source']['name'] for item in materials
                  if item['source_id'] == scope_id}
        if len(values) != 1 or len(materials) != len([
                item for item in materials if item['source_id'] == scope_id]):
            raise ValueError('Private public source label changed')
        source_name = values.pop()
    elif scope_type == 'PROJECT':
        values = {item['project']['name'] for item in materials
                  if item['project_id'] == scope_id and item['project']}
        if len(values) != 1 or len(materials) != len([
                item for item in materials if item['project_id'] == scope_id]):
            raise ValueError('Private public project label changed')
        source_name = values.pop()
    elif scope_type == 'RUN' and any(
            item['run_id'] != scope_id for item in materials):
        raise ValueError('Private public run changed')

    idle = None
    active_pipeline = False
    if source_id is not None:
        idle = manifest['idle_by_source'].get(str(source_id))
        if idle is None:
            raise ValueError('Private public idle source changed')
        active_pipeline = any(item['run'] is not None
            and item['run']['status'] not in ('COMPLETED', 'HISTORICAL')
            for item in materials)
    return public.compose(scope={'wave_ids': identities,
            'truncated': truncated}, materials=materials,
        observed_phases=observed, forecast_phases=forecast, now=now,
        source_id=source_id, project_id=project_id,
        source_name=source_name, idle_breakdown=idle,
        active_pipeline=active_pipeline,
        governance_by_run=manifest['restore_governance_by_run'],
        forecast_sampled_at=manifest['sampled_at'])


def load(connection, current, *, now, source_id=None, run_id=None,
         project_id=None, expected_generation=None):
    """Load a completed private candidate; this still grants no approval."""
    from app import console_flight_scope_builds as scopes
    from app import console_source_raw_epochs as raw

    owner = scopes.current(connection, current, source_id=source_id,
                           run_id=run_id, project_id=project_id)
    if (expected_generation is not None
            and owner['generation'] != expected_generation):
        raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_OWNER_CHANGED')
    return _load_owner(connection, current, owner, now=now)


def _load_owner(connection, current, owner, *, now):
    """Consume the validated scope from this read, never a cross-request cache."""
    from app import console_flight_private_dto_builds as builds
    from app import console_flight_private_dto_verifications as verifications
    from app import console_source_raw_epochs as raw

    if (owner['state'] != 'DONE' or owner['phase'] != 'DONE'
            or owner['lane_state'] not in ('DONE', 'EMPTY')
            or (owner['lane_state'] == 'DONE')
            != (owner['lane_generation'] is not None)):
        raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_NOT_READY')
    if owner['lane_state'] == 'EMPTY':
        from app import console_flight_scope_labels as labels
        if (owner['wave_count'] != 0 or owner['membership']
                or owner['truncated']):
            raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_EMPTY_CHANGED')
        label = labels.get(connection, current,
            generation=owner['generation'], scope_type=owner['scope_type'],
            scope_id=owner['scope_id'],
            source_version=owner['source_version'])
        return empty(scope_type=owner['scope_type'], scope_id=owner['scope_id'],
            source_name=label['source_name'], now=now, truncated=False)
    generation = owner['lane_generation']
    job = builds._get(connection, current, generation)
    verification = verifications._row(connection, current, generation)
    if job['state'] != 'DONE':
        raise raw.Unavailable('BOARD_DTO_NOT_READY')
    manifest = builds._load(job['manifest_json'], builds.MAX_MANIFEST,
                            'BOARD_DTO_MANIFEST_INCOMPATIBLE')
    if (verification['state'] != 'DONE'
            or verification['materials_digest'] != job['materials_digest']
            or verification['manifest_sha256'] != manifest['sha256']
            or manifest['materials_digest'] != job['materials_digest']
            or manifest['wave_count'] != owner['wave_count']):
        raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_VERIFICATION_CHANGED')
    total_pages = manifest['observed_page_count'] + manifest[
        'forecast_page_count']
    if total_pages > MAX_PUBLIC_PAGES:
        raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_PAGE_BUDGET')

    wave_rows = list(connection.execute(select(
        builds.wave_rows.c.wave_id, builds.wave_rows.c.source_id,
        builds.wave_rows.c.protocol,
        func.substr(builds.wave_rows.c.payload_json, 1,
                    builds.MAX_MATERIAL + 1)).where(
            builds.wave_rows.c.tenant_id == current['tenant_id'],
            builds.wave_rows.c.generation == generation).order_by(
                builds.wave_rows.c.wave_id).limit(owner['wave_count'] + 1)))
    page_rows = list(connection.execute(select(
        builds.page_rows.c.kind, builds.page_rows.c.ordinal,
        builds.page_rows.c.protocol, builds.page_rows.c.after_cursor,
        builds.page_rows.c.next_cursor,
        func.substr(builds.page_rows.c.payload_json, 1,
                    builds.MAX_PAGE + 1)).where(
            builds.page_rows.c.tenant_id == current['tenant_id'],
            builds.page_rows.c.generation == generation).order_by(
                builds.page_rows.c.kind,
                builds.page_rows.c.ordinal).limit(total_pages + 1)))
    if len(wave_rows) != owner['wave_count'] or len(page_rows) != total_pages:
        raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')

    digest = builds.INITIAL_DIGEST
    waves = []
    for wave_id, source, protocol, encoded in wave_rows:
        if protocol != builds.PROTOCOL:
            raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
        value = builds._load(encoded, builds.MAX_MATERIAL,
                             'FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
        try:
            value = private.validate_wave(value)
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            raise raw.Unavailable(
                'FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED') from error
        canonical = builds._encoded(value, builds.MAX_MATERIAL,
                                    'FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
        if canonical != encoded or (value['wave_id'], value['source_id']) != (
                wave_id, source):
            raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
        digest = builds._digest(digest, 'WAVE', wave_id, encoded)
        waves.append(value)

    names = {value['wave_id']: value['wave']['name'] for value in waves}
    pages = {'OBSERVED': [], 'FORECAST': []}
    for kind in ('OBSERVED', 'FORECAST'):
        selected = [row for row in page_rows if row.kind == kind]
        expected_count = manifest[kind.lower() + '_page_count']
        if (len(selected) != expected_count
                or [row.ordinal for row in selected]
                != list(range(1, expected_count + 1))):
            raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
        after = 0
        for row in selected:
            if row.protocol != builds.PROTOCOL or row.after_cursor != after:
                raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
            value = builds._load(row[5], builds.MAX_PAGE,
                                 'FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
            try:
                value = private.validate_lane_page(value, kind, names)
            except (ValueError, TypeError, KeyError, OverflowError) as error:
                raise raw.Unavailable(
                    'FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED') from error
            canonical = builds._encoded(value, builds.MAX_PAGE,
                                        'FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
            if (canonical != row[5] or value['after'] != row.after_cursor
                    or value['next'] != row.next_cursor):
                raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_STORAGE_CHANGED')
            digest = builds._digest(digest, kind, row.ordinal, canonical)
            pages[kind].append(value)
            after = row.next_cursor
    if digest != job['materials_digest']:
        raise raw.Unavailable('FLIGHT_SCOPE_PUBLIC_DIGEST_CHANGED')
    return compose(scope_type=owner['scope_type'], scope_id=owner['scope_id'],
        membership=owner['membership'], truncated=owner['truncated'],
        manifest=manifest, waves=waves, observed_pages=pages['OBSERVED'],
        forecast_pages=pages['FORECAST'], now=now)
