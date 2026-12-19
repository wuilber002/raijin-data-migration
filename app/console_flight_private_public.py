"""Pure adapter from one verified private manifest to the public envelope.

This module performs no I/O and grants no reader approval.  A protected
publication owner must first prove storage verification and exact scope
identity, then compare this result with the legacy response during rollout.
"""
from app import console_flight_private_dto as private
from app import console_flight_public_scope as public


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
        governance_by_run=manifest['restore_governance_by_run'])
