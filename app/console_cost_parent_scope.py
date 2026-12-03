"""Bound COW retention to the document actually owned by the parent writer.

Standalone frames retain their original global semantics. A scoped parent
must not freeze every unrelated project's changing waves during its lifetime:
that would make retention proportional to unrelated transfer traffic.
"""

from sqlalchemy import select


def _selection(connection, current, frame):
    from app import console_cost_parent_state as state
    row = state.head(connection, current['tenant_id'])
    if not row or row['active_scope'] is None:
        return None
    job = state.get_job(connection, current['tenant_id'], row['active_scope'], row['active_id'])
    if not job or job['frame_generation'] != frame['generation']:
        return None
    if row['active_scope'] not in {'source', 'project'}:
        raise ValueError('Invalid financial frame scope owner')
    return row['active_scope'], row['active_id']


def _members(connection, current, selection, identities):
    from app import console_cost_parent_state as state
    if selection[0] == 'source':
        return {selection[1]} & set(identities)
    result = set()
    identities = sorted(set(identities))
    for offset in range(0, len(identities), 1000):
        result.update(connection.scalars(select(state.owners.c.source_id).where(
            state.owners.c.tenant_id == current['tenant_id'], state.owners.c.project_id == selection[1],
            state.owners.c.source_id.in_(identities[offset:offset+1000]))))
    return result


def quantities(connection, current, frame, scopes):
    from app import console_read_models as rm, console_cost_frames as frames
    from app import console_cost_wave_frames as waves
    selected = _selection(connection, current, frame)
    if selected is None:
        return scopes
    scopes = frames._scopes(scopes)
    identities = [identity for scope, identity in scopes if scope == 'wave' and identity <= frame['wave_frontier']]
    owners = {}
    for offset in range(0, len(identities), 1000):
        page = identities[offset:offset+1000]
        saved = dict(connection.execute(select(waves.copies.c.wave_id, waves.copies.c.source_id).where(
            frames._key(waves.copies, current['tenant_id'], frame['generation']), waves.copies.c.wave_id.in_(page))).all())
        owners.update(saved)  # Includes explicit absence; it overrides live facts.
        missing = [identity for identity in page if identity not in saved]
        if missing:
            owners.update(connection.execute(select(rm.facts.facts.c.entity_id, rm.facts.facts.c.source_id).where(
                rm.facts.facts.c.tenant_id == current['tenant_id'], rm.facts.facts.c.entity_type == 'waves',
                rm.facts.facts.c.entity_id.in_(missing))).all())
    source_ids = {identity for scope, identity in scopes if scope == 'source'} | {owner for owner in owners.values() if owner is not None}
    members = _members(connection, current, selected, source_ids)
    return [(scope, identity) for scope, identity in scopes
        if (identity in members if scope == 'source' else owners.get(identity) in members)]


def wave_changes(connection, current, frame, values, owner_candidates):
    selected = _selection(connection, current, frame)
    if selected is None or not values:
        return values
    ids = {owner for owners in owner_candidates.values() for owner in owners if owner is not None}
    members = _members(connection, current, selected, ids)
    return {identity: packet for identity, packet in values.items() if owner_candidates[identity] & members}
