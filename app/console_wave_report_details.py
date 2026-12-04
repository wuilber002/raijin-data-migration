"""Fixed-size diagnostic samples for the private report builder.

Selection uses applied derived indexes. Only those identities can cross the
existing bounded point-detail adapter; no request or sample creates work or
grants a transfer lease.
"""

import json

from sqlalchemy import select

from app import console_read_facts as facts

FAILURE_SAMPLE_SIZE = 1000


def failed_queue_sample(view, wave_id):
    from app import console_read_models as rm, console_read_panels as panels
    if panels.current(view.session) is not view:
        raise RuntimeError('Report sample requires the private builder context')
    current = rm.state(view.connection)
    if (type(wave_id) is not int or wave_id <= 0 or current['tenant_id'] != view.tenant
            or not current['baseline_complete'] or not current['capture_enabled'] or current['state'] != 'SHADOW'
            or not facts.ready(view.connection, view.tenant)
            or not rm.scopes.covers_reader(view.connection, 'wave', wave_id)):
        raise rm.ProjectionUnavailable('Amostra de falhas aguardando cobertura do relatório.')
    table = facts.facts
    identities = list(view.connection.scalars(select(table.c.entity_id).where(
        table.c.tenant_id == view.tenant, table.c.entity_type == 'transfer_queue_items',
        table.c.wave_id == wave_id, table.c.state == 'FAILED')
        .order_by(table.c.entity_id.desc()).limit(FAILURE_SAMPLE_SIZE)))
    items = {}
    for offset in range(0, len(identities), 512):
        items.update({item['id']: item for item in view.point_details('transfer_queue_items',
            identities[offset:offset+512], ('id', 'priority_details_json', 'decision_reason'), failed_wave_id=wave_id)})
    return [items[identity] for identity in identities if identity in items]


def evidence_for_item(item):
    """One original item's evidence, without its unrelated scheduling fields."""
    try:
        details = json.loads(item['priority_details_json'] or '{}')
    except (TypeError, ValueError):
        details = {}
    evidence = details.get('last_transfer_error') if isinstance(details, dict) else None
    if not isinstance(evidence, dict):
        evidence = {'message': item['decision_reason'] or 'Permanent transfer failure'}
    return evidence


def transfer_failure_groups(items):
    """Preserve the original report grouping and descending-ID sample order."""
    groups = {}
    for item in items:
        evidence = evidence_for_item(item)
        signature = json.dumps(evidence, sort_keys=True, default=str)
        group = groups.setdefault(signature, dict(evidence=evidence, objects=0, sample_queue_item_ids=[]))
        group['objects'] += 1
        if len(group['sample_queue_item_ids']) < 5:
            group['sample_queue_item_ids'].append(item['id'])
    return list(groups.values())
