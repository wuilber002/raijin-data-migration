"""Isolate executive coverage per source using bounded metadata, not inventory.

Published points remain immutable. A missing/changed member is represented
explicitly, never omitted or assigned zero. Other proven members remain usable.
This does not waive producer health, membership limits or pending healthy inputs.
"""
from copy import deepcopy

from sqlalchemy import select, text

from app import console_inventory_generations as inventory, console_read_scope as scopes

MAX_SOURCES = 5000
REASONS = {
    'DISCOVERY_FAILED': 'Falha no discovery. Corrija a source e execute novamente o discovery.',
    'DISCOVERY_NOT_COMPLETE': 'Discovery ainda não concluído.',
    'SUMMARY_PREPARING': 'Inventário em consolidação; aguardando publicação completa desta source.',
    'CONSOLIDATION_PAUSED': 'Consolidação desta source pausada administrativamente.',
    'SUMMARY_INVALID': 'Dados persistidos desta source inconsistentes; necessária revisão da consolidação.',
}
PROVIDER_ERRORS = {
    'PermanentRedirect': 'AWS PermanentRedirect: revise a região e o endpoint do bucket.',
    'AccessDenied': 'AWS AccessDenied: revise as permissões de acesso ao bucket.',
    'InvalidClientTokenId': 'AWS InvalidClientTokenId: revise as credenciais e a role.',
    'ExpiredToken': 'AWS ExpiredToken: renove as credenciais de acesso.',
    'NoSuchBucket': 'AWS NoSuchBucket: confirme o bucket configurado.',
}


def placeholder(source):
    return dict(source_id=source['id'], source_name=source['name'],
        aws=dict(account_id=None, region=source.get('aws_region'), bucket_name=source.get('s3_bucket'),
            bucket_tier='—', bucket_files=None, bucket_size_bytes=None),
        oci=dict(region='—', bucket_name=source.get('destination_bucket'), bucket_tier='STANDARD',
            bucket_files=None, bucket_size_bytes=None), percentage=dict(files=None, size=None),
        inventory_status='UNKNOWN', inventory_generation=None, inventory_completed_at=None,
        partial_inventory=dict(is_rediscovery=False, awaiting_publication=True),
        source_last_transfer_unix_timestamp=None)


def _valid_row(row):
    from app import executive_summary_csv as csv
    try:
        # Same strict per-source validation for UI/manual/scheduled consumers.
        # This pure bounded row check performs no query or external operation.
        csv._row(row, csv.Format())
        return True
    except (ValueError,KeyError,TypeError,AttributeError,OverflowError,OSError):
        return False


def _last_complete(row):
    previous = deepcopy(row)
    previous['partial_inventory'] = dict(is_rediscovery=False, awaiting_publication=False)
    if not _valid_row(previous):
        return None
    return dict(generation=previous['inventory_generation'], completed_at=previous['inventory_completed_at'],
        aws_files=previous['aws']['bucket_files'], aws_bytes=previous['aws']['bucket_size_bytes'],
        oci_files=previous['oci']['bucket_files'], oci_bytes=previous['oci']['bucket_size_bytes'],
        source_last_transfer_unix_timestamp=previous['source_last_transfer_unix_timestamp'])


def project_view(connection, current, project_id, payload):
    """At most5001 catalog rows plus indexed coverage heads/cursors; no writes.

The last point can predate a newly added, removed or failed source. Reconcile
membership before exposing it; exact persisted numbers only survive their own
generation proof. No missing member suppresses another member's publication.
"""
    from app import console_read_models as rm
    sources = list(connection.execute(text('SELECT id,name,aws_region,s3_bucket,destination_bucket,status,'
        'discovery_generation,discovery_completed_at,discovery_requested_at,'
        'discovery_inventory_objects,discovery_objects_inserted,discovery_size_bytes,'
        'substr(discovery_error,1,512) AS safe_error_candidate FROM sources '
        'WHERE migration_project_id=:id ORDER BY id LIMIT 5001'), {'id': project_id}).mappings())
    if len(sources) > MAX_SOURCES:
        raise rm.ProjectionUnavailable('EXECUTIVE_EXPORT_SOURCE_LIMIT')
    original = payload.get('sources')
    if (not isinstance(original, list) or len(original) > MAX_SOURCES
            or type(payload.get('source_count')) is not int or payload['source_count'] != len(original)
            or any(not isinstance(row, dict) or type(row.get('source_id')) is not int for row in original)
            or len({row['source_id'] for row in original}) != len(original)):
        raise rm.ProjectionUnavailable('EXECUTIVE_SNAPSHOT_INVALID')
    by_id = {row['source_id']: row for row in original}
    ids = [source['id'] for source in sources]
    heads = {row['source_id']: row for row in connection.execute(select(inventory.heads).where(
        inventory.heads.c.tenant_id == current['tenant_id'], inventory.heads.c.source_id.in_(ids))).mappings()} if ids else {}
    building_counts=rm.executive_readiness.publication_counts(connection,current,heads)
    cursors = {}
    clocks = {}
    turns = {}
    if ids:
        cursor_rows = list(connection.execute(select(scopes.cursors).where(
            scopes.cursors.c.tenant_id == current['tenant_id'], scopes.cursors.c.entity_type.in_(
                (rm.executive_readiness.KIND,rm.executive_readiness.PROGRESS,rm.executive_readiness.TURN)),
            scopes.cursors.c.owner_id.in_(ids))).mappings())
        cursors = {row['owner_id']:row for row in cursor_rows if row['entity_type']==rm.executive_readiness.KIND}
        clocks = {row['owner_id']:row for row in cursor_rows if row['entity_type']==rm.executive_readiness.PROGRESS}
        turns = {row['owner_id']:row for row in cursor_rows if row['entity_type']==rm.executive_readiness.TURN}
    # Copy each source only once below; do not transiently duplicate the whole
    #16MiB source list a second time in the web process.
    result = {key: deepcopy(value) for key,value in payload.items() if key != 'sources'}
    rows = []
    available = []
    progress_counts = dict(not_started=0, in_progress=0, completed=0, unavailable=0)
    for source in sources:
        identity = source['id']
        row = deepcopy(by_id.get(identity) or placeholder(source))
        head = heads.get(identity)
        cursor = cursors.get(identity)
        reason = None
        if source['status'] == 'DISCOVERY_FAILED':
            reason = 'DISCOVERY_FAILED'
        elif inventory.completion(source) is None:
            reason = 'DISCOVERY_NOT_COMPLETE'
        elif head and head['paused']:
            reason = 'CONSOLIDATION_PAUSED'
        elif (not head or head['active_token'] != inventory.completion(source)
                or head['active_generation'] != row.get('inventory_generation')
                or head['building_generation'] or head['rebuild_requested']
                or row.get('inventory_status') != 'COMPLETE'
                or (row.get('partial_inventory') or {}).get('awaiting_publication')
                or (not current['baseline_complete'] and (not cursor or not cursor['done']
                    or not rm.executive_readiness._matches(current, cursor, source)))):
            reason = 'SUMMARY_PREPARING'
        elif not _valid_row(row):
            reason = 'SUMMARY_INVALID'
        row['source_name'] = source['name']
        if reason:
            # Keep the actual persisted last complete point untouched in DB;
            # these columns denote the CURRENT inventory, not historic totals.
            previous = _last_complete(row)
            row = placeholder(source)
            row['last_complete_inventory'] = previous
            state = 'BLOCKED' if reason in {'DISCOVERY_FAILED', 'CONSOLIDATION_PAUSED', 'SUMMARY_INVALID'} else 'PREPARING'
            provider = next((code for code in PROVIDER_ERRORS
                if code in (source['safe_error_candidate'] or '')), None) if reason == 'DISCOVERY_FAILED' else None
            row['summary'] = dict(state=state, reason_code=reason,
                message=PROVIDER_ERRORS[provider] if provider else REASONS[reason], provider_code=provider)
            if reason in {'SUMMARY_PREPARING', 'CONSOLIDATION_PAUSED'}:
                row['summary']['preparation'] = rm.executive_readiness.preparation(current,source,head,cursor,
                    clocks.get(identity),turns.get(identity),building_counts.get(head['building_generation']) if head else None)
        else:
            row['summary'] = dict(state='AVAILABLE', reason_code=None, message=None, provider_code=None)
            available.append(row)
        progress = source_delivery_progress(row)
        row['delivery_progress'] = progress
        state = progress['state']
        progress_counts['completed' if state == 'completed_empty' else state] += 1
        rows.append(row)
    rows.sort(key=lambda row: (row['source_name'] or '', row['source_id']))
    complete = len(available) == len(rows)
    totals = dict(total_files=sum(row['aws']['bucket_files'] for row in available),
        total_size_bytes=sum(row['aws']['bucket_size_bytes'] for row in available),
        total_oci_files=sum(row['oci']['bucket_files'] for row in available),
        total_oci_size_bytes=sum(row['oci']['bucket_size_bytes'] for row in available))
    totals['total_copied_percentage'] = (totals['total_oci_size_bytes'] * 100 / totals['total_size_bytes']
        if totals['total_size_bytes'] else 0)
    result.update(sources=rows, source_count=len(rows), source_progress_counts=progress_counts,
        inventory_available=complete,
        coverage=dict(state='COMPLETE' if complete else 'PARTIAL', available_sources=len(available),
            blocked_sources=sum(row['summary']['state'] == 'BLOCKED' for row in rows),
            preparing_sources=sum(row['summary']['state'] == 'PREPARING' for row in rows),
            total_sources=len(rows)),
        available_totals=totals if available or not rows else {key: None for key in totals},
        **{key: value if complete else None for key, value in totals.items()})
    return result


def source_delivery_progress(row):
    """Classify a coverage-checked, persisted source without reading objects."""
    if row['summary']['state'] != 'AVAILABLE':
        return dict(state='unavailable', percentage=None)
    files, size = row['aws']['bucket_files'], row['aws']['bucket_size_bytes']
    confirmed = row['oci']['bucket_files']
    if not files:
        return dict(state='completed_empty', percentage=100)
    if confirmed == files:
        return dict(state='completed', percentage=100)
    if not confirmed:
        return dict(state='not_started', percentage=0)
    # Zero-byte files count toward completion even when they add no volume.
    value = (row['oci']['bucket_size_bytes'] / size if size else confirmed / files) * 100
    return dict(state='in_progress', percentage=min(99.99, value))
