"""Compensable, private wave-state contributions for future project summaries.

These cells are not a readiness certificate. Existing ledgers require an
explicit bounded replay, and readers must fence coverage and pending writes.
"""
import json
import re

VERSION = 1
PREFIX = 'project-wave-state:'
INVALID = 'project-wave-state-invalid'
_STATE = re.compile(r'[A-Z0-9_]{1,64}\Z')
MAX_SOURCES = 32
MAX_STATES = 64
MAX_CELL = 256


def encode(kind, row):
    if kind != 'waves':
        return {}
    source, state = row.get('source_id'), row.get('status')
    owner_valid = type(source) is int and 0 < source < 2**63
    valid = owner_valid and type(state) is str and _STATE.fullmatch(state) is not None
    return {'project_wave_count_version': VERSION, 'project_wave_count_invalid': not valid,
            'project_wave_count_source': source if owner_valid else None,
            'project_wave_count_state': state if valid else None}


def contributions(payload):
    """Return deltas for a versioned ledger packet, not a public count."""
    if not payload or 'project_wave_count_version' not in payload:
        return {}  # Legacy packet: replay must add, never subtract, its cell.
    source, state = payload.get('project_wave_count_source'), payload.get('project_wave_count_state')
    if (type(payload.get('project_wave_count_version')) is not int
            or payload['project_wave_count_version'] != VERSION
            or payload.get('project_wave_count_invalid') is not False
            or type(source) is not int or not 0 < source < 2**63
            or type(payload.get('s')) is not int or payload.get('s') != source
            or type(state) is not str or _STATE.fullmatch(state) is None
            or type(payload.get('t')) is not str or payload['t'] != state):
        owner = ('source',source) if type(source) is int and 0<source<2**63 and type(payload.get('s')) is int and payload.get('s')==source else ('global',0)
        return {(owner[0],owner[1],INVALID): {'objects': 1}}
    return {('source', source, PREFIX + state): {'objects': 1}}


def prepare_upgrade(connection):
    """Rewind only wave-ledger replay for active projection namespaces.

    Explicit migration/administration must call this; it neither scans waves
    nor promotes any reader. The normal Root budget pays the replay.
    """
    from sqlalchemy import select, update
    from app import console_read_models as rm, console_read_facts as facts
    owners=select(rm.control.c.tenant_id).where(rm.control.c.id.in_((1,2)),rm.control.c.capture_enabled.is_(True))
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id.in_(owners),
        facts.checkpoint.c.entity_type=='waves').values(cursor_id=0,done=False))


def read(view, source_ids):
    """Read covered private counts only inside an admitted Root builder.

    This is not a project publication certificate: membership, project and
    other inputs require independent coverage and final/read-time checks.
    """
    from sqlalchemy import func, inspect, select, text
    from app import main, console_read_models as rm, console_read_panels as panels, console_read_facts as facts
    from app import console_source_report_pages as pages
    from app.production_migrations import REVISION_TABLE, MIGRATION_DESCRIPTIONS, migration_checksum
    if panels.current(view.session) is not view:
        raise RuntimeError('Project wave counts require the admitted Root builder')
    if (type(source_ids) not in (list,tuple) or len(source_ids)>MAX_SOURCES
            or any(type(item) is not int or not 0<item<2**63 for item in source_ids)
            or len(set(source_ids))!=len(source_ids)):
        raise ValueError('Invalid project wave count scope')
    def unavailable():
        raise rm.ProjectionUnavailable('Contagens de waves ainda sem cobertura comprovada.')
    def check():
        current=pages._check(view)
        if (not current['baseline_complete'] or not current['capture_enabled'] or current['state']!='SHADOW'
                or current['generation']!=generation):unavailable()
        if view.connection.scalar(select(facts.checkpoint.c.done).where(
                facts.checkpoint.c.tenant_id==view.tenant,facts.checkpoint.c.entity_type=='waves')) is not True:
            unavailable()
        if rm.capture_namespace.pending(view.connection,view.tenant,entity_type='waves'):
            unavailable()
        if view.connection.scalar(select(rm.cells.c.dimension).where(rm.cells.c.tenant_id==view.tenant,
                rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,rm.cells.c.dimension==INVALID)) is not None:
            unavailable()
    generation=pages._check(view)['generation']
    if not inspect(view.connection).has_table(REVISION_TABLE):unavailable()
    checksum=view.connection.scalar(text(f'SELECT checksum FROM {REVISION_TABLE} WHERE version=128'))
    if checksum!=migration_checksum(128,MIGRATION_DESCRIPTIONS[128]):unavailable()
    check()
    result={}
    for source in source_ids:
        if (not rm.scopes.source_allowed(view.connection,source)
                or view.connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None):unavailable()
        if view.connection.scalar(select(rm.cells.c.dimension).where(rm.cells.c.tenant_id==view.tenant,
                rm.cells.c.scope_type=='source',rm.cells.c.scope_id==source,rm.cells.c.dimension==INVALID)) is not None:
            unavailable()
        rows=view.connection.execute(select(rm.cells.c.dimension,
            func.substr(rm.cells.c.metrics_json,1,MAX_CELL+1)).where(rm.cells.c.tenant_id==view.tenant,
            rm.cells.c.scope_type=='source',rm.cells.c.scope_id==source,
            rm.cells.c.dimension.like(PREFIX+'%')).order_by(rm.cells.c.dimension).limit(MAX_STATES+1)).all()
        if len(rows)>MAX_STATES:unavailable()
        for dimension,raw in rows:
            state=dimension[len(PREFIX):]
            if not _STATE.fullmatch(state) or not isinstance(raw,str) or len(raw)>MAX_CELL:unavailable()
            try:
                def unique(pairs):
                    value={}
                    for key,item in pairs:
                        if key in value:raise ValueError('Duplicate key')
                        value[key]=item
                    return value
                value=json.loads(raw,object_pairs_hook=unique,parse_constant=rm._reject_json_constant)
                number=value['objects'] if type(value) is dict and set(value)=={'objects'} else None
                if type(number) is not int or not 0<number<2**63:unavailable()
            except (ValueError,TypeError,KeyError,RecursionError):unavailable()
            result[state]=result.get(state,0)+number
            if result[state]>=2**63:unavailable()
    check()
    return dict(sorted(result.items()))
