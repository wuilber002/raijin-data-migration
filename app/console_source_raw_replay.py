"""Optional raw wakeups share Root's existing apply/flush transaction.

No installation, enumeration, new worker, route flag or certification lives
here. Until the explicit raw contract is installed, PostgreSQL performs only
the small catalog probe. Scoped pilots and replacement contexts never drain
canonical raw signals as if they had applied complete cross-source inputs.
This is still staged: closure, hot-signal fairness and incompatible-scope
quarantine must be completed before real installation/certification.
"""
from sqlalchemy import inspect, select
from sqlalchemy.exc import DBAPIError

from app import console_generation_context as context
from app import console_source_raw_epochs as raw


def _page(connection,current,limit):
    if not limit or context.slot()!=1 or connection.dialect.name!='postgresql':return [],'OFF'
    if not inspect(connection).has_table(raw.control.name):return [],'NOT_INSTALLED'
    from app import console_read_models as rm
    if rm.scopes.configuration(connection)['source_ids'] is not None:return [],'GLOBAL_COVERAGE_REQUIRED'
    try:
        with connection.begin_nested():
            raw._admitted(connection)
            if not raw.ready(connection):return [],'INCOMPATIBLE'
            control=raw._read_control(connection)
            # No locked row or highwater: a later coalesced token cannot be
            # acknowledged using this receipt; a late low sequence is seen
            # on a subsequent turn. Unknown rows are preserved, not filtered
            # before LIMIT through an unbounded pending-history scan.
            query=select(raw.changes).order_by(raw.changes.c.queue_seq,raw.changes.c.source_id,
                raw.changes.c.kind,raw.changes.c.identity_id).limit(limit)
            return [raw._receipt(dict(row),control) for row in connection.execute(query).mappings()],'ACTIVE'
    except (raw.Unavailable,ValueError,KeyError,TypeError):return [],'INCOMPATIBLE'
    except DBAPIError as error:
        if error.connection_invalidated:raise
        return [],'UNAVAILABLE'


def fetch(connection,current,limit):
    """At most limit input rows, including duplicate/fanout receipt overhead."""
    from app import console_read_models as rm
    if type(limit) is not int or not 0<=limit<=1000:raise ValueError('Invalid Root input limit')
    if not limit:return dict(selected=[],receipts=[],work=[],overhead=0,state='RESERVED')
    prefer_raw=int(current['version'])%4==3
    quota=min(raw.MAX_PAGE,max(1,limit//4)) if limit>1 or prefer_raw else 0
    receipts,state=_page(connection,current,quota)
    available=limit-len(receipts)
    selected=rm.capture_namespace.fetch(connection,current,available) if available else []
    if not receipts and not selected and not quota:
        receipts,state=_page(connection,current,1)
    stamp=rm.now()
    work=[dict(entity_type=row['kind'],entity_id=row['identity_id'],bootstrap=False,
        tenant_id=current.get('capture_tenant_id') or current['tenant_id'],queued_at=stamp,changed_at=stamp,
        source_id=None,previous_source_id=None) for row in receipts]
    raw_identities={(row['entity_type'],row['entity_id']) for row in work}
    combined=work+selected if prefer_raw else selected+work
    return dict(selected=selected,receipts=receipts,work=rm.capture_namespace.compact(combined),
        overhead=len(receipts)-len(raw_identities),state=state)


def acknowledge(connection,current,inputs,consumed):
    """After *all* ordinary Root apply/syncs, never inferred from inbox empty."""
    applied=set(consumed)
    receipts=[row for row in inputs['receipts'] if (row['kind'],row['identity_id']) in applied]
    if not receipts:return 0
    from app import console_read_models as rm
    stamp=rm.now()
    work=[dict(entity_type=row['kind'],entity_id=row['identity_id'],queued_at=stamp,changed_at=stamp,
        source_id=None,previous_source_id=None) for row in receipts]
    try:
        with connection.begin_nested():
            # Replacement wakeups precede active ACK in the very same TX.
            # Ownership is conservatively unknown rather than the subscriber
            # source, which need not be the native entity's owner.
            rm.generation_rebuild.mirror(connection,current,work,consumed)
            return raw.acknowledge(connection,receipts)['acknowledged']
    except (raw.Unavailable,ValueError,KeyError,TypeError):return 0
    except DBAPIError as error:
        if error.connection_invalidated:raise
        return 0
