"""Paid initial-inventory publication, not a second Root or a domain scan.

Bulk pages only copy already-applied inventory members. The domain packet cap
is unchanged; this derived copy has its own explicit physical-row/page/time
caps, one page in memory, and a source rotation after EVERY page.
"""
import time

from sqlalchemy import text,update
from app import console_preparation_timing as timing

MAX_PAGES=16
MAX_ROWS=16000
MAX_SOURCES=8
MAX_SECONDS=.75


def _clock():return time.monotonic()


def advance(connection,current,page_size):
    from app import console_read_models as rm,console_executive_readiness as ready
    if type(page_size) is not int or not 1<=page_size<=1000:raise ValueError('Invalid publication page budget')
    paid=connection.info.get('console_projection_budget')
    if not paid or paid[0] is not connection.get_transaction():raise RuntimeError('Publication requires the Root transaction')
    actual=rm.state(connection)
    if (rm.generation_context.slot()!=1 or (actual['tenant_id'],actual['generation'],actual['version'])
            !=(current['tenant_id'],current['generation'],current['version'])
            or not actual['capture_enabled'] or actual['baseline_complete'] or actual['state']=='SUSPENDED'):
        raise rm.ProjectionUnavailable('Publicação aguarda o Root ativo da preparação inicial.')
    started=_clock();remaining=paid[1]-started
    if remaining<=.01:return None
    # Reserve half the remaining admitted time for source/project snapshots and
    # acknowledgements. Never turn a fast SQL page into an unbounded unit.
    deadline=min(paid[1],started+min(MAX_SECONDS,remaining/2))
    def check():
        if _clock()>=paid[1]:raise rm.ProjectionUnavailable('Orçamento de publicação esgotado; checkpoint preservado.')
    def sql_budget(until):
        if connection.dialect.name=='postgresql':
            milliseconds=max(1,min(3000,int((until-_clock())*1000)))
            connection.execute(text(f"SET LOCAL statement_timeout = '{milliseconds}ms'"))
    with connection.begin_nested():
        copied=processed=pages=0;touched=set()
        while pages<MAX_PAGES and processed<MAX_ROWS and len(touched)<MAX_SOURCES and _clock()<deadline:
            # The short slice decides whether to START another page. Its SQL
            # gets the remaining hard Root deadline, not a last-millisecond
            # soft timeout that would repeatedly roll back a productive turn.
            sql_budget(paid[1])
            result=ready.advance_inventory(connection,current,min(page_size,MAX_ROWS-processed))
            if not result['processed']:break
            pages+=1;processed+=result['processed'];copied+=result.get('copied_objects',0)
            touched.update(result['touched']);check()
        if not processed:
            # Restore Root's ordinary statement policy if this opportunity is
            # donated to its existing shared work. Savepoint rollback also
            # restores it if a page failed.
            if connection.dialect.name=='postgresql':connection.execute(text("SET LOCAL statement_timeout = '3000ms'"))
            return None
        timing.phase('publication')
        sql_budget(paid[1]);check()
        version=int(current['version'])+1
        scopes={('source',identity) for identity in touched}
        for scope,identity in sorted(scopes):
            check();rm._publish(connection,current,scope,identity,version)
        check();rm._publish_projects(connection,current,scopes,version,force=True)
        check();rm.panels.publish(connection,current,scopes,version)
        check()
        timing.phase('checkpoint')
        connection.execute(update(rm.control).where(rm.control.c.id==rm.generation_context.slot()).values(
            version=version,updated_at=rm.now(),consecutive_failures=0))
        check()
        return dict(state=current['state'],processed=0,inventory_processed=processed,published=len(touched),version=version,
            preparation_lane='PUBLICATION',pending_checks_deferred=True,input_seconds=0.,
            publication_metrics_scope='ALL_EXECUTIVE_PATHS_V1',
            publication_seconds=max(0.,_clock()-started),publication_pages=pages,
            publication_copied_objects=copied,publication_row_limit=min(MAX_ROWS,MAX_PAGES*page_size))
