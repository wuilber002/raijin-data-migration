"""Bounded control-plane head lookups for sequential source configurations.

These are small operational metadata rows, read only by the existing panel
producer. Promoted HTTP reads still serve its persisted DTO. Recovery runs can
inherit an earlier queue_position, so oldest/newest surrogate ID is not enough.
"""
from sqlalchemy import Index,func,inspect,literal_column,select,text
from sqlalchemy.schema import CreateIndex

NAMES=('ix_dynamic_pipeline_source_order','ix_dynamic_pipeline_source_active_order')


def rank(table):
    # Literal contract constants keep expression/partial indexes usable even
    # with PostgreSQL generic prepared plans. No user-provided SQL is accepted.
    return func.coalesce(func.nullif(table.c.queue_position,literal_column('0')),table.c.id)


def active(table):
    return (table.c.scheduled_restores.is_(True),table.c.status.not_in((
        literal_column("'COMPLETED'"),literal_column("'HISTORICAL'"))))


def register(table):
    result=[]
    for name,only_active in zip(NAMES,(False,True)):
        existing=next((index for index in table.indexes if index.name==name),None)
        if existing is None:
            options={}
            if only_active:
                from sqlalchemy import and_
                predicate=and_(*active(table))
                options=dict(postgresql_where=predicate,sqlite_where=predicate)
            existing=Index(name,table.c.source_id,rank(table),table.c.id,**options)
        result.append(existing)
    return result


def install(connection,metadata):
    """Two indexes only; no replay, capture enrollment or scheduling policy."""
    table=metadata.tables.get('dynamic_pipeline_runs')
    if table is None or not inspect(connection).has_table(table.name):return
    # SQLite reflection omits expression indexes. Inspect their bounded names
    # directly, rather than either attempting duplicates or issuing redundant
    # DDL on every older feature migration. IF NOT EXISTS still guards races.
    if connection.dialect.name=='sqlite':
        existing=set(connection.scalars(text("SELECT name FROM sqlite_master WHERE type='index' "
            "AND tbl_name=:table AND name IN (:first,:second) LIMIT 2"),
            dict(table=table.name,first=NAMES[0],second=NAMES[1])))
    else:
        existing={index['name'] for index in inspect(connection).get_indexes(table.name)}
    for index in register(table):
        if index.name not in existing:connection.execute(CreateIndex(index,if_not_exists=True))


def head(session,model,source,*,only_active=False):
    if (type(source) is not int or not 0<source<2**63 or type(only_active) is not bool
            or model.__tablename__!='dynamic_pipeline_runs'):
        raise ValueError('Exact source pipeline metadata lookup required')
    table=model.__table__
    query=select(model).where(table.c.source_id==source)
    if only_active:query=query.where(*active(table))
    position=rank(table)
    return session.scalar(query.order_by(position.asc() if only_active else position.desc(),
        table.c.id.asc() if only_active else table.c.id.desc()).limit(1))
