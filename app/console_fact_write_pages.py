"""Bounded sparse-fact removals using full primary-key probes.

Only identities already selected by facts.sync are removed. No domain reads,
DDL, new worker, acknowledgement, commit or skipped lock is introduced.
"""
from sqlalchemy import BigInteger,String,bindparam,text
from sqlalchemy.dialects.postgresql import ARRAY

MIN_IDENTITIES=64
MAX_IDENTITIES=8192
# Three pages for a full 1,000-object alias. Smaller pages on every healthy
# turn multiply round trips across all aliases; reserve them for retries.
PAGE_IDS=384
MAX_KINDS=32


def page_size(failures):
    return PAGE_IDS if not failures else (32 if failures == 1 else 8)


def statement(connection,table,*,mixed=False):
    name=connection.dialect.identifier_preparer.format_table(table)
    # A heterogeneous packet must pair each ID with its own type. Never
    # combine independent IN lists: different types can share the same ID.
    source = ('unnest(CAST(:_kei_kinds AS VARCHAR[]), CAST(:_kei_ids AS BIGINT[])) AS ids(entity_type,entity_id)'
              if mixed else 'unnest(CAST(:_kei_ids AS BIGINT[])) AS ids(entity_id)')
    kind = 'ids.entity_type' if mixed else ':_kei_kind'
    # LIMIT preserves one full-PK seek per admitted identity even under a
    # generic prepared plan. Lock the selected tuple before its TID delete;
    # ordinary lock timeouts apply, with no skipped/forgotten removals.
    query = text(f'''DELETE FROM {name} AS target
      USING {source}
      CROSS JOIN LATERAL (
        SELECT owned.tableoid,owned.ctid FROM {name} AS owned
        WHERE owned.tenant_id=:_kei_tenant AND owned.entity_type={kind}
          AND owned.entity_id=ids.entity_id LIMIT 1 FOR UPDATE
      ) AS hit WHERE target.tableoid=hit.tableoid AND target.ctid=hit.ctid
        AND target.tenant_id=:_kei_tenant AND target.entity_type={kind}''').bindparams(
        bindparam('_kei_ids',type_=ARRAY(BigInteger)))
    return query.bindparams(bindparam('_kei_kinds',type_=ARRAY(String))) if mixed else query


def delete_entities(connection,table,tenant,identities,failures=0):
    if (connection.dialect.name!='postgresql' or table.name!='console_read_facts'
            or not 1<=len(identities)<=MAX_IDENTITIES):return False
    grouped={}
    for kind,identity in identities:
        if type(kind) is not str or type(identity) is not int:return False
        grouped.setdefault(kind,[]).append(identity)
    if len(grouped)>MAX_KINDS:return False
    # A single type already has a constant PK prefix in the fallback.
    # Mixed retries must never regress to OR scans as the worker halves its batch.
    if len(grouped)==1 and len(identities)<MIN_IDENTITIES:return False
    # Limit work per statement, not the atomic unit. The same transaction
    # still owns all pages, and a clean turn restores the normal size.
    size = page_size(failures)
    if len(identities)<MIN_IDENTITIES*len(grouped):
        # Avoid both the OR fallback and one round trip per sparse alias.
        query=statement(connection,table,mixed=True)
        for start in range(0,len(identities),size):
            kinds,ids=zip(*identities[start:start+size])
            connection.execute(query,dict(_kei_tenant=tenant,_kei_kinds=list(kinds),_kei_ids=list(ids)))
        return True
    # One stable statement shape replaces thousands of individually expanded
    # binds joined by OR. Type is constant in each query, preserving the full
    # tenant/type prefix in custom and generic prepared plans.
    query=statement(connection,table)
    for kind,ids in grouped.items():
        for start in range(0,len(ids),size):
            connection.execute(query,dict(_kei_tenant=tenant,_kei_kind=kind,_kei_ids=ids[start:start+size]))
    return True
