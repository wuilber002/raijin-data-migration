"""Bounded sparse-fact removals, with a constant primary-key prefix.

Only identities already selected by facts.sync are removed. No domain reads,
DDL, new worker, acknowledgement, commit or skipped lock is introduced.
"""
from sqlalchemy import BigInteger,bindparam,text
from sqlalchemy.dialects.postgresql import ARRAY

MIN_IDENTITIES=64
MAX_IDENTITIES=8192
PAGE_IDS=1000
MAX_KINDS=16


def statement(connection,table):
    name=connection.dialect.identifier_preparer.format_table(table)
    # LIMIT preserves one full-PK seek per admitted identity even under a
    # generic prepared plan. Lock the selected tuple before its TID delete;
    # ordinary lock timeouts apply, with no skipped/forgotten removals.
    return text(f'''DELETE FROM {name} AS target
      USING unnest(CAST(:_kei_ids AS BIGINT[])) AS ids(entity_id)
      CROSS JOIN LATERAL (
        SELECT owned.tableoid,owned.ctid FROM {name} AS owned
        WHERE owned.tenant_id=:_kei_tenant AND owned.entity_type=:_kei_kind
          AND owned.entity_id=ids.entity_id LIMIT 1 FOR UPDATE
      ) AS hit WHERE target.tableoid=hit.tableoid AND target.ctid=hit.ctid
        AND target.tenant_id=:_kei_tenant AND target.entity_type=:_kei_kind''').bindparams(
        bindparam('_kei_ids',type_=ARRAY(BigInteger)))


def delete_entities(connection,table,tenant,identities):
    if (connection.dialect.name!='postgresql' or table.name!='console_read_facts'
            or not MIN_IDENTITIES<=len(identities)<=MAX_IDENTITIES):return False
    grouped={}
    for kind,identity in identities:
        if type(kind) is not str or type(identity) is not int:return False
        grouped.setdefault(kind,[]).append(identity)
    if len(grouped)>MAX_KINDS or len(identities)<MIN_IDENTITIES*len(grouped):return False
    # One stable statement shape replaces thousands of individually expanded
    # binds joined by OR. Type is constant in each query, preserving the full
    # tenant/type prefix in custom and generic prepared plans.
    query=statement(connection,table)
    for kind,ids in grouped.items():
        for start in range(0,len(ids),PAGE_IDS):
            connection.execute(query,dict(_kei_tenant=tenant,_kei_kind=kind,_kei_ids=ids[start:start+PAGE_IDS]))
    return True
