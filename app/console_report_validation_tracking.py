"""Private transactional invalidations for complete report comparisons.

Installed as derived metadata with the coordinator's durable policy/reset
fence, not HTTP rollout registration. The inbox is the existing per-report
validation check, not another history copy.
"""

import hashlib
import uuid

from sqlalchemy import Column, Integer, MetaData, String, Table, inspect, select, text

VERSION = 1
LIVE = "('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')"
metadata = MetaData()
control = Table('console_report_validation_tracking', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('generation', String(32), nullable=False))


def sources():
    from app import console_read_models as rm, console_wave_report_frames as frames
    from app import console_failure_groups as groups, console_archive_index as archive
    from app import console_report_records as records, console_batch_reasons as reasons
    return (('frames', frames.entries), ('frame_heads', frames.heads),
        ('failure_groups', groups.groups), ('failure_heads', groups.heads),
        ('archive_heads', archive.heads), ('archive_nodes', archive.nodes),
        ('records', records.records), ('counts', rm.cells), ('reasons', reasons.groups))


def _name(family):
    return 'console_report_validation_'+family+'_v'+str(VERSION)


def _states(connection):
    result = []
    for family, table in sources():
        name = _name(family)
        if connection.dialect.name == 'postgresql':
            value = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
                'AND tgname=:name AND NOT tgisinternal'), dict(table=table.name, name=name))
            result.append((family, table, name, None, value))
        elif connection.dialect.name == 'sqlite':
            for operation in ('insert', 'update', 'delete'):
                found = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
                    'AND tbl_name=:table AND name=:name)'), dict(table=table.name, name=name+'_'+operation))
                result.append((family, table, name, operation, 'O' if found else None))
        else:
            raise ValueError('Unsupported report validation database')
    return result


def ready(connection):
    from app.console_report_page_tokens import _hex
    if not inspect(connection).has_table(control.name):
        return False
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    return bool(row and row['protocol'] == VERSION and _hex(row['generation'])
        and base_ready(connection) and all(value == 'O' for *_, value in _states(connection)))


def base_ready(connection):
    """The parent/rollout inbox triggers are dependencies too, not just its children."""
    if connection.dialect.name == 'postgresql':
        return all(connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE '
            'tgrelid=to_regclass(:table) AND tgname=:name AND NOT tgisinternal'),
            dict(table=table, name=name)) == 'O' for table, name in (
                ('console_read_snapshots', 'console_validation_dirty'),
                ('console_read_routes', 'console_validation_flags_dirty')))
    if connection.dialect.name == 'sqlite':
        return all(connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
            'AND tbl_name=:table AND name=:name)'), dict(table=table, name=name+'_'+operation))
            for table, name in (('console_read_snapshots', 'console_validation_snapshot'),
                ('console_read_routes', 'console_validation_flags'))
            for operation in ('insert', 'update', 'delete'))
    return False


def note_base_gap(connection):
    """Called BEFORE repairing parent/flag triggers: repair must not reuse an old MATCH."""
    from app import console_read_models as rm
    from app.console_report_page_tokens import _hex
    metadata.create_all(connection)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if row and row['protocol'] == VERSION and _hex(row['generation']) and not base_ready(connection):
        connection.execute(control.update().where(control.c.id == 1).values(generation=uuid.uuid4().hex))


def fingerprint(connection):
    """Private constant-size policy witness; never return signing material.

    A coordinator must bind its proof to this witness and durably requeue
    every report before accepting a changed witness. ready() alone cannot
    prove a pre-gap MATCH. This function deliberately writes nothing.
    """
    from app import console_read_models as rm, console_wave_report_publication as publication
    if not ready(connection):
        raise rm.ProjectionUnavailable('Rastreamento da comparação de relatórios indisponível.')
    tracking = connection.scalar(select(control.c.generation).where(control.c.id == 1))
    value = dict(protocol=VERSION, tracking=tracking, signing=dict(publication._key(connection)))
    return hashlib.sha256(rm.dumps(value).encode('ascii')).hexdigest()


def _live(alias):
    from app import console_generation_validation as validation
    return f"""EXISTS(SELECT 1 FROM console_generation_rebuild j
      JOIN console_generation_validation_control v ON v.execution_id=j.execution_id
      JOIN console_report_validation_tracking r ON r.id=1
      WHERE j.id=1 AND j.state IN {LIVE} AND v.policy_version={validation.POLICY_VERSION}
        AND r.protocol={VERSION} AND {alias}.tenant_id IN (j.active_tenant,j.candidate_tenant))"""


def _wave(alias, family):
    if family in {'frame_heads', 'failure_heads', 'archive_heads', 'records'}:
        return alias+'.wave_id'
    if family == 'frames':
        return f"""(SELECT h.wave_id FROM console_wave_report_frame_heads h WHERE
          h.tenant_id={alias}.tenant_id AND h.wave_id={alias}.wave_id
          AND h.generation={alias}.generation LIMIT 1)"""
    if family == 'failure_groups':
        return f"""(SELECT h.wave_id FROM console_wave_report_frame_heads h WHERE
          h.tenant_id={alias}.tenant_id AND h.generation={alias}.generation LIMIT 1)"""
    if family == 'archive_nodes':
        # Immutable global metadata has a PK lookup from artifact to wave.
        # Never search a growing head catalog or its serialized bundle Text.
        return f'(SELECT d.wave_id FROM console_recovery_documents d WHERE d.artifact_id={alias}.artifact_id LIMIT 1)'
    attempt = alias+('.scope_id' if family == 'counts' else '.attempt_id')
    # Use the applied owner at the report's namespace, not newer operational
    # attempt metadata. An owner insertion/deletion also notifies via records.
    return f"""(SELECT a.wave_id FROM console_report_records a WHERE a.tenant_id={alias}.tenant_id
      AND a.entity_type='restore_attempts' AND a.entity_id={attempt} LIMIT 1)"""


def _notify(alias, family):
    from app import console_generation_validation as validation
    wave = _wave(alias, family)
    extra = f"AND {alias}.scope_type='batch-attempt'" if family == 'counts' else ''
    # The shared archive/Batch indexes can be prepared independently of the
    # report parent. OFF without a parent/proof must not create an unserviced
    # report check merely because one of those other producers is running.
    interest = f"""(EXISTS(SELECT 1 FROM console_generation_validation_checks p
        WHERE p.execution_id=j.execution_id AND p.scope_type='ui/wave-report' AND p.scope_id={wave})
      OR EXISTS(SELECT 1 FROM console_read_snapshots s WHERE s.tenant_id IN (j.active_tenant,j.candidate_tenant)
        AND s.scope_type='ui/wave-report' AND s.scope_id={wave})
      OR EXISTS(SELECT 1 FROM console_wave_report_frame_control f WHERE
        f.tenant_id IN (j.active_tenant,j.candidate_tenant) AND f.enabled=true))"""
    return f"""INSERT INTO console_generation_validation_checks
      (execution_id,scope_type,scope_id,status,retry_at,attempts)
      SELECT j.execution_id,'ui/wave-report',{wave},'PENDING',CURRENT_TIMESTAMP,0
      FROM console_generation_rebuild j JOIN console_generation_validation_control v ON v.execution_id=j.execution_id
      WHERE j.id=1 AND j.state IN {LIVE} AND v.policy_version={validation.POLICY_VERSION}
        AND {alias}.tenant_id IN (j.active_tenant,j.candidate_tenant) {extra} AND {wave}>0 AND {interest}
      ON CONFLICT(execution_id,scope_type,scope_id) DO UPDATE SET status='PENDING',
        retry_at=CURRENT_TIMESTAMP,error_code=NULL,attempts=0;"""


def _invalidate(condition='true'):
    return f"""UPDATE console_generation_validation_control SET
      state=CASE WHEN state='READY' THEN 'VALIDATING' ELSE state END,
      ready_at=NULL,mutation_version=mutation_version+1
      WHERE {condition} AND execution_id IN (SELECT execution_id FROM console_generation_rebuild
        WHERE id=1 AND state IN {LIVE});
      UPDATE console_generation_rebuild SET state='VALIDATING' WHERE {condition} AND id=1 AND state='READY';"""


def install(connection):
    """Explicit derived-metadata DDL only; no input enumeration or proof scan.

    Missing/disabled triggers rotate the witness. Disabled triggers are never
    silently re-enabled; unknown future protocols and their proofs survive.
    """
    from app import console_read_models as rm
    from app.console_report_page_tokens import _hex
    metadata.create_all(connection)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if row and (row['protocol'] != VERSION or not _hex(row['generation'])):
        return False
    states = _states(connection)
    if row is None or any(value != 'O' for *_, value in states):
        rm._upsert(connection, control, dict(id=1, protocol=VERSION, generation=uuid.uuid4().hex),
            ('id',), ('protocol', 'generation'))
    for family, table, name, operation, value in states:
        if value is not None:
            continue
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              DECLARE touched boolean:=false; affected integer; BEGIN
              IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN IF {_live('OLD')} THEN {_notify('OLD', family)}
                GET DIAGNOSTICS affected=ROW_COUNT; touched:=affected>0; END IF; END IF;
              IF TG_OP<>'DELETE' THEN IF {_live('NEW')} THEN {_notify('NEW', family)}
                GET DIAGNOSTICS affected=ROW_COUNT; touched:=touched OR affected>0; END IF; END IF;
              IF touched THEN {_invalidate()} END IF; RETURN NULL; END $fn$"""))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            aliases = ('OLD', 'NEW') if operation == 'update' else ('NEW',) if operation == 'insert' else ('OLD',)
            guard = '('+' OR '.join(_live(alias) for alias in aliases)+')'
            if operation == 'update':
                guard += ' AND NOT ('+' AND '.join(f'OLD.{col.name} IS NEW.{col.name}' for col in table.c)+')'
            # changes() belongs to each individual notification, not the last
            # one only: an OLD owner still invalidates after a reparent/delete.
            body = ''.join(_notify(alias, family)+_invalidate('changes()>0') for alias in aliases)
            connection.execute(text(f'CREATE TRIGGER {name}_{operation} AFTER {operation} ON {table.name} '
                f'WHEN {guard} BEGIN {body} END'))
    return ready(connection)
