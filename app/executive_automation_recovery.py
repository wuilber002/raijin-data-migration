"""CLI-only recovery of a publisher whose controller restart was attested."""
from datetime import datetime
import json
import re

from sqlalchemy import select, text
from app import maintenance as m, executive_automation as automation
from app import executive_automation_store as store
from app import executive_report_store as reports
from app.maintenance_recovery import RECOVERABLE_STATES, _utc


def recover_publication(engine, *, execution_id, operation_id, process_id,
                        owner_restarted_at, confirmed=False):
    if any(not isinstance(v,str) or not re.fullmatch('[0-9a-f]{32}',v)
           for v in (execution_id,operation_id,process_id)):
        raise m.MaintenanceActive('Identificadores de recuperação inválidos.')
    if (not isinstance(owner_restarted_at,datetime) or owner_restarted_at.tzinfo is None
            or owner_restarted_at.utcoffset() is None or _utc(owner_restarted_at)>m.now()):
        raise m.MaintenanceActive('Exige reinício comprovado do controlador, com fuso e não futuro.')
    with automation.publication_lock(engine) as held:
        if held is None:
            raise m.MaintenanceActive('Ainda existe um publicador com lock ativo.')
        with engine.begin() as c:
            if c.dialect.name=='postgresql':
                c.execute(text("SET LOCAL lock_timeout='3s'"))
                c.execute(text("SET LOCAL statement_timeout='5s'"))
            current=c.execute(select(m.control).where(m.control.c.id==1).with_for_update()).mappings().first()
            if (not current or not current['active'] or current['execution_id']!=execution_id
                    or current['state'] not in RECOVERABLE_STATES):
                raise m.MaintenanceActive('Exige a mesma manutenção ativa e atualização encerrada.')
            operation=c.execute(select(m.operations).where(m.operations.c.id==operation_id).with_for_update()).mappings().first()
            if (not operation or operation['process_id']!=process_id or process_id==m.PROCESS_ID
                    or operation['component']!=automation.UPLOAD_COMPONENT
                    or operation['generation']>current['generation']
                    or _utc(operation['started_at'])>=_utc(owner_restarted_at)):
                raise m.MaintenanceActive('Operação não corresponde ao publicador anterior ao reinício.')
            workers=list(c.execute(select(m.participants)).mappings())
            if any(w['process_id']==process_id for w in workers):
                raise m.MaintenanceActive('O processo anterior ainda consta nos participantes.')
            for component in m.COMPONENTS:
                worker=next((w for w in workers if w['component']==component),None)
                if (not worker or worker['generation']!=current['generation'] or worker['state']!='HELD'
                        or worker['protocol']!=m.PROTOCOL_VERSION):
                    raise m.MaintenanceActive('Aguarde os executores confirmarem repouso.')
            for table,state in (('tasks','RUNNING'),('discovery_jobs','RUNNING'),('transfer_queue_items','LEASED')):
                if c.execute(text(f'SELECT 1 FROM {table} WHERE state=:state LIMIT 1'),{'state':state}).first():
                    raise m.MaintenanceActive('Ainda existe trabalho local em execução.')
            row=c.execute(select(store.work).where(store.work.c.operation_id==operation_id,
                store.work.c.process_id==process_id,store.work.c.state=='UPLOADING').with_for_update()).mappings().first()
            combined=False
            if row is None:
                row=c.execute(select(reports.jobs).where(reports.jobs.c.operation_id==operation_id,
                    reports.jobs.c.process_id==process_id,reports.jobs.c.state=='UPLOADING').with_for_update()).mappings().first()
                combined=row is not None
            if not row or not held():
                raise m.MaintenanceActive('Evidência ou estado da publicação mudou.')
            result=dict(action='recover-csv-publication',confirmed=bool(confirmed),
                execution_id=execution_id,operation_id=operation_id,process_id=process_id,
                project_id=None if combined else row['project_id'],sequence=row['sequence'],
                owner_restarted_at=_utc(owner_restarted_at).isoformat(),
                owner_death_evidence='operator-attested-controller-restart',
                maintenance_active=True,remote_result='UNKNOWN_RECONCILE_WITH_HEAD',recorded_at=m.now().isoformat())
            if combined:result['configuration_id']=row['configuration_id']
            if confirmed:
                if combined:
                    reports.current(c,row['configuration_id'],locked=True)
                    c.execute(reports.jobs.update().where(reports.jobs.c.id==row['id']).values(state='READY',
                        operation_id=None,process_id=None,available_at=m.now(),updated_at=m.now(),error_code='PAR_RECONCILE_REQUIRED'))
                else:
                    store.current(c,locked=True)
                    c.execute(store.work.update().where(store.work.c.project_id==row['project_id'],
                        store.work.c.sequence==row['sequence']).values(state='PENDING',
                        operation_id=None,process_id=None,available_at=m.now(),updated_at=m.now(),error_code='PAR_RECONCILE_REQUIRED'))
                c.execute(m.operations.delete().where(m.operations.c.id==operation_id))
                c.execute(text('INSERT INTO events (kind,message,created_at) VALUES (:kind,:message,:at)'),
                    {'kind':'EXECUTIVE_PUBLICATION_RECOVERED','message':json.dumps(result,sort_keys=True),
                     'at':m.now()})
            return result
