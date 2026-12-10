"""Fixed database activity labels; never SQL, patient data or free-form names.

Transaction-local stage labels survive ORM commits only through session-local
intent. PostgreSQL restores the connection's startup name at commit/rollback,
so pooled connections cannot retain another session's stage.
"""
from sqlalchemy import event, text
from sqlalchemy.orm import Session

COMPONENTS = ('web-api','raiju','raikou-shin','raikou-sei','raikou-ko','raikou-kai','raikou-kei','worker-all')
STAGES = ('reconcile','replan','materialize','restore-release','transfer-release','discovery','task')
LABELS = {component:(component,None) for component in COMPONENTS}
LABELS.update({component+':'+stage:(component,stage) for component in COMPONENTS for stage in STAGES})


def component_for_role(role):
    return {'transfer':'raiju','all':'worker-all'}.get(role,role) if role else 'web-api'


def startup_component(environment):
    component=component_for_role(environment.get('RAIJIN_WORKER_ROLE'))
    return component if component in COMPONENTS else 'unknown'


def _apply(connection,label):
    if connection.dialect.name=='postgresql':
        connection.execute(text("SELECT set_config('application_name',:label,true)"),dict(label=label))


@event.listens_for(Session,'after_begin')
def _after_begin(session,transaction,connection):
    label=session.info.get('raijin_activity')
    if label in LABELS:
        _apply(connection,label)


def mark(session,component,stage):
    label=component_for_role(component)+':'+stage
    if label not in LABELS:
        raise ValueError('Unknown database activity label')
    if session.get_bind().dialect.name!='postgresql':
        return
    # Materialize the connection before changing intent: its after_begin
    # callback may install the previous label, then this statement replaces it.
    connection=session.connection()
    session.info['raijin_activity']=label
    _apply(connection,label)


def projection():
    """SQL projection drops arbitrary application_name before serialization."""
    def field(index):
        return 'CASE application_name '+''.join("WHEN '"+label+"' THEN '"+values[index]+"' "
            for label,values in LABELS.items() if values[index] is not None)+'ELSE NULL END'
    return field(0)+' AS component, '+field(1)+' AS stage'
