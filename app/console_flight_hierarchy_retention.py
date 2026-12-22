"""Protocol3: retire a source-profile hierarchy without adopting its SOURCE data.

Lane/capacity are owned companions of this source-profile point. Source basis
is a separately owned immutable reference: detach it last and let protocol2
decide whether it has a substitute, replay or other remaining reader.
"""
import hashlib

from sqlalchemy import String,Text,func,literal,select,union_all

from app import console_flight_capacity_hierarchy as hierarchy

VERSION=3


def _gc():
    from app import console_flight_retention
    return console_flight_retention


def tables():
    h=hierarchy
    return (h.capacity.lane.copies,h.capacity.lane.intervals,h.capacity.copies,
        h.capacity.jobs,h.capacity.lane.jobs,h.jobs)


def contract():
    from app import console_read_models as rm
    return hashlib.sha256(rm.dumps(dict(scope='SOURCE_PROFILE',tables=[t.name for t in tables()])).encode()).hexdigest()


def owns(connection,current,generation):
    return hierarchy.protects(connection,current,generation)


def _foreign(connection,current,generation):
    if hierarchy.protects(connection,current,generation,source_point=True):
        _gc()._unavailable('Outra referência hierárquica protege esta identidade.')
    from app import console_completion_contexts as contexts,console_completion_frames as frames
    from app import console_source_completion_builds as completion,console_source_series as series
    from app import console_source_series_driver as driver,console_source_series_replay as replay
    gc=_gc();_cap,idle,queue=gc._components();source=hierarchy.source
    foreign=(contexts.jobs,contexts.copies,frames.frames,frames.copies,completion.jobs,completion.queues,
        series.jobs,driver.parents,driver.retired,replay.jobs,source.jobs,source.copies,source.capture.jobs,
        source.capture.rows,source.capture.certificates.seals,source.calibration.jobs,source.calibration.winners,
        idle.jobs,idle.links.rows,queue.rows)
    if connection.execute(union_all(*(select(literal(t.name)).select_from(t)
            .where(*gc._key(t,current,generation)) for t in foreign)).limit(1)).first():
        gc._unavailable('Outro produtor referencia o ponto hierárquico; preservado.')
    for column in (driver.jobs.c.generation,driver.jobs.c.last_generation):
        if connection.execute(select(driver.jobs.c.source_id).where(driver.jobs.c.tenant_id==current['tenant_id'],
                column==generation).limit(1)).first():gc._unavailable()
    if replay.protects(connection,current,generation):gc._unavailable()
    head=connection.execute(select(hierarchy.capacity.lane.heads).where(
        hierarchy.capacity.lane.heads.c.tenant_id==current['tenant_id'])).mappings().first()
    if head and (head['protocol']!=hierarchy.capacity.lane.VERSION or head['generation']==generation):gc._unavailable('Lane ainda ativa.')


def _binding(connection,current,generation,table):
    """Fingerprint bounded headers, never unbounded Text or journal bodies."""
    from app import console_read_models as rm
    h=hierarchy
    limits={'cohort_json':h.capacity.lane.MAX_JSON,'cursor_json':h.capacity.lane.MAX_STATE,
        'frontiers_json':h.capacity.lane.MAX_STATE,'selection_json':h.capacity.sampling.MAX_STATE,
        'control_json':h.capacity.MAX_CONTROL,'profile_json':h.MAX_PROFILE}
    def maximum(c):return limits[c.name] if isinstance(c.type,Text) else c.type.length
    columns=[func.substr(c,1,maximum(c)+1).label(c.name) if isinstance(c.type,String) else c for c in table.c]
    row=connection.execute(select(*columns).where(*_gc()._key(table,current,generation))).mappings().first()
    if row is None:return None
    if any(isinstance(c.type,String) and row[c.name] is not None and (not isinstance(row[c.name],str)
            or len(row[c.name])>maximum(c)) for c in table.c):_gc()._unavailable('Header hierárquico excede seu contrato.')
    value=dict(row);value['sampled_at']=h.capacity.lane.timestamp(row['sampled_at']).isoformat()
    result=dict(protocol=row['protocol'],root_generation=row['root_generation'],source_version=row['source_version'],
        sampled_at=value['sampled_at'],state=row['state'],fingerprint=hashlib.sha256(rm.dumps(value).encode()).hexdigest())
    if table is h.jobs:result.update(source_id=row['source_id'],source_generation=row['source_generation'])
    return result


def describe(connection,current,generation):
    gc=_gc();h=hierarchy;gc.lane._check(connection,current);gc._point(generation);_foreign(connection,current,generation)
    job=h._get(connection,current,generation)
    if job['state'] not in ('DONE','ABORTED'):gc._unavailable('Hierarquia ainda ativa.')
    parent=h.capacity.lane._get(connection,current,generation);h._bound(job,parent)
    if parent['protocol']!=1 or parent['state'] not in ('DONE','ABORTED'):gc._unavailable()
    if any(w['source_id']!=job['source_id'] for w in parent['cohort']):gc._unavailable()
    child=None
    if job['mode']!='SOURCE':
        child=h.capacity._get(connection,current,generation);h._bound(job,child)
        if (child['protocol']!=h.capacity.PREFIX_VERSION or child['state'] not in ('DONE','ABORTED')
                or child['scope']!=job['mode'] or child['configured_mbps']!=job['configured_mbps']
                or child['project_id']!=(job['project_id'] if job['mode']=='PROJECT' else None)):gc._unavailable()
    else:
        for table in (h.capacity.jobs,h.capacity.copies):
            if connection.execute(select(literal(1)).select_from(table).where(*gc._key(table,current,generation)).limit(1)).first():gc._unavailable()
    source_ref=None
    if job['source_generation'] is not None:
        from app import console_flight_source_retention
        source=h.source._get(connection,current,job['source_generation']);h._bound(job,source)
        if source['source_id']!=job['source_id'] or source['configured_mbps']!=job['configured_mbps'] or source['state'] not in ('DONE','ABORTED'):gc._unavailable()
        source_ref=console_flight_source_retention._binding(connection,current,job['source_generation'],h.source.jobs)
    if job['state']=='DONE' and (parent['state']!='DONE' or child is not None and child['state']!='DONE'):gc._unavailable()
    return dict(contract=contract(),scope='SOURCE_PROFILE',source_id=job['source_id'],
        valid=any(row is not None and row['state']=='DONE' for row in (job,parent,child)),
        hierarchy=_binding(connection,current,generation,h.jobs),lane=_binding(connection,current,generation,h.capacity.lane.jobs),
        capacity=_binding(connection,current,generation,h.capacity.jobs) if child else None,
        source_generation=job['source_generation'],source=source_ref)


def successor(previous,candidate):
    gc=_gc()
    if (not candidate['valid'] or candidate['hierarchy']['state']!='DONE' or candidate['lane']['state']!='DONE'
            or candidate['capacity'] is not None and candidate['capacity']['state']!='DONE'
            or candidate['source_id']!=previous['source_id']):gc._unavailable('Substituta não é um perfil completo da mesma source.')
    old,new=previous['hierarchy'],candidate['hierarchy']
    if new['source_version']<old['source_version'] or gc.lane.timestamp(new['sampled_at'])<gc.lane.timestamp(old['sampled_at']):gc._unavailable('Substituta anterior; preservada.')


def record(row,current):
    gc=_gc();value=gc.lane._load(row['manifest_json'],gc.MAX_MANIFEST)
    if (row['root_generation']!=current['generation'] or row['state'] not in ('WORKING','DELETING','BLOCKED')
            or type(row['table_index']) is not int or not 0<=row['table_index']<len(tables())
            or type(row['failures']) is not int or not 0<=row['failures']<2**63):gc._unavailable()
    for point in (value,value.get('successor') if isinstance(value,dict) else None):
        if point is None and point is not value:continue
        fields={'contract','scope','source_id','valid','hierarchy','lane','capacity','source_generation','source'}|({'successor'} if point is value else set())
        if (type(point) is not dict or set(point)!=fields or point['contract']!=contract() or point['scope']!='SOURCE_PROFILE'
                or type(point['valid']) is not bool):gc._unavailable()
        hierarchy.capacity.inputs._id(point['source_id'])
        if point['source_generation'] is not None:gc._point(point['source_generation'])
        if (point['source'] is None)!=(point['source_generation'] is None):gc._unavailable()
        for name in ('hierarchy','lane','capacity','source'):
            child=point[name]
            if child is None and name in ('capacity','source'):continue
            expected={'protocol','root_generation','source_version','sampled_at','state','fingerprint'}|(
                {'source_id','source_generation'} if name=='hierarchy' else {'source_id'} if name=='source' else set())
            if (type(child) is not dict or set(child)!=expected or type(child['protocol']) is not int
                    or child['protocol']!=(2 if name=='capacity' else 1) or child['root_generation']!=current['generation']
                    or type(child['source_version']) is not int or not 0<=child['source_version']<=current['version']
                    or child['state'] not in ('DONE','ABORTED') or type(child['sampled_at']) is not str
                    or not 1<=len(child['sampled_at'])<=64 or gc.lane.timestamp(child['sampled_at']) is None
                    or type(child['fingerprint']) is not str or len(child['fingerprint'])!=64
                    or any(c not in '0123456789abcdef' for c in child['fingerprint'])):gc._unavailable()
            if name in ('hierarchy','source'):
                hierarchy.capacity.inputs._id(child['source_id'])
                if child['source_id']!=point['source_id']:gc._unavailable()
            if name=='hierarchy' and child['source_generation']!=point['source_generation']:gc._unavailable()
            if name!='hierarchy' and any(child[k]!=point['hierarchy'][k] for k in ('root_generation','source_version','sampled_at')):gc._unavailable()
        if point['valid']!=any(point[k] is not None and point[k]['state']=='DONE' for k in ('hierarchy','lane','capacity')):gc._unavailable()
        if point['hierarchy']['state']=='DONE' and (point['lane']['state']!='DONE' or point['capacity'] is not None and point['capacity']['state']!='DONE'):gc._unavailable()
    if (value['successor'] is None)!=(row['replacement'] is None) or value['valid']!=(row['replacement'] is not None):gc._unavailable()
    if value['successor'] is not None:successor(value,value['successor'])
    return value


def protected(connection,current,row,manifest):
    gc=_gc();h=hierarchy;_foreign(connection,current,row['generation'])
    actual_h=None
    for name,t in (('hierarchy',h.jobs),('lane',h.capacity.lane.jobs),('capacity',h.capacity.jobs)):
        actual=_binding(connection,current,row['generation'],t);expected=manifest[name]
        if name=='hierarchy':actual_h=actual
        if expected is None:
            if actual is not None:gc._unavailable()
        elif actual is None:
            if row['table_index']<tables().index(t):gc._unavailable('Header sumiu antes de sua página.')
        elif actual!=expected:gc._unavailable('Header mudou; preservado.')
    if manifest['source_generation'] is not None and actual_h is not None:
        from app import console_flight_source_retention as source_gc
        actual=source_gc._binding(connection,current,manifest['source_generation'],h.source.jobs)
        if actual!=manifest['source']:gc._unavailable('Referência SOURCE mudou antes de ser liberada.')
    if row['replacement']:
        if connection.execute(select(gc.retired.c.generation).where(*gc._key(gc.retired,current,row['replacement']))).first():gc._unavailable()
        _foreign(connection,current,row['replacement'])
        for name,t in (('hierarchy',h.jobs),('lane',h.capacity.lane.jobs),('capacity',h.capacity.jobs)):
            if _binding(connection,current,row['replacement'],t)!=manifest['successor'][name]:gc._unavailable('Substituta mudou ou desapareceu.')


def _enqueue(connection,current,family):
    from app import console_read_models as rm
    stamp=rm.now()
    rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=family,scope_id=0,
        queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
        ('tenant_id','family','scope_id'),('queued_at','due_at','attempts','requested_version'))


def after_collect(connection,current):
    _enqueue(connection,current,hierarchy.source.FAMILY)
    _enqueue(connection,current,hierarchy.FAMILY)


def supersede(connection,current):
    """One intent; eight source-profile candidates plus one quota sentinel."""
    from app import console_read_models as rm
    gc=_gc();h=hierarchy
    if not gc._installed(connection):return False
    rows=list(connection.execute(select(h.jobs.c.generation,h.jobs.c.protocol,h.jobs.c.root_generation,h.jobs.c.source_id,
        h.jobs.c.source_version,h.jobs.c.sampled_at,h.jobs.c.state).where(h.jobs.c.tenant_id==current['tenant_id'])
        .order_by(h.jobs.c.generation).limit(h.MAX_RETAINED+1)).mappings())
    if len(rows)>h.MAX_RETAINED:return False
    ready=[r for r in rows if r['protocol']==h.VERSION and r['root_generation']==current['generation'] and r['state']=='DONE']
    for old in rows:
        if old['protocol']!=h.VERSION or old['root_generation']!=current['generation'] or old['state'] not in ('DONE','ABORTED'):continue
        point=old['generation']
        if connection.execute(select(gc.retired.c.generation).where(gc.retired.c.tenant_id==current['tenant_id'],
                (gc.retired.c.generation==point)|(gc.retired.c.replacement==point)).limit(1)).first():continue
        valid=old['state']=='DONE' or any(connection.scalar(select(t.c.state).where(*gc._key(t,current,point)))=='DONE'
            for t in (h.capacity.lane.jobs,h.capacity.jobs))
        replacement=None
        if valid:
            rank=lambda r:(r['source_version'],gc.lane.timestamp(r['sampled_at']),r['generation'])
            choices=[r for r in ready if r['source_id']==old['source_id'] and rank(r)>rank(old)
                and r['source_version']>=old['source_version'] and gc.lane.timestamp(r['sampled_at'])>=gc.lane.timestamp(old['sampled_at'])]
            if not choices:continue
            replacement=max(choices,key=rank)['generation']
        try:
            with connection.begin_nested():gc.retire(connection,current,point,replacement=replacement)
        except (ValueError,KeyError,TypeError,rm.ProjectionUnavailable):
            gc.lane._check(connection,current);continue
        return True
    return False
