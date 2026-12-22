"""Protocol2 adapter for Root's existing private-point collector.

Only the explicitly co-admitted source basis owns these history/calibration
rows. No adoption of an ordinary throughput point, series, replay or lane.
"""
import hashlib

from sqlalchemy import String,Text,func,literal,select,union_all

from app import console_flight_capacity_basis as basis

VERSION=2


def _gc():
    from app import console_flight_retention
    return console_flight_retention


def tables():
    return (basis.copies,basis.calibration.winners,basis.capture.rows,
        basis.capture.certificates.seals,basis.calibration.jobs,basis.capture.jobs,basis.jobs)


def contract():
    from app import console_read_models as rm
    return hashlib.sha256(rm.dumps([t.name for t in tables()]).encode()).hexdigest()


def owns(connection,current,generation):
    return basis._installed(connection) and connection.execute(select(basis.jobs.c.generation)
        .where(*basis._key(basis.jobs,current,generation))).first() is not None


def _foreign(connection,current,generation,*,allow_hierarchy_reference=False):
    from app import console_flight_capacity_hierarchy as hierarchy
    if not allow_hierarchy_reference and hierarchy.protects(connection,current,generation,source_point=True):_gc()._unavailable('Coorte hierárquica ainda protege este histórico.')
    from app import console_source_series as series,console_source_series_driver as driver
    from app import console_source_series_replay as replay
    from app import console_completion_contexts as contexts,console_completion_frames as frames
    from app import console_source_completion_builds as source
    gc=_gc();cap,idle,queue=gc._components()
    foreign=(gc.lane.jobs,gc.lane.copies,gc.lane.intervals,cap.jobs,cap.copies,idle.jobs,
        idle.contexts.copies,idle.frames.copies,idle.source.queues,idle.links.rows,queue.rows,
        contexts.jobs,frames.frames,source.jobs,series.jobs,driver.parents,driver.retired,replay.jobs)
    if connection.execute(union_all(*(select(literal(t.name)).select_from(t)
            .where(*gc._key(t,current,generation)) for t in foreign)).limit(1)).first():
        gc._unavailable('Outro produtor ainda referencia o histórico desta base.')
    for column in (driver.jobs.c.generation,driver.jobs.c.last_generation):
        if connection.execute(select(driver.jobs.c.source_id).where(driver.jobs.c.tenant_id==current['tenant_id'],
                column==generation).limit(1)).first():gc._unavailable('Assinatura de séries protege esta base.')
    if replay.protects(connection,current,generation):gc._unavailable('Replay ainda protege esta base.')
    head=basis.capture._head(connection,current)
    if head and (head['protocol']!=basis.capture.VERSION or head['capturing_generation']==generation):
        gc._unavailable('Head de captura protege esta base.')


def _binding(connection,current,generation,table):
    """All header fields are bounded before hashing, including old controls."""
    from app import console_read_models as rm
    maximum=lambda c:4096 if isinstance(c.type,Text) else min(c.type.length or 4096,4096)
    cols=[func.substr(c,1,maximum(c)+1).label(c.name) if isinstance(c.type,String) else c for c in table.c]
    row=connection.execute(select(*cols).where(*basis._key(table,current,generation))).mappings().first()
    if row is None:return None
    if any(isinstance(c.type,String) and row[c.name] is not None and
            (not isinstance(row[c.name],str) or len(row[c.name])>maximum(c)) for c in table.c):
        _gc()._unavailable('Header de retenção excede seu contrato.')
    value=dict(row)
    if 'sampled_at' in value:value['sampled_at']=basis.lane.timestamp(value['sampled_at']).isoformat()
    return dict(protocol=row['protocol'],root_generation=row['root_generation'],source_id=row['source_id'],
        source_version=row['source_version'],state=row['state'],
        sampled_at=value.get('sampled_at'),fingerprint=hashlib.sha256(rm.dumps(value).encode()).hexdigest())


def describe(connection,current,generation,*,allow_hierarchy_reference=False):
    gc=_gc();gc.lane._check(connection,current);gc._point(generation)
    _foreign(connection,current,generation,allow_hierarchy_reference=allow_hierarchy_reference)
    job=basis._get(connection,current,generation)
    if job['state'] not in ('DONE','ABORTED'):gc._unavailable('Base ainda em preparo.')
    history=basis.capture._get(connection,current,generation)
    if (history['state'] not in ('SEALED','ABORTED') or any(history[k]!=job[k] for k in ('source_id','source_version'))
            or basis.lane.timestamp(history['sampled_at'])!=basis.lane.timestamp(job['sampled_at'])):gc._unavailable()
    seal=basis.capture.certificates._read(connection,current,history)
    child=connection.execute(select(basis.calibration.jobs.c.protocol).where(*basis._key(basis.calibration.jobs,current,generation))).first()
    if child:
        calibration=basis.calibration._get(connection,current,generation)
        if (calibration['protocol']!=basis.calibration.MANAGED_VERSION or calibration['state'] not in ('DONE','ABORTED')
                or job['phase'] not in ('CALIBRATION','DONE') or history['state']!='SEALED' or seal is None
                or any(calibration[k]!=job[k] for k in ('source_id','source_version'))
                or basis.lane.timestamp(calibration['sampled_at'])!=basis.lane.timestamp(job['sampled_at'])
                or calibration['data']['configured']!=job['configured_mbps'] or calibration['data']['live']!=max(0.,job['live_sum'])
                or any(calibration['data'][a]!=seal[b] for a,b in (
                    ('input_rows','row_count'),('input_digest','data_sha256'),('header_digest','header_sha256')))):gc._unavailable()
    elif connection.execute(select(basis.calibration.winners.c.queue_id).where(*basis._key(basis.calibration.winners,current,generation)).limit(1)).first():
        gc._unavailable('Órfãos de calibração não são adotados.')
    if job['state']=='DONE':basis.result(connection,current,generation)
    points={name:_binding(connection,current,generation,t) for name,t in (
        ('basis',basis.jobs),('history',basis.capture.jobs),('calibration',basis.calibration.jobs),('seal',basis.capture.certificates.seals))}
    return dict(contract=contract(),valid=job['state']=='DONE' or bool(child and calibration['state']=='DONE'),**points)


def successor(previous,candidate):
    gc=_gc()
    if not candidate['valid'] or candidate['basis']['state']!='DONE' or candidate['calibration'] is None \
            or candidate['calibration']['state']!='DONE' or candidate['history']['state']!='SEALED':gc._unavailable('Substituta ainda incompleta.')
    for name in ('basis','history','calibration','seal'):
        old,new=previous[name],candidate[name]
        if old is None:continue
        if (new is None or old['source_id']!=new['source_id'] or new['source_version']<old['source_version']
                or old['sampled_at'] is not None and basis.lane.timestamp(new['sampled_at'])<basis.lane.timestamp(old['sampled_at'])):
            gc._unavailable('Substituta não comprova a mesma source ou é anterior.')


def record(row,current):
    gc=_gc();value=basis.lane._load(row['manifest_json'],gc.MAX_MANIFEST)
    if (row['root_generation']!=current['generation'] or row['state'] not in ('WORKING','DELETING','BLOCKED')
            or type(row['table_index']) is not int or not 0<=row['table_index']<len(tables())
            or type(row['failures']) is not int or not 0<=row['failures']<2**63):gc._unavailable()
    for point in (value,value.get('successor') if isinstance(value,dict) else None):
        if point is None and point is not value:continue
        fields={'contract','valid','basis','history','calibration','seal'}|({'successor'} if point is value else set())
        if type(point) is not dict or set(point)!=fields or point['contract']!=contract() or type(point['valid']) is not bool:gc._unavailable()
        for name in ('basis','history','calibration','seal'):
            child=point[name]
            if child is None and name in ('calibration','seal'):continue
            if (type(child) is not dict or set(child)!={'protocol','root_generation','source_id','source_version','state','sampled_at','fingerprint'}
                    or type(child['protocol']) is not int or child['protocol']!=(2 if name=='calibration' else 1) or child['root_generation']!=current['generation']
                    or type(child['source_version']) is not int or not 0<=child['source_version']<=current['version']
                    or child['state'] not in (('SEALED','ABORTED') if name=='history' else ('SEALED','BUILDING') if name=='seal' else ('DONE','ABORTED'))
                    or not isinstance(child['fingerprint'],str) or len(child['fingerprint'])!=64
                    or any(c not in '0123456789abcdef' for c in child['fingerprint'])):gc._unavailable()
            basis.live._id(child['source_id'])
            if name=='seal':
                if child['sampled_at'] is not None:gc._unavailable()
            elif type(child['sampled_at']) is not str or not 1<=len(child['sampled_at'])<=64 or basis.lane.timestamp(child['sampled_at']) is None:gc._unavailable()
        base=point['basis']
        for name in ('history','calibration','seal'):
            child=point[name]
            if child is not None and (any(child[k]!=base[k] for k in ('source_id','source_version'))
                    or name!='seal' and basis.lane.timestamp(child['sampled_at'])!=basis.lane.timestamp(base['sampled_at'])):gc._unavailable()
        if (point['history']['state']=='SEALED' and (point['seal'] is None or point['seal']['state']!='SEALED')
                or point['calibration'] is not None and point['history']['state']!='SEALED'
                or base['state']=='DONE' and (point['calibration'] is None or point['calibration']['state']!='DONE')):gc._unavailable()
        if point['valid']!=(point['basis']['state']=='DONE' or bool(point['calibration'] and point['calibration']['state']=='DONE')):gc._unavailable()
    if (value['successor'] is None)!=(row['replacement'] is None) or value['valid']!=(row['replacement'] is not None):gc._unavailable()
    if value['successor'] is not None:successor(value,value['successor'])
    return value


def protected(connection,current,row,manifest):
    gc=_gc();_foreign(connection,current,row['generation'])
    for name,t in (('basis',basis.jobs),('history',basis.capture.jobs),('calibration',basis.calibration.jobs),('seal',basis.capture.certificates.seals)):
        expected=manifest[name];actual=_binding(connection,current,row['generation'],t)
        if expected is None:
            if actual is not None:gc._unavailable()
        elif actual is None:
            if row['table_index']<tables().index(t):gc._unavailable('Header protegido desapareceu antes da própria página.')
        elif actual!=expected:gc._unavailable('Header de retenção mudou; preservado.')
    if row['replacement']:
        if connection.execute(select(gc.retired.c.generation).where(*gc._key(gc.retired,current,row['replacement']))).first():gc._unavailable()
        _foreign(connection,current,row['replacement'],allow_hierarchy_reference=True)
        for name,t in (('basis',basis.jobs),('history',basis.capture.jobs),('calibration',basis.calibration.jobs),('seal',basis.capture.certificates.seals)):
            if _binding(connection,current,row['replacement'],t)!=manifest['successor'][name]:gc._unavailable('Substituta mudou ou desapareceu.')


def supersede(connection,current):
    """Eight scalar candidates plus one quota sentinel; enqueue at most one."""
    from app import console_read_models as rm
    gc=_gc()
    if not gc._installed(connection):return False
    rows=list(connection.execute(select(basis.jobs.c.generation,basis.jobs.c.protocol,basis.jobs.c.root_generation,
        basis.jobs.c.source_id,basis.jobs.c.source_version,basis.jobs.c.sampled_at,basis.jobs.c.state)
        .where(basis.jobs.c.tenant_id==current['tenant_id']).order_by(basis.jobs.c.generation).limit(basis.MAX_RETAINED+1)).mappings())
    if len(rows)>basis.MAX_RETAINED:return False
    ready=[r for r in rows if r['protocol']==basis.VERSION and r['root_generation']==current['generation'] and r['state']=='DONE']
    for old in rows:
        if old['protocol']!=basis.VERSION or old['root_generation']!=current['generation'] or old['state'] not in ('DONE','ABORTED'):continue
        generation=old['generation']
        if connection.execute(select(gc.retired.c.generation).where(gc.retired.c.tenant_id==current['tenant_id'],
                (gc.retired.c.generation==generation)|(gc.retired.c.replacement==generation)).limit(1)).first():continue
        replacement=None
        valid=old['state']=='DONE' or connection.scalar(select(basis.calibration.jobs.c.state)
            .where(*basis._key(basis.calibration.jobs,current,generation)))=='DONE'
        if valid:
            rank=lambda r:(r['source_version'],basis.lane.timestamp(r['sampled_at']),r['generation'])
            choices=[r for r in ready if r['source_id']==old['source_id'] and rank(r)>rank(old)
                and r['source_version']>=old['source_version']
                and basis.lane.timestamp(r['sampled_at'])>=basis.lane.timestamp(old['sampled_at'])]
            if not choices:continue
            replacement=max(choices,key=rank)['generation']
        try:
            with connection.begin_nested():gc.retire(connection,current,generation,replacement=replacement)
        except (ValueError,KeyError,TypeError,rm.ProjectionUnavailable):
            gc.lane._check(connection,current)
            continue  # Unknown/pinned owners are not repaired or evicted.
        return True
    return False
