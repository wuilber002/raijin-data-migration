"""Independent saved-report comparison for explicitly admitted administration.

Not a GET, producer or promotion gate by itself. Caller supplies the original
three Texts after resource admission. stdlib scalar decoding + a raw structural
walk checks EVERY published node, not just first pages or the same parser's
output. The original JSON tree is not materialized: one scalar, depth <=64,
bounded node pages and a bounded expected preview are retained at a time.
"""

import json
import hashlib
import math
import re
import time

from sqlalchemy import select,text

from app import console_archive_index as index,console_recovery_fragments as source

VERSION=1
MAX_BYTES=1_000_000
MAX_PREVIEW_NODES=2048
_WS=re.compile(r'[ \t\r\n]*')
_OVERRIDES=frozenset({'status','recovery','history_pages','object_sample','archive_pages'})


class Mismatch(ValueError):
    """Trusted reason code only; never a historical value, path or token."""


def _require(value,code):
    if not value:raise Mismatch(code)


def _same(left,right):
    if type(left)is not type(right):return False
    if isinstance(left,dict):return left.keys()==right.keys()and all(_same(left[key],right[key])for key in left)
    if isinstance(left,list):return len(left)==len(right)and all(_same(a,b)for a,b in zip(left,right))
    return left==right


class Reference:
    def __init__(self,view,originals,*,deadline):
        self.view,self.originals,self.deadline=view,originals,deadline
        self.decoder=json.JSONDecoder(parse_constant=lambda _value: (_ for _ in ()).throw(ValueError('Non-JSON constant')))
        self.checked_nodes,self.visible_nodes,self.cursor=0,0,0
        self.collections,self.texts={},{}

    def check(self):
        from app import console_read_models as rm
        if time.monotonic()>=self.deadline:
            raise rm.ProjectionUnavailable('Prazo da comparação histórica encerrado; nenhuma leitura promovida.')

    def raw_equal(self):
        for field in source.FIELDS:
            self.check();raw=self.originals[field];doc=self.view.document(field)
            _require(len(raw)==doc['chars'],'ARCHIVE_FILE_MISMATCH')
            total,chain=0,source.INITIAL_CHAIN
            for ordinal in range(doc['parts']):
                self.check();body,digest=source.part(self.view.connection,doc,ordinal)
                _require(body==raw[ordinal*source.PART_CHARS:(ordinal+1)*source.PART_CHARS],'ARCHIVE_FILE_MISMATCH')
                total+=len(body.encode('utf-8'));chain=source.chain(chain,ordinal,body,digest)
            _require(total==doc['bytes']and chain==doc['checksum'],'ARCHIVE_FILE_MISMATCH')

    def tape(self,field,*,after=0):
        table=index.nodes
        while True:
            self.check()
            rows=list(self.view.connection.execute(select(table).where(table.c.tenant_id==self.view.current['tenant_id'],
                table.c.artifact_id==self.view.document(field)['artifact_id'],table.c.node_id>after)
                .order_by(table.c.node_id).limit(50)).mappings())
            for row in rows:
                yield self.view._node(row,field)
            if len(rows)<50:return
            after=rows[-1]['node_id']

    def discard(self,field,path):
        for values in(self.collections,self.texts):
            for key in list(values):
                if key[0]==field and key[1][:len(path)]==path:del values[key]

    def prefix(self,raw,start,end,decoded,*,offset=0,seen=0,limit=256):
        # Independently find the longest complete JSON-string prefix in 256
        # raw characters. stdlib accepts isolated surrogates: startswith the
        # full decoded value also prevents splitting a valid surrogate pair.
        cut=min(limit,end-start-2-offset)
        for count in range(cut,max(-1,cut-13),-1):
            self.check()
            try:value=self.decoder.decode('"'+raw[start+1+offset:start+1+offset+count]+'"')
            except (ValueError,UnicodeError):continue
            if decoded.startswith(value,seen):return value,[offset+count,seen+len(value)]
        raise Mismatch('ARCHIVE_STRING_BOUNDARY_MISMATCH')

    def walk(self,field,tape,raw,position,*,parent=None,key=None,member=None,path=(),visible=True,limit=None,depth=0):
        self.check();_require(depth<=64,'ARCHIVE_TREE_MISMATCH')
        node=next(tape,None);_require(node is not None,'ARCHIVE_TREE_MISMATCH')
        self.checked_nodes+=1;self.cursor+=1
        start=_WS.match(raw,position).end()
        _require(node['node_id']==self.cursor and node['parent_id']==parent and node['start']==start
            and node['member_index']==member,'ARCHIVE_TREE_MISMATCH')
        actual_key=json.loads(node['key_json'])if node['key_json']is not None else None
        _require(actual_key==key,'ARCHIVE_TREE_MISMATCH')
        if visible:
            self.visible_nodes+=1;_require(self.visible_nodes<=MAX_PREVIEW_NODES,'ARCHIVE_PREVIEW_BUDGET_MISMATCH')
        _require(start<len(raw),'ARCHIVE_TREE_MISMATCH')
        char=raw[start]
        if char in '{[':
            kind='object'if char=='{'else'array';closing='}'if char=='{'else']'
            _require(node['kind']==kind,'ARCHIVE_TREE_MISMATCH')
            output={}if kind=='object'else[]
            # Arrays in the root sample use 20; other histories retain the
            # documented 10, with 3 reasons/sample keys. These are independent
            # policy constants, not imports from the producer being compared.
            bound=limit if limit is not None else 3 if path and path[-1]in{'reasons','sample_keys'}else 10
            count=0;position=_WS.match(raw,start+1).end()
            while position<len(raw)and raw[position]!=closing:
                self.check()
                if count:
                    _require(raw[position]==',','ARCHIVE_TREE_MISMATCH')
                    position=_WS.match(raw,position+1).end()
                child_key=None
                if kind=='object':
                    _require(position<len(raw)and raw[position]=='"','ARCHIVE_TREE_MISMATCH')
                    child_key,position=self.decoder.raw_decode(raw,position)
                    _require(isinstance(child_key,str),'ARCHIVE_TREE_MISMATCH')
                    position=_WS.match(raw,position).end();_require(position<len(raw)and raw[position]==':','ARCHIVE_TREE_MISMATCH')
                    position=_WS.match(raw,position+1).end()
                child_path=(*path,child_key if kind=='object'else count)
                child_visible=visible and(kind=='object'or count<bound)
                if field=='report_json'and not path and child_key in _OVERRIDES:child_visible=False
                if child_visible and kind=='object'and child_key in output:self.discard(field,child_path)
                value,position=self.walk(field,tape,raw,position,parent=node['node_id'],key=child_key,
                    member=count if kind=='array'else None,path=child_path,visible=child_visible,depth=depth+1)
                if child_visible:
                    if kind=='object':output[child_key]=value
                    else:output.append(value)
                count+=1;position=_WS.match(raw,position).end()
            _require(position<len(raw)and raw[position]==closing and node['end']==position+1
                and node['items']==count,'ARCHIVE_TREE_MISMATCH')
            if visible and kind=='array'and count>bound:
                self.collections[field,path]=dict(field=field,path=list(path),node_id=node['node_id'],kind='array',
                    total=count,returned=bound,after=bound-1,seen=bound)
            return output if visible else None,position+1
        value,end=self.decoder.raw_decode(raw,start)
        kind='string'if isinstance(value,str)else'boolean'if type(value)is bool else'null'if value is None else'number'if type(value)in(int,float)else None
        _require(kind is not None and node['kind']==kind and node['end']==end
            and(kind!='string'or node['chars']==len(value))
            and(type(value)is not float or math.isfinite(value)),'ARCHIVE_TREE_MISMATCH')
        if visible and kind=='string'and len(value)>256:
            prefix,after=self.prefix(raw,start,end,value)
            self.texts[field,path]=dict(field=field,path=list(path),node_id=node['node_id'],total_chars=len(value),
                returned_chars=len(prefix),after=after)
            value=prefix
        return value if visible else None,end

    def json_field(self,field,*,path=(),limit=None):
        self.cursor=0;tape=iter(self.tape(field));raw=self.originals[field]
        try:
            value,end=self.walk(field,tape,raw,0,path=path,limit=limit)
            _require(_WS.match(raw,end).end()==len(raw)and next(tape,None)is None,'ARCHIVE_TREE_MISMATCH')
            return value
        finally:tape.close()

    def markers(self,info,signer):
        for name,expected,kind in(('collections',self.collections,'children'),('texts',self.texts,'text')):
            values=info[name];_require(isinstance(values,list)and len(values)==len(expected),'ARCHIVE_CONTROL_MISMATCH')
            found=set()
            for marker in values:
                self.check();_require(isinstance(marker,dict)and isinstance(marker.get('path'),list),'ARCHIVE_CONTROL_MISMATCH')
                path=marker['path'];_require(isinstance(marker.get('field'),str)
                    and all(type(value)in(str,int)for value in path),'ARCHIVE_CONTROL_MISMATCH')
                identity=(marker.get('field'),tuple(path))
                _require(identity in expected and identity not in found,'ARCHIVE_CONTROL_MISMATCH');found.add(identity)
                plain={key:value for key,value in marker.items()if key!='cursor'}
                _require(_same(plain,expected[identity]),'ARCHIVE_CONTROL_MISMATCH')
                value=signer.resume(marker.get('cursor'))
                _require(value['kind']==kind and value['field']==plain['field']and value['node']==plain['node_id']
                    and value['after']==plain['after']and value['seen']==(plain['seen']if kind=='children'else None),'ARCHIVE_CURSOR_MISMATCH')

    def controls(self,candidate,signer):
        info=candidate.get('archive_pages');publication=self.view.publication
        from app import console_read_models as rm
        _require(isinstance(info,dict)and set(info)=={'protocol','wave_id','generation','source_version','computed_at','root_node',
            'collections','texts','files'}and type(info['protocol'])is int and info['protocol']==VERSION
            and type(info['wave_id'])is int and info['wave_id']==self.view.wave and info['root_node']==1
            and type(info['root_node'])is int and info['generation']==publication['generation']and type(info['source_version'])is int
            and info['source_version']==publication['source_version']
            and rm.facts.timestamp(info['computed_at'])==rm.facts.timestamp(publication['computed_at']),'ARCHIVE_CONTROL_MISMATCH')
        self.markers(info,signer)
        formats={'report_json':('saved-report.json','application/json'),'objects_json':('saved-objects.json','application/json'),
            'manifest_csv':('saved-manifest.csv','text/csv')}
        files=info['files'];_require(isinstance(files,list)and len(files)==3,'ARCHIVE_FILE_CONTROL_MISMATCH');found=set()
        for marker in files:
            _require(isinstance(marker,dict)and set(marker)=={'field','cursor','filename','media_type','size_bytes'},'ARCHIVE_FILE_CONTROL_MISMATCH')
            field=marker['field'];_require(isinstance(field,str)and field in formats and field not in found,'ARCHIVE_FILE_CONTROL_MISMATCH')
            found.add(field);suffix,media=formats[field]
            _require(marker['filename']==f'wave-{self.view.wave}-{suffix}'and marker['media_type']==media
                and marker['size_bytes']==str(self.view.document(field)['bytes']),'ARCHIVE_FILE_CONTROL_MISMATCH')
            value=signer.resume(marker['cursor'])
            _require(value['kind']=='file'and value['field']==field,'ARCHIVE_CURSOR_MISMATCH')

    def publication(self,result):
        from app import console_read_models as rm
        actual=result.get('publication');expected=self.view.publication
        _require(isinstance(actual,dict)and set(actual)=={'generation','source_version','computed_at'}
            and actual['generation']==expected['generation']and type(actual['source_version'])is int
            and actual['source_version']==expected['source_version']
            and rm.facts.timestamp(actual['computed_at'])==rm.facts.timestamp(expected['computed_at']),'ARCHIVE_PAGE_MISMATCH')

    def continuations(self,info,signer):
        """Exercise every actual page, including nested markers after page one.

        Depth-first scheduling processes nested controls before the next parent
        page. It does not retain all histories, outputs or a growing backtrail.
        One long text is decoded independently once, then checked chunkwise.
        """
        from app import console_archive_pages as pages
        def tasks(details):return [('children',item)for item in details['collections']]+[('text',item)for item in details['texts']]
        pending=tasks(info);checked=0
        while pending:
            self.check();kind,marker=pending.pop();field=marker['field'];identity=marker['node_id'];cursor=marker['cursor']
            if kind=='text':
                node=self.view.node(field,identity);raw=self.originals[field]
                expected,end=self.decoder.raw_decode(raw,node['start'])
                _require(isinstance(expected,str)and end==node['end'],'ARCHIVE_TREE_MISMATCH')
                position=marker['after']
                while cursor is not None:
                    self.check();body=pages.continuation(self.view.connection,self.view.current,self.view.wave,cursor)
                    checked+=1;self.publication(body)
                    text,after=self.prefix(raw,node['start'],node['end'],expected,offset=position[0],seen=position[1],limit=8192)
                    complete=after[0]==node['end']-node['start']-2
                    _require(set(body)=={'kind','field','node_id','text','total_chars','read_chars','next','publication'}
                        and body['kind']=='text'and body['field']==field and type(body['node_id'])is int and body['node_id']==identity
                        and body['text']==text and type(body['total_chars'])is int and body['total_chars']==len(expected)
                        and type(body['read_chars'])is int and body['read_chars']==after[1]
                        and(body['next']is None)==complete,'ARCHIVE_PAGE_MISMATCH')
                    if not complete:
                        next_value=signer.resume(body['next'])
                        _require(next_value['kind']=='text'and next_value['field']==field and next_value['node']==identity
                            and next_value['after']==after and next_value['seen']is None,'ARCHIVE_CURSOR_MISMATCH')
                    position,cursor=after,body['next']
                continue
            body=pages.continuation(self.view.connection,self.view.current,self.view.wave,cursor)
            checked+=1;self.publication(body);seen=marker['seen'];total=marker['total'];last=min(total,seen+10)
            _require(set(body)=={'kind','field','node_id','container','total','returned','seen','items','details','next','publication'}
                and body['kind']=='children'and body['field']==field and type(body['node_id'])is int and body['node_id']==identity
                and body['container']=='array'and type(body['total'])is int and body['total']==total
                and type(body['returned'])is int and body['returned']==last-seen
                and type(body['seen'])is int and body['seen']==last and isinstance(body['items'],list)
                and len(body['items'])==last-seen and(body['next']is None)==(last==total),'ARCHIVE_PAGE_MISMATCH')
            table=index.nodes
            children=list(self.view.connection.execute(select(table).where(table.c.tenant_id==self.view.current['tenant_id'],
                table.c.artifact_id==self.view.document(field)['artifact_id'],table.c.parent_id==identity,
                table.c.member_index>=seen,table.c.member_index<last).order_by(table.c.member_index,table.c.node_id).limit(10)).mappings())
            _require(len(children)==last-seen,'ARCHIVE_TREE_MISMATCH')
            page_ref=Reference(self.view,self.originals,deadline=self.deadline)
            for ordinal,(row,item)in enumerate(zip(children,body['items'])):
                self.check();node=self.view._node(row,field);page_ref.cursor=node['node_id']-1
                tape=iter(page_ref.tape(field,after=node['node_id']-1))
                try:
                    value,end=page_ref.walk(field,tape,self.originals[field],node['start'],parent=identity,
                        member=seen+ordinal,path=('items',ordinal,'value'))
                finally:tape.close()
                _require(end==node['end']and isinstance(item,dict)and set(item)=={'node_id','kind','key','index','value'}
                    and type(item['node_id'])is int and item['node_id']==node['node_id']and item['kind']==node['kind']
                    and item['key']is None and type(item['index'])is int and item['index']==seen+ordinal
                    and _same(item['value'],value),'ARCHIVE_PAGE_MISMATCH')
            details=body['details'];_require(isinstance(details,dict)and set(details)=={'collections','texts'},'ARCHIVE_CONTROL_MISMATCH')
            page_ref.markers(details,signer)
            if body['next']is not None:
                value=signer.resume(body['next'])
                _require(value['kind']=='children'and value['field']==field and value['node']==identity
                    and value['after']==last-1 and value['seen']==last,'ARCHIVE_CURSOR_MISMATCH')
                pending.append(('children',dict(marker,cursor=body['next'],after=last-1,seen=last)))
            pending.extend(tasks(details))
        return checked


def compare(view,originals,candidate,*,deadline):
    """No authorization/rollout implied; original input must be admitted first.

    A mismatch result contains only stable codes, never keys, values or signing
    material. Missing/changing projections remain unavailable, not a match.
    """
    try:valid_deadline=type(deadline)in(int,float)and math.isfinite(deadline)
    except OverflowError:valid_deadline=False
    if (not isinstance(originals,dict)or set(originals)!=set(source.FIELDS)
            or any(not isinstance(value,str)for value in originals.values())or not valid_deadline):
        raise ValueError('Invalid independent saved report comparison input')
    from app import console_archive_pages as pages,console_read_models as rm
    reference=Reference(view,originals,deadline=deadline);reference.check()
    signer=pages.Signer(view)
    try:
        _require(isinstance(candidate,dict),'ARCHIVE_PREVIEW_MISMATCH')
        _require(isinstance(candidate.get('archive_pages'),dict)and type(candidate['archive_pages'].get('protocol'))is int
            and candidate['archive_pages']['protocol']==VERSION,'ARCHIVE_CONTROL_MISMATCH')
        try:encoded=json.dumps(candidate,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
        except (ValueError,TypeError,UnicodeError)as error:raise Mismatch('ARCHIVE_PREVIEW_MISMATCH')from error
        _require(len(encoded)<=MAX_BYTES,'ARCHIVE_PREVIEW_MISMATCH')
        candidate=json.loads(encoded)  # Detach a caller-owned mutable DTO.
        reference.raw_equal()
        expected=reference.json_field('report_json')
        _require(isinstance(expected,dict),'ARCHIVE_TREE_MISMATCH')
        objects=reference.json_field('objects_json',path=('object_sample','items'),limit=20)
        _require(isinstance(objects,list),'ARCHIVE_TREE_MISMATCH')
        count=view.node('objects_json')['items']
        _require(type(expected.get('wave_id'))is int and expected['wave_id']==view.wave
            and type(expected.get('objects'))is int and expected['objects']==count,'ARCHIVE_PREVIEW_MISMATCH')
        expected['status']='SUPERSEDED'
        expected['recovery']=dict(successor_run_id=view.bundle['stamp']['successor_run_id'],reassimilated_at=view.bundle['stamp']['created_at'])
        expected['object_sample']=dict(items=objects,total=count,limit=20,offset=0,order='SAVED_MANIFEST_ORDER',reference='ARCHIVED_REPORT_SAMPLE')
        actual={key:value for key,value in candidate.items()if key!='archive_pages'}
        # SQLite legacy timestamps can be naive; compare represented instants,
        # never counters/integers with a weakening numeric tolerance.
        if isinstance(actual.get('recovery'),dict):
            actual=dict(actual,recovery=dict(actual['recovery']))
            if rm.facts.timestamp(actual['recovery'].get('reassimilated_at'))==rm.facts.timestamp(expected['recovery']['reassimilated_at']):
                actual['recovery']['reassimilated_at']=expected['recovery']['reassimilated_at']
        _require(_same(actual,expected),'ARCHIVE_PREVIEW_MISMATCH')
        reference.controls(candidate,signer)
        checked_pages=reference.continuations(candidate['archive_pages'],signer)
        signer.finish();view.finish();reference.check()
        return dict(matches=True,checked_nodes=reference.checked_nodes,checked_pages=checked_pages,reason_codes=[])
    except Mismatch as error:
        signer.finish();view.finish();reference.check()
        return dict(matches=False,checked_nodes=reference.checked_nodes,reason_codes=[str(error)])
    except (ValueError,TypeError,KeyError,OverflowError,RecursionError):
        signer.finish();view.finish();reference.check()
        return dict(matches=False,checked_nodes=reference.checked_nodes,reason_codes=['ARCHIVE_REFERENCE_MISMATCH'])


def compare_saved(engine,wave,*,candidate=None,max_bytes=16*1024*1024,budget_seconds=2.0):
    """Admitted admin comparison, NEVER promotion or an interactive fallback.

    With no candidate, validates the private serializer, not a claimed public
    publication. A future parent gate passes its raw stored payload (not the
    HTTP envelope) and must bind the returned hash/proof before enabling it.
    """
    from app import console_archive_normalize as admission,console_archive_reads as reads
    from app import console_archive_pages as pages,console_archive_report as report
    from app import console_read_models as rm,console_read_panels as panels,console_generation_admin as admin
    admission._options(wave,max_bytes,budget_seconds)
    mode='PRIVATE_SERIALIZER'if candidate is None else'PROVIDED_CANDIDATE'
    with admin.admitted(engine,component='console-report-reference'):
        deadline=time.monotonic()+budget_seconds
        def check():
            if time.monotonic()>=deadline:
                raise rm.ProjectionUnavailable('Orçamento da comparação histórica encerrado; nenhuma leitura promovida.')
        # Use the existing connection-local isolation adapter. OptionEngine
        # nests event dispatchers on instrumented engines and can reject the
        # read-only builder guard; never remove that guard to work around it.
        with panels._comparison_transaction(engine)as connection:
            if connection.dialect.name=='sqlite'and not connection.connection.driver_connection.in_transaction:
                connection.exec_driver_sql('BEGIN')
            admission._policy(connection,budget_seconds,readonly=True)
            if connection.dialect.name=='postgresql'and not connection.scalar(
                    text('SELECT pg_try_advisory_xact_lock(:key)'),dict(key=admission.LOCK_ID)):
                return dict(state='BUSY',wave_id=wave,mode=mode,promoted=False)
            current=rm.state(connection)
            with reads.View(connection,current,wave)as view:
                signer=pages.Signer(view)
                original=admission._reference(connection,wave)
                original,bodies=admission.read_originals(connection,wave,original,max_bytes=max_bytes,check=check)
                if bodies is None:return dict(state='ADMISSION_REQUIRED',wave_id=wave,mode=mode,promoted=False,
                    max_bytes=max_bytes,total_bytes=original['total_bytes'],size_bytes=original['size_bytes'])
                if candidate is None:
                    with panels.building(connection,current['tenant_id'])as projection:
                        candidate=report.compose(projection,wave,deadline=deadline)
                try:
                    encoded=json.dumps(candidate,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
                    if len(encoded)>MAX_BYTES:raise ValueError('Oversized candidate')
                    candidate=json.loads(encoded)
                    digest=hashlib.sha256(encoded).hexdigest()
                except (ValueError,TypeError,UnicodeError,OverflowError,RecursionError):digest=None
                result=compare(view,bodies,candidate,deadline=deadline)
                signature=dict(signer.stamp);private_signer=dict(signer.signer)
                signer.finish();check()
        # A repeatable-read comparison is a point-in-time proof, not permission
        # to promote after a concurrent rebuild/reparent/guard/key change.
        with engine.connect()as connection:
            check();admission._policy(connection,max(.001,deadline-time.monotonic()),readonly=True)
            with reads.View(connection,rm.state(connection),wave)as latest:
                signer=pages.Signer(latest)
                if signer.stamp!=signature or signer.signer!=private_signer:
                    raise pages.PageChanged('A evidência mudou durante a comparação; repita antes de promover.')
                admission._verify(connection,wave,original);signer.finish();check()
        check()
        return dict(result,state='MATCH'if result['matches']else'MISMATCH',wave_id=wave,mode=mode,promoted=False,
            candidate_sha256=digest,reference=signature)
