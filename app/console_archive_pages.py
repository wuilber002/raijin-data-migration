"""Signed bounded pages of frozen evidence, never authorization or aggregation.

HTTP callers must check Viewer access and the parent publication fence first.
Tokens bind one immutable index, owner, namespace and signing generation, not
the global copy-progress revision. No reader queues/consolidates/repairs data.
"""

import base64
import hashlib
import hmac
import json
import re
import time

from sqlalchemy import select

from app import console_archive_reads as reads, console_report_page_tokens as tokens

VERSION = 1
MAX_TOKEN = 2048
MAX_PAGE = 10
DOMAIN = 'raijin.saved-wave'
PageChanged = tokens.PageChanged


def _signer(connection):
    from app import console_read_models as rm
    row=connection.execute(select(tokens.control).where(tokens.control.c.id==1)).mappings().first()
    if (row is None or row['protocol']!=tokens.VERSION or not tokens._hex(row['generation'])
            or not tokens._hex(row['signing_key'],64)):
        raise rm.ArchivePending('Assinatura do histórico preservado indisponível.')
    return dict(row)


class Signer:
    def __init__(self,view):
        from app import main,console_archive_report as report,console_read_models as rm
        self.view=view
        self.signer=_signer(view.connection)
        owner=view.connection.scalar(select(main.Wave.source_id).where(main.Wave.id==view.wave))
        if type(owner)is not int or not 0<owner<2**63:
            raise rm.ArchivePending('Dono da evidência histórica indisponível.')
        self.stamp=dict(v=VERSION,domain=DOMAIN,policy=report.VERSION,tenant=view.current['tenant_id'],
            generation=view.publication['generation'],wave=view.wave,owner=owner,
            head=view.publication['source_version'],
            bundle=hashlib.sha256(view.publication['bundle_json'].encode('utf-8')).hexdigest(),
            signing=self.signer['generation'])

    def position(self,kind,field,node,after,seen):
        if kind=='file':
            if (not isinstance(field,str)or field not in reads.source.FIELDS
                    or node is not None or after is not None or seen is not None):
                raise ValueError('Invalid archived file reference')
            return self.view.document(field)
        if (not isinstance(field,str)or field not in {'report_json','objects_json'}
                or not isinstance(kind,str)or kind not in {'children','text'}):
            raise ValueError('Invalid archived continuation kind')
        entry=self.view.node(field,node)
        if kind=='text':
            if entry['kind']!='string' or seen is not None:
                raise ValueError('Invalid archived text continuation')
            if after is not None and (not isinstance(after,list)or len(after)!=2
                    or any(type(value)is not int for value in after)
                    or not 0<=after[0]<=entry['end']-entry['start']-2
                    or not 0<=after[1]<=entry['chars']):
                raise ValueError('Invalid archived text position')
        else:
            if entry['kind']not in {'array','object'}or type(seen)is not int or not 0<=seen<=entry['items']:
                raise ValueError('Invalid archived collection coverage')
            if after is None:
                if seen:raise ValueError('Invalid initial archived position')
            elif (type(after)is not int or not 0<=after<2**63 or not seen
                    or entry['kind']=='array'and seen!=after+1):
                raise ValueError('Invalid archived collection position')
        return entry

    def issue(self,kind,field,node,*,after=None,seen=None):
        self.position(kind,field,node,after,seen)
        body=dict(self.stamp,kind=kind,field=field,node=node,after=after,seen=seen)
        payload=base64.urlsafe_b64encode(json.dumps(body,separators=(',',':'),allow_nan=False).encode('utf-8')).decode().rstrip('=')
        value=payload+'.'+tokens._sign(payload,self.signer['signing_key'])
        if len(value)>MAX_TOKEN:raise ValueError('Archived cursor exceeds its bounded envelope')
        return value

    def resume(self,cursor):
        if not isinstance(cursor,str)or not 1<=len(cursor)<=MAX_TOKEN or cursor.count('.')!=1:
            raise ValueError('Invalid archived cursor encoding')
        payload,signature=cursor.split('.')
        if not re.fullmatch('[A-Za-z0-9_-]+',payload)or not tokens._hex(signature,64):
            raise ValueError('Invalid archived cursor encoding')
        if not hmac.compare_digest(signature,tokens._sign(payload,self.signer['signing_key'])):
            raise ValueError('Invalid archived cursor signature')
        try:
            raw=base64.b64decode(payload+'='*((-len(payload))%4),altchars=b'-_',validate=True)
            if base64.urlsafe_b64encode(raw).decode().rstrip('=')!=payload:
                raise ValueError('Noncanonical archived cursor')
            value=json.loads(raw,object_pairs_hook=tokens._pairs)
        except (ValueError,UnicodeError,RecursionError)as error:
            raise ValueError('Invalid archived cursor payload')from error
        if not isinstance(value,dict)or set(value)!={*self.stamp,'kind','field','node','after','seen'}:
            raise ValueError('Invalid archived cursor fields')
        if any(type(value[name])is not type(expected)or value[name]!=expected for name,expected in self.stamp.items()):
            raise PageChanged('A evidência arquivada mudou; reabra o relatório antes de continuar.')
        self.position(value['kind'],value['field'],value['node'],value['after'],value['seen'])
        return value

    def finish(self):
        from app import main
        latest=_signer(self.view.connection)
        owner=self.view.connection.scalar(select(main.Wave.source_id).where(main.Wave.id==self.view.wave))
        if latest!=self.signer or owner!=self.stamp['owner']:
            raise PageChanged('A referência de leitura mudou; reabra o relatório.')


def descriptors(view,preview,*,signer=None,include_files=False):
    """Attach opaque controls; existing internal positions confer no access."""
    signer=signer or Signer(view)
    collections=[dict(item,cursor=signer.issue('children',item['field'],item['node_id'],
        after=item['after'],seen=item['seen']))for item in preview.collections.values()]
    texts=[dict(item,cursor=signer.issue('text',item['field'],item['node_id'],after=item['after']))
        for item in preview.texts.values()]
    result=dict(collections=collections,texts=texts)
    if include_files:
        from app import console_archive_files
        result['files']=console_archive_files.descriptors(view,signer)
    return result,signer


def continuation(connection,current,wave,cursor,*,limit=None):
    from app import console_archive_report as report,console_read_models as rm
    deadline=time.monotonic()+report.DEFAULT_SECONDS
    with reads.View(connection,current,wave)as view:
        signer=Signer(view)
        value=signer.resume(cursor)
        if value['kind']=='file':
            raise ValueError('Archived file token requires the file route')
        maximum=MAX_PAGE if value['kind']=='children'else reads.MAX_RAW
        minimum=1 if value['kind']=='children'else 12
        limit=(MAX_PAGE if value['kind']=='children'else reads.MAX_RAW)if limit is None else limit
        if type(limit)is not int or not minimum<=limit<=maximum:
            raise ValueError('Invalid archived page limit')
        if value['kind']=='text':
            page=view.text(value['field'],value['node'],after=value['after'],limit=limit)
            result=dict(kind='text',field=value['field'],node_id=value['node'],text=page['text'],
                total_chars=page['total_chars'],read_chars=page['read_chars'],
                next=signer.issue('text',value['field'],value['node'],after=page['next'])if page['next']is not None else None)
        else:
            node=view.node(value['field'],value['node'])
            page=view.children(value['field'],value['node'],after=value['after'],seen=value['seen'],limit=limit)
            preview=report.Preview(view,deadline=deadline)
            items=[dict(node_id=child['node_id'],kind=child['kind'],key=json.loads(child['key_json'])if child['key_json']is not None else None,
                index=child['member_index'],value=preview.value(value['field'],child,('items',ordinal,'value')))
                for ordinal,child in enumerate(page['items'])]
            details,_=descriptors(view,preview,signer=signer)
            result=dict(kind='children',field=value['field'],node_id=value['node'],container=node['kind'],
                total=page['total'],returned=len(items),seen=page['seen'],items=items,details=details,
                next=signer.issue('children',value['field'],value['node'],after=page['next'],seen=page['seen'])
                    if page['next']is not None else None)
        result['publication']=dict(generation=view.publication['generation'],source_version=view.publication['source_version'],
            computed_at=rm.facts.timestamp(view.publication['computed_at']).isoformat())
        try:
            if len(json.dumps(result,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode('utf-8'))>report.MAX_BYTES:
                raise ValueError('Oversized archived page')
        except (ValueError,TypeError,UnicodeError)as error:
            raise rm.ArchivePending('Página histórica excedeu o limite; conteúdo preservado.')from error
        signer.finish()
        if time.monotonic()>=deadline:
            raise rm.ArchivePending('Orçamento da página histórica encerrado; tente novamente.')
        return result
