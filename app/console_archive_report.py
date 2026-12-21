"""Private bounded preview of the *saved* wave report, not live task history.

Continuations include signed controls bound to the frozen index. HTTP routes
still require authorization and the parent publication gate. Whole-history
comparison and complete-file delivery are separate requirements; this module
does NOT register/promote a wave-report reader.
"""

import json
import math
import time

from app import console_archive_reads as reads

VERSION = 1
MAX_NODES = 2048
MAX_BYTES = 1_000_000
MAX_MEMBERS = 128  # Generated structural DTOs; growing histories are arrays.
ARRAY_PAGE = 10
TEXT_PREVIEW = 256
DEFAULT_SECONDS = 2.0


def _validate_budget(max_nodes,deadline):
    if type(max_nodes)is not int or not 1<=max_nodes<=MAX_NODES:
        raise ValueError('Invalid archived preview node budget')
    try:
        if deadline is not None and (type(deadline)not in(int,float)or not math.isfinite(deadline)):
            raise ValueError('Invalid archived preview deadline')
    except OverflowError as error:
        raise ValueError('Invalid archived preview deadline')from error


class Preview:
    def __init__(self, view, *, max_nodes=MAX_NODES, deadline=None):
        _validate_budget(max_nodes,deadline)
        self.view,self.remaining=view,max_nodes
        self.deadline=deadline
        self.collections,self.texts={},{}

    def check(self):
        from app import console_read_models as rm
        if not self.remaining or self.deadline is not None and time.monotonic()>=self.deadline:
            raise rm.ArchivePending('Prévia histórica excedeu o orçamento; publicação anterior preservada.')

    def _discard(self, field, path):
        # Duplicate object member: json.loads keeps the last value. Preserve
        # all occurrences in the tree, but do not expose the old value's pager
        # as if it belonged to the replacement visible in the preview.
        for catalog in (self.collections,self.texts):
            for key in list(catalog):
                if key[0]==field and key[1][:len(path)]==path:
                    del catalog[key]

    def value(self, field, node, path=()):
        from app import console_read_models as rm
        self.check()
        self.remaining-=1
        kind=node['kind']
        if kind=='string':
            if node['chars']<=TEXT_PREVIEW:
                return self.view.scalar(field,node['node_id'])
            page=self.view.text(field,node['node_id'],limit=TEXT_PREVIEW)
            self.texts[field,path]=dict(field=field,path=list(path),node_id=node['node_id'],
                total_chars=page['total_chars'],returned_chars=page['read_chars'],after=page['next'])
            return page['text']
        if kind not in {'object','array'}:
            return self.view.scalar(field,node['node_id'])
        if kind=='object':
            if node['items']>MAX_MEMBERS:
                raise rm.ArchivePending('Estrutura histórica incompatível; consulte a evidência original.')
            output,after,seen={},None,0
            while seen<node['items']:
                self.check()
                page=self.view.children(field,node['node_id'],after=after,seen=seen,
                    limit=min(reads.MAX_PAGE,self.remaining))
                for child in page['items']:
                    name=json.loads(child['key_json'])
                    child_path=(*path,name)
                    if name in output:self._discard(field,child_path)
                    output[name]=self.value(field,child,child_path)
                after,seen=page['next'],page['seen']
                if after is None:break
            return output
        limit=3 if path and path[-1] in {'reasons','sample_keys'} else ARRAY_PAGE
        if path == ('storage_tiers',):
            limit = reads.MAX_PAGE
        self.check()if node['items']else None
        page=self.view.children(field,node['node_id'],limit=min(limit,max(1,self.remaining)))
        output=[self.value(field,child,(*path,child['member_index']))for child in page['items']]
        if page['next']is not None:
            self.collections[field,path]=dict(field=field,path=list(path),node_id=node['node_id'],
                kind=kind,total=page['total'],returned=len(output),after=page['next'],seen=page['seen'])
        return output


def compose(projection, wave, *, max_nodes=MAX_NODES, deadline=None):
    """Same saved evidence/status/recovery as legacy, with explicit previews.

    Only the admitted private serializer can compose. HTTP eventually reads a
    published DTO; it must never call this to satisfy a missing report.
    """
    from app import console_read_models as rm, console_read_panels as panels
    _validate_budget(max_nodes,deadline)
    if panels.current(projection.session)is not projection:
        raise RuntimeError('Archived report composition requires the private builder')
    if deadline is None:
        deadline=projection.deadline if projection.deadline is not None else time.monotonic()+DEFAULT_SECONDS
    _validate_budget(max_nodes,deadline)
    if deadline is not None and time.monotonic()>=deadline:
        raise rm.ArchivePending('Orçamento da prévia histórica encerrado; nenhum cálculo foi iniciado.')
    current=rm.state(projection.connection)
    with reads.View(projection.connection,current,wave)as view:
        preview=Preview(view,max_nodes=max_nodes,deadline=deadline)
        report=preview.value('report_json',view.node('report_json'))
        if not isinstance(report,dict)or type(report.get('wave_id'))is not int or report.get('wave_id')!=wave:
            raise rm.ArchivePending('Identidade do relatório histórico incompatível.')
        if any(type(report.get(name))is not int or report[name]<0 for name in ('objects','bytes')):
            raise rm.ArchivePending('Totais históricos ausentes ou incompatíveis.')
        for name in ('status','recovery','history_pages','object_sample','archive_pages'):
            preview._discard('report_json',(name,))
        report['status']='SUPERSEDED'
        report['recovery']=dict(successor_run_id=view.bundle['stamp']['successor_run_id'],
            reassimilated_at=view.bundle['stamp']['created_at'])
        # Never offer an old operational cursor from an earlier software
        # generation as if it were a cursor over this frozen evidence.
        report.pop('history_pages',None)
        root=view.node('objects_json')
        if type(report.get('objects'))is not int or root['items']!=report.get('objects'):
            raise rm.ArchivePending('Amostra e totais históricos não pertencem à mesma evidência.')
        page=view.children('objects_json',limit=20)
        sample=[preview.value('objects_json',child,('object_sample','items',child['member_index']))for child in page['items']]
        if any(not isinstance(item,dict)or type(item.get('id'))is not int or item['id']<1
                or not isinstance(item.get('key'),str)or not isinstance(item.get('state'),str)
                or type(item.get('size_bytes'))is not int or item['size_bytes']<0 for item in sample):
            raise rm.ArchivePending('Amostra histórica incompatível; nenhuma linha foi inventada.')
        report['object_sample']=dict(items=sample,total=root['items'],limit=20,offset=0,
            order='SAVED_MANIFEST_ORDER',reference='ARCHIVED_REPORT_SAMPLE')
        if page['next']is not None:
            preview.collections['objects_json',('object_sample','items')]=dict(field='objects_json',
                path=['object_sample','items'],node_id=1,kind='array',total=root['items'],returned=len(sample),
                after=page['next'],seen=page['seen'])
        from app import console_archive_pages
        details,signer=console_archive_pages.descriptors(view,preview,include_files=True)
        report['archive_pages']=dict(protocol=VERSION,wave_id=wave,generation=view.publication['generation'],
            source_version=view.publication['source_version'],computed_at=rm.facts.timestamp(view.publication['computed_at']).isoformat(),
            root_node=1,**details)
        try:
            if len(json.dumps(report,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode('utf-8'))>MAX_BYTES:
                raise ValueError('Archived preview exceeds its physical publication envelope')
        except (ValueError,TypeError,UnicodeError)as error:
            raise rm.ArchivePending('Prévia histórica incompatível; evidência original preservada.')from error
        signer.finish()
        if time.monotonic()>=deadline:
            raise rm.ArchivePending('Orçamento da prévia histórica encerrado; publicação anterior preservada.')
        return report
