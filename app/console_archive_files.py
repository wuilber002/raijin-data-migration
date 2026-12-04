"""Stream already-persisted immutable evidence, not a recalculated export.

Authorization, parent publication and signed reference are checked before the
first byte. Each part is a bounded PK read in its own short connection; no DB
transaction is held across client backpressure. Canonical fragments are never
deleted by namespace GC. New generated exports still need the artifact jobs.
"""

from dataclasses import dataclass
import time

from sqlalchemy import text

from app import console_archive_reads as reads,console_recovery_fragments as source

FORMATS={
    'report_json':('saved-report.json','application/json'),
    'objects_json':('saved-objects.json','application/json'),
    'manifest_csv':('saved-manifest.csv','text/csv'),
}


def bound(connection):
    """Local transaction policy only; never persists settings or writes data."""
    if connection.dialect.name=='postgresql':
        connection.execute(text('SET TRANSACTION READ ONLY'))
        connection.execute(text("SET LOCAL statement_timeout='2000ms'"))
        connection.execute(text("SET LOCAL lock_timeout='250ms'"))


def descriptors(view,signer):
    return [dict(field=field,cursor=signer.issue('file',field,None),
        filename=f'wave-{view.wave}-{suffix}',media_type=media,
        # Exact decimal bytes even if a client cannot represent a BIGINT.
        size_bytes=str(view.document(field)['bytes']))for field,(suffix,media)in FORMATS.items()]


@dataclass(frozen=True)
class File:
    wave: int
    field: str
    document: dict
    generation: str
    source_version: int

    @property
    def media_type(self):return FORMATS[self.field][1]

    @property
    def headers(self):
        doc=self.document
        return {'Content-Disposition':f'attachment; filename="wave-{self.wave}-{FORMATS[self.field][0]}"',
            'Content-Length':str(doc['bytes']),'Cache-Control':'private, no-store',
            'Accept-Ranges':'none','X-Content-Type-Options':'nosniff',
            'ETag':f'"saved-{doc["artifact_id"]}-{doc["checksum"]}"',
            'X-Raijin-Archive-Generation':self.generation,'X-Raijin-Archive-Version':str(self.source_version),
            'X-Raijin-Artifact-Chain-SHA256':doc['checksum']}

    def chunks(self,engine):
        """Fixed memory; withhold the last bytes until whole-file validation.

        Content-Length is mandatory. A corrupt/missing part fails the stream,
        never returns a successful truncated file or recalculates a replacement.
        The identity admitted at start stays immutable even if Root advances.
        """
        from app import console_read_models as rm
        doc=self.document
        checksum,chars,bytes_count=source.INITIAL_CHAIN,0,0
        for ordinal in range(doc['parts']):
            with engine.connect()as connection:
                bound(connection)
                body,digest=source.part(connection,doc,ordinal)
            value=body.encode('utf-8')
            chars+=len(body);bytes_count+=len(value)
            checksum=source.chain(checksum,ordinal,body,digest)
            if chars>doc['chars']or bytes_count>doc['bytes']:
                raise rm.ArchivePending('Integridade do arquivo histórico incompatível; download interrompido.')
            if ordinal==doc['parts']-1 and (chars!=doc['chars']or bytes_count!=doc['bytes']or checksum!=doc['checksum']):
                raise rm.ArchivePending('Integridade do arquivo histórico incompatível; download interrompido.')
            yield value
        if not doc['parts']and (doc['chars']or doc['bytes']or doc['checksum']!=source.INITIAL_CHAIN):
            raise rm.ArchivePending('Arquivo histórico vazio incompatível; download interrompido.')


def prepare(connection,current,wave,cursor):
    """Metadata only, checked before headers; not the authorization boundary."""
    from app import console_archive_pages as pages,console_archive_report as report,console_read_models as rm
    deadline=time.monotonic()+report.DEFAULT_SECONDS
    with reads.View(connection,current,wave)as view:
        signer=pages.Signer(view)
        value=signer.resume(cursor)
        if value['kind']!='file' or value['field']not in FORMATS:
            raise ValueError('Not an archived file reference')
        result=File(wave=wave,field=value['field'],document=dict(view.document(value['field'])),
            generation=view.publication['generation'],source_version=view.publication['source_version'])
        signer.finish()
        if time.monotonic()>=deadline:
            raise rm.ArchivePending('Orçamento dos metadados históricos encerrado; tente novamente.')
        return result
