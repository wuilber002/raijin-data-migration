"""The managed fallback must not treat a truncated history as proof."""
from datetime import timedelta

import pytest
from sqlalchemy import create_engine, delete, insert, text, update
from sqlalchemy.orm import Session

import test_maintenance_http  # Initialise isolated application settings.
from app import main, console_source_change_read as changes


def test_bounded_change_evidence_refuses_truncated_or_unindexed_history(monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(main.console_read_admission,'read_projection',lambda *_a,**_k:None)
    monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_a,**_k:True)
    monkeypatch.setattr(main.console_read_panels,'current',lambda *_a:None)
    now=main.utcnow()
    with Session(engine) as session:
        session.info['console_projection_validation']=True
        source=main.Source(id=1,name='source',s3_bucket='bucket',aws_region='us-east-1',
            destination_bucket='dest',destination_validation_at=now)
        session.add(source);session.flush()
        assert changes.current_validation(session,1,now) is False
        session.execute(insert(main.DiscoveryChange),[dict(id=i,source_id=1,object_key=f'key-{i}',
            change_type='MODIFIED' if i==1 else 'ADDED',detected_at=now-timedelta(seconds=258-i))
            for i in range(1,258)])
        session.flush()
        assert changes.current_validation(session,1,now) is None
        assert main.source_summary(1,session,operational=True,managed_read=True)['destination_validation']['current_for_modified_changes'] is None
        # The untruncated legacy reader is still exact.
        assert main.source_summary(1,session,operational=True)['destination_validation']['current_for_modified_changes'] is True
        session.execute(delete(main.DiscoveryChange).where(main.DiscoveryChange.id==257))
        assert changes.current_validation(session,1,now) is True  # Oldest pending item is now 256th.
        session.execute(insert(main.DiscoveryChange).values(id=257,source_id=1,object_key='key-257',
            change_type='ADDED',detected_at=now-timedelta(seconds=1)))
        session.execute(update(main.DiscoveryChange).where(main.DiscoveryChange.id==257).values(change_type='MODIFIED'))
        assert changes.current_validation(session,1,now) is True
        assert changes.current_validation(session,1,now-timedelta(days=1)) is False
        session.execute(text('DROP INDEX ix_discovery_changes_source_detected'))
        assert changes.current_validation(session,1,now) is None
        session.execute(text("CREATE INDEX test_partial_changes ON discovery_changes (source_id,detected_at) WHERE change_type='MODIFIED'"))
        assert changes.current_validation(session,1,now) is None
        assert changes.current_validation(session,1,None) is False
        with pytest.raises(ValueError):changes.current_validation(session,True,now)
    engine.dispose()
