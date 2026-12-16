"""Project metadata final read uses the original row, not a new trigger."""
import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

import test_maintenance_http
from app import main, console_project_summary_pages as pages
from test_cost_pricing_reads_postgres import pricing_postgres


def test_project_metadata_read_is_current_nowait_and_held_to_commit(pricing_postgres):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(insert(main.MigrationProject).values(id=7,name='before',status='CONFIGURED'))
    with engine.connect() as writer:
        pending=writer.begin()
        writer.execute(update(main.MigrationProject).where(main.MigrationProject.id==7).values(name='after'))
        with Session(engine) as reader:
            with pytest.raises(pages.CheckpointChanged,match='busy'):
                pages.lock_operational_project_metadata(reader,7)
            assert reader.scalar(select(main.MigrationProject.name).where(main.MigrationProject.id==7))=='before'
            reader.rollback()
        pending.commit()
    with Session(engine) as reader,engine.connect() as writer:
        metadata=pages.lock_operational_project_metadata(reader,7)
        assert metadata['name']=='after' and metadata['status']=='CONFIGURED' and metadata['archived_at'] is None
        assert metadata['selection_policy']=='DEADLINE_FIRST'
        blocked=writer.begin();writer.execute(text("SET LOCAL lock_timeout='150ms'"))
        with pytest.raises(DBAPIError) as error:
            writer.execute(update(main.MigrationProject).where(main.MigrationProject.id==7).values(status='PAUSED'))
        assert getattr(error.value.orig,'sqlstate',None)=='55P03'
        blocked.rollback();reader.commit()
        with writer.begin():
            writer.execute(update(main.MigrationProject).where(main.MigrationProject.id==7).values(status='PAUSED'))
    with Session(engine) as reader:
        assert pages.lock_operational_project_metadata(reader,7)['status']=='PAUSED'
        with pytest.raises(pages.FenceUnavailable):pages.lock_operational_project_metadata(reader,999)
