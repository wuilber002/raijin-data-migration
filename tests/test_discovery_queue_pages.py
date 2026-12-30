from datetime import datetime, timezone

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app import main


def test_pages_include_repeated_sources_and_break_timestamp_ties_by_id():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        source = main.Source(name="history", s3_bucket="history", aws_region="us-east-1",
                             destination_bucket="destination")
        session.add(source)
        session.flush()
        for i in range(1, 26):
            session.add(main.DiscoveryJob(
                id=i, source_id=source.id, state=main.TaskState.SUCCEEDED,
                created_at=datetime(2026, 1, 2 if i == 2 else 1, tzinfo=timezone.utc)))
        session.commit()
        first = main.discovery_queue(session=session, page=1)
        assert first["pages"] == 5
        assert [row["id"] for row in first["items"]] == [2, 25, 24, 23, 22, 21]
        last = main.discovery_queue(session=session, page=99)
        assert last["page"] == 5
        assert [row["id"] for row in last["items"]] == [1]
        assert len(last["items"][0]["history"]) == 20
        focused = main.discovery_queue(session=session, page=1, focus_job_id=4)
        assert [row["id"] for row in focused["items"]] == [4]
