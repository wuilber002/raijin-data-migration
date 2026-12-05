"""The ordinary Root continues every resolution without requests or cloud work."""
import json
from datetime import timedelta

from sqlalchemy import select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_source_series_driver as driver
from test_console_completion_geometry import report_model,cost_model,pricing_postgres,prepared_geometry,root,AT
from test_console_read_models import settle


def test_real_root_finishes_watch_then_automatically_coalesces_new_applied_history(report_model):
    with Session(report_model) as session:
        session.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id==1).values(
            started_at=AT,completed_at=AT+timedelta(seconds=10)))
        session.commit()
    settle(report_model)
    with Session(report_model) as session:reference=main.source_throughput_samples(1,buckets=180,session=session)
    with report_model.connect() as connection:
        tasks=list(connection.execute(select(main.Task)))
        routes=list(connection.execute(select(rm.routes)))
    driver.configure(report_model,1)
    for _ in range(1500):
        output=rm.consume(report_model,batch_size=100,budget_seconds=2)
        assert output['processed']+output['inventory_processed']<=100
        with report_model.connect() as connection:state=driver.status(connection,rm.state(connection),1)
        assert state['state']!='BLOCKED',state
        if state['state']=='CURRENT':break
    else:raise AssertionError('Root throughput subscription did not finish')
    with report_model.connect() as connection:
        parents=list(connection.execute(select(driver.parents)).mappings())
        assert {row['resolution'] for row in parents}==set(range(24,361))
        parent=next(row for row in parents if row['resolution']==180)
        assert json.loads(parent['payload_json'])==json.loads(rm.dumps(reference))
        assert list(connection.execute(select(main.Task)))==tasks
        assert list(connection.execute(select(rm.routes)))==routes
    with Session(report_model) as session:
        session.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id==1).values(bytes_transferred=17))
        session.commit()
    for _ in range(50):
        rm.consume(report_model,batch_size=100,budget_seconds=2)
        with report_model.connect() as connection:
            current=rm.state(connection);new=driver.status(connection,current,1)
            if new['generation'] is not None:
                assert new['generation']!=state['last_generation']
                saved=connection.execute(select(driver.parents).where(driver.parents.c.resolution==180)).mappings().one()
                assert saved['generation']==state['last_generation']
                break
    else:raise AssertionError('Root did not schedule the updated series')
