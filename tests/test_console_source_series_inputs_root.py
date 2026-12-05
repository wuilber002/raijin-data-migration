"""The ordinary Root freezes throughput before replacing membership/ledger."""
from sqlalchemy import delete,select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_source_series as series,console_source_series_inputs as capture
from test_console_completion_geometry import report_model,cost_model,pricing_postgres,prepared_geometry,root
from test_console_read_models import settle


def test_ordinary_root_preserves_old_history_for_active_throughput_capture(report_model):
    with Session(report_model) as session:
        reference=main.source_throughput_samples(1,buckets=24,session=session)
    with root(report_model) as (connection,current):
        generation=capture.begin(connection,current,1)['generation']
    with Session(report_model) as session:
        session.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id==1).values(bytes_transferred=7))
        session.execute(delete(main.TransferLaneSegment).where(main.TransferLaneSegment.id==2))
        session.commit()
    settle(report_model)
    with root(report_model) as (connection,current):
        saved=capture._saved(connection,current,generation,'transfer_lane_segments',[1,2])
        assert set(saved)=={1,2}
        assert capture._decode(saved[1],'transfer_lane_segments')['completion_input']['bytes_transferred']!=7
    for _ in range(100):
        with root(report_model) as (connection,current):
            if capture._get(connection,current,generation)['state']=='SEALED':break
            assert 0<capture.advance(connection,current,generation,limit=1)<=1
    else:raise AssertionError('Throughput capture did not seal')
    with root(report_model) as (connection,current):
        series.begin(connection,current,generation,resolution=24,input_kind='throughput')
    for _ in range(1000):
        with root(report_model) as (connection,current):
            if series._get(connection,current,generation,24)['phase']=='DONE':
                result=series.result(connection,current,generation,resolution=24)
                break
            assert 0<series.advance(connection,current,generation,resolution=24,limit=1)<=1
    else:raise AssertionError('Throughput series did not finish')
    assert result==reference
