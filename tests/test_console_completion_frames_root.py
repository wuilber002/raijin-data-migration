"""The original-domain capture, normal Root replacement and private frame agree."""

from datetime import timedelta

from sqlalchemy import delete, update

from app import main, console_completion_frames as frames, console_completion_geometry as geometry
from test_console_completion_geometry import report_model, cost_model, pricing_postgres, prepared_geometry, root, AT
from test_console_completion_frames import read, finish
from test_console_read_models import settle


def test_real_root_preserves_frame_before_images_while_applying_domain_changes(report_model):
    with root(report_model) as (connection, current):
        expected = {kind:geometry.page(connection, current, 1, kind)['items'] for kind in frames.KINDS}
        generation = frames.begin(connection, current, 1)['generation']
        assert frames.advance(connection, current, generation, limit=1) == 1
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(
            started_at=AT-timedelta(seconds=10), completed_at=AT, bytes_transferred=99))
        connection.execute(delete(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 2))
        connection.execute(delete(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 2))
    settle(report_model)
    finish(report_model, generation)
    for kind in frames.KINDS:
        assert read(report_model, generation, kind) == expected[kind]
