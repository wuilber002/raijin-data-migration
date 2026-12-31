"""Bound controller packing; keep history scans outside write transactions."""
from time import monotonic

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.forecast_cache import ForecastCache

cooldown = ForecastCache(limit=256)


class NeedHistory(Exception):
    pass


class Deferred(Exception):
    pass


def limits(session):
    if session.get_bind().dialect.name == "postgresql":
        session.execute(text("""SELECT set_config(name,
            LEAST(NULLIF(setting::int,0), CASE name WHEN 'lock_timeout' THEN 750 ELSE 10000 END)::text,true)
            FROM pg_settings WHERE name IN ('lock_timeout','statement_timeout')"""))


def check(session):
    if monotonic() >= session.info.get("packing_deadline", float("inf")):
        raise Deferred("unit_budget")


def inputs(session, run, settings):
    if "packing_deadline" not in session.info:
        return None
    check(session)
    key = (run.id, run.source_id, run.restore_tier, settings.multipart_part_size_mib,
           settings.max_throughput_mbps)
    saved = session.info.get("packing_history")
    if not saved:
        raise NeedHistory(key)
    if saved[0] != key:
        raise Deferred("inputs_changed")
    return saved[1]


def prepare(session, key):
    from app import main as m
    _, source, tier, size, cap = key
    limits(session)
    profiles = m.transfer_history_profiles(session, source, size)
    lane = m.hierarchical_lane_capacity_profile(session, source, cap)
    restore = m.observed_restore_forecast_seconds(session, source, tier)
    session.rollback()
    check(session)
    session.info["packing_history"] = (key, (profiles, lane, restore))


def run_unit(session, run_id, checkpoint, work):
    """Retry admission once after a rollback-only, unfenced history read."""
    key = (session.get_bind().engine, run_id)
    if not cooldown.read_allowed(key, (), monotonic()):
        return False
    session.info["packing_deadline"] = monotonic() + 30
    try:
        limits(session)
        try:
            more = work()
        except NeedHistory as request:
            session.rollback()
            checkpoint()
            prepare(session, request.args[0])
            checkpoint()
            limits(session)
            more = work()
        session.flush()
        check(session)
        session.commit()
        cooldown.read_succeeded(key)
        return more
    except (Deferred, DBAPIError) as exc:
        session.rollback()
        if isinstance(exc, DBAPIError):
            reason = getattr(exc.orig, "sqlstate", None)
            if reason != "55P03" and not (reason == "57014" and "statement timeout" in str(exc.orig).lower()):
                raise
        else:
            reason = str(exc)
        cooldown.defer_read(key, (), monotonic())
        print(f"MATERIALIZATION_DEFERRED run_id={run_id} reason={reason}", flush=True)
        return False
    finally:
        session.info.pop("packing_history", None)
        session.info.pop("packing_deadline", None)
