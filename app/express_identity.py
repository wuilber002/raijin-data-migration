"""Presentation metadata only. A P0 mark never authorizes dispatch."""
from sqlalchemy import select

from app import express_priority


def _origins(session, ids):
    from app.main import Wave

    # Use the same durable ownership test as dispatch, not its transient grant
    # or the urgency score. Only touch identities already in the response.
    ids = {value for value in ids if type(value) is int and value > 0}
    if not ids:
        return {}
    query = select(Wave.id, Wave.creation_configuration_id).where(
        Wave.id.in_(ids), express_priority.requires_window(Wave.id))
    return dict(session.execute(query).all())


def _mark(row, origins, key="wave_id"):
    if not row or row.get(key) not in origins:
        return row
    return dict(row, express_p0=True, express_configuration_id=origins[row[key]])


def rows(session, items, key="wave_id"):
    origins = _origins(session, (item.get(key) for item in items))
    return [_mark(item, origins, key) for item in items] if origins else items


def detail(session, item):
    return _mark(item, _origins(session, [item.get("wave_id")]))


def queue(session, payload):
    """Include workers even if their wave isn't on the visible monitor page."""
    lane = payload.get("continuous_lane") or {}
    parts = [(payload, "waves"), (payload, "planned_lookahead"),
             (lane, "workers"), (lane, "recent_dispatches")]
    decision = lane.get("next_decision")
    ids = [row.get("wave_id") for data, field in parts for row in data.get(field) or ()]
    if decision:
        ids.append(decision.get("wave_id"))
    origins = _origins(session, ids)
    if not origins:
        return payload
    # Published snapshots can be shared. Never write badges back into them.
    result = dict(payload, continuous_lane=dict(lane))
    for data, field in parts:
        if data.get(field):
            target = result if data is payload else result["continuous_lane"]
            target[field] = [_mark(row, origins) for row in data[field]]
    if decision:
        result["continuous_lane"]["next_decision"] = _mark(decision, origins)
    return result


def retries(session, report):
    files = [item for group in report["groups"] for item in group["files"]]
    origins = _origins(session, (item["wave_id"] for item in files))
    if origins:
        for group in report["groups"]:
            group["files"] = [_mark(item, origins) for item in group["files"]]
    return report
