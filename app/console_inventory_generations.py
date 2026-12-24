"""Bounded last-complete inventories, independent from the live partial view.

Only the admitted single consolidator calls these writers. Readers use the
published projection; neither HTTP nor this module scans the object inventory.
An indexed live projection supplies resumable generation membership. Active
members freeze identity/size/tier; only matching delivery evidence can change
their OCI coverage. Old generations are collected in bounded batches.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, MetaData, String,
                        Table, Text, and_, delete, or_, select, text, update)

from app import executive_copy_estimate as estimate

MAX_SOURCE_PROBES = 8

metadata = MetaData()
heads = Table("console_inventory_heads", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("source_id", BigInteger, primary_key=True),
    Column("active_generation", String(32)),
    Column("active_token", String(64)),
    Column("building_generation", String(32)),
    Column("requested_token", String(64)),
    Column("complete", Boolean, nullable=False),
    Column("checked_at", DateTime(timezone=True)),
    Column("paused", Boolean, nullable=False, server_default=text("false")),
    Column("rebuild_requested", Boolean, nullable=False, server_default=text("false")),
)
checkpoint = Table("console_inventory_bootstrap", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("object_cursor", BigInteger, nullable=False),
    Column("source_cursor", BigInteger, nullable=False),
    Column("objects_done", Boolean, nullable=False),
    Column("sources_done", Boolean, nullable=False),
)
generations = Table("console_inventory_generations", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("generation", String(32), primary_key=True),
    Column("source_id", BigInteger, nullable=False),
    Column("token", String(64), nullable=False),
    Column("discovery_generation", BigInteger, nullable=False),
    Column("completed_at", String(64), nullable=False),
    Column("state", String(16), nullable=False),
    Column("cursor_id", BigInteger, nullable=False),
    Column("summary_json", Text, nullable=False),
    Index("ix_console_inventory_generation_state", "tenant_id", "state", "source_id"),
)
live = Table("console_inventory_live", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("object_id", BigInteger, primary_key=True),
    Column("source_id", BigInteger, nullable=False),
    Column("payload_json", Text, nullable=False),
    Index("ix_console_inventory_live_source_cursor", "tenant_id", "source_id", "object_id"),
)
members = Table("console_inventory_members", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("generation", String(32), primary_key=True),
    Column("object_id", BigInteger, primary_key=True),
    Column("payload_json", Text, nullable=False),
    Index("ix_console_inventory_members_object", "tenant_id", "object_id", "generation"),
)
CONFIRMED = {"TRANSFERRED", "VERIFIED", "PRESENT_IN_DESTINATION"}


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _upsert(connection, table, rows, keys, values, *, skip_unchanged=False):
    if not rows:
        return
    if connection.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    statement = insert(table).values(rows)
    connection.execute(statement.on_conflict_do_update(index_elements=keys,
        set_={name: getattr(statement.excluded, name) for name in values},
        where=(or_(*(table.c[name].is_distinct_from(statement.excluded[name])
                     for name in values)) if skip_unchanged else None)))


def _key(table, tenant, **keys):
    return and_(table.c.tenant_id == tenant, *(table.c[name] == value for name, value in keys.items()))


def completion(source):
    """No historic complete generation is inferred from partial cached totals."""
    if source.get("status") != "DISCOVERED" or source.get("discovery_completed_at") is None:
        return None
    evidence = [int(source.get("discovery_generation") or 0),
                str(source.get("discovery_requested_at")), str(source["discovery_completed_at"])]
    return hashlib.sha256(_json(evidence).encode()).hexdigest()


def observe_source(connection, tenant, source):
    token = completion(source)
    row = dict(tenant_id=tenant, source_id=source["id"], complete=token is not None, requested_token=token,
               active_generation=None, active_token=None, building_generation=None)
    _upsert(connection, heads, row, ("tenant_id", "source_id"), ("complete", "requested_token"))


def prepare_initial_capture(connection, tenant):
    """An empty ledger needs no second enumeration of its future objects."""
    from app.console_read_models import ledger
    if connection.execute(select(ledger.c.entity_id).where(ledger.c.tenant_id == tenant).limit(1)).first() is None:
        # start_bootstrap is explicit and holds the single-writer lock. All
        # subsequent object bootstrap/change contributions also mirror live.
        _upsert(connection, checkpoint, dict(tenant_id=tenant, object_cursor=0, source_cursor=0,
            objects_done=True, sources_done=False), ("tenant_id",), ("objects_done",))


def bootstrap_live(connection, tenant, limit):
    """Upgrade an existing v20 ledger without re-reading original objects.

    The same outbox consumer mirrors concurrent changes, including IDs below
    this cursor. A migration creates only the empty table, never these jobs.
    """
    from app.console_read_models import ledger, changes, now
    row = connection.execute(select(checkpoint).where(checkpoint.c.tenant_id == tenant)).mappings().first()
    if row is None:
        row = dict(tenant_id=tenant, object_cursor=0, source_cursor=0, objects_done=False, sources_done=False)
        connection.execute(checkpoint.insert().values(**row))
    if not row["sources_done"]:
        from app import console_read_scope
        predicate = console_read_scope.enumeration_predicate(connection, "sources", {"id"})
        page = list(connection.execute(text(f"SELECT * FROM sources WHERE id>:cursor AND ({predicate}) ORDER BY id LIMIT :limit"),
            {"cursor": row["source_cursor"], "limit": limit}).mappings())
        for source in page:
            observe_source(connection, tenant, source)
        connection.execute(update(checkpoint).where(checkpoint.c.tenant_id == tenant).values(
            source_cursor=page[-1]["id"] if page else row["source_cursor"], sources_done=len(page) < limit))
        return {"processed": max(1, len(page)), "ready": False, "touched": {source["id"] for source in page}}
    if not row["objects_done"]:
        page = list(connection.execute(select(ledger.c.entity_id, ledger.c.payload_json).where(
            ledger.c.tenant_id == tenant, ledger.c.entity_type == "objects", ledger.c.entity_id > row["object_cursor"])
            .order_by(ledger.c.entity_id).limit(limit)))
        payloads = {identity: json.loads(raw) for identity, raw in page}
        # v20 ledgers predate hashed revision evidence. Refresh just these
        # identities through the ordinary transactional outbox, in batches;
        # never guess that a later revision matches the old inventory.
        stamp = now()
        missing = [dict(tenant_id=tenant, entity_type="objects", entity_id=identity, bootstrap=False,
            queued_at=stamp, changed_at=stamp, source_id=payload["s"])
            for identity, payload in payloads.items() if payload.get("i") is None]
        _upsert(connection, changes, missing, ("tenant_id", "entity_type", "entity_id"), ("changed_at",))
        changed = sync_objects(connection, tenant, {identity: payload for identity, payload in payloads.items() if payload.get("i")})
        done = len(page) < limit
        connection.execute(update(checkpoint).where(checkpoint.c.tenant_id == tenant).values(
            object_cursor=page[-1][0] if page else row["object_cursor"], objects_done=done))
        return {"processed": max(1, len(page)), "ready": done, "touched": changed}
    return {"processed": 0, "ready": True, "touched": set()}


def _compact(payload):
    return {name: payload.get(name) for name in ("s", "b", "k", "t", "i")}


def _delta(summary, old, new):
    for sign, payload in ((-1, old), (1, new)):
        if payload is None:
            continue
        size = int(payload.get("b") or 0)
        totals = summary.setdefault("totals", {})
        values = _copy_profile_delta(payload, sign)
        for name, value in values.items():
            totals[name] = totals.get(name, 0) + value
            if totals[name] < 0:
                raise RuntimeError("Inventory generation contribution invariant violated")
        if "copy_profile" in summary:
            estimate.add_band(summary["copy_profile"], estimate.band(size), values)
        classes = summary.setdefault("storage_classes", {})
        name = str(payload.get("k") or "UNKNOWN")
        tier = classes.setdefault(name, {"objects": 0, "bytes": 0})
        tier["objects"] += sign
        tier["bytes"] += sign * size
        if tier["objects"] == 0:
            del classes[name]


def _copy_profile_delta(payload, sign):
    size = int(payload.get("b") or 0)
    confirmed = payload.get("t") in CONFIRMED
    return dict(objects=sign, bytes=sign * size, confirmed_objects=sign * int(confirmed),
                confirmed_bytes=sign * size if confirmed else 0)


def backfill_copy_profile(connection, tenant, limit):
    """Read one indexed frozen-member page without changing inventory coverage.

    While backfilling, normal delivery changes compensate the counted prefix
    in the same generation summary. Uncounted members are read at their latest
    confirmed state when their page arrives.
    """
    turn = estimate.profile_turn
    cursor = connection.scalar(select(turn.c.source_id).where(turn.c.tenant_id == tenant))
    candidates = select(generations).join(heads,
        (heads.c.tenant_id == generations.c.tenant_id)
        & (heads.c.active_generation == generations.c.generation)).where(
        generations.c.tenant_id == tenant, generations.c.state == "ACTIVE",
        generations.c.summary_json.not_like('%"copy_profile":%'),
        generations.c.summary_json.not_like('%"copy_profile_invalid":true%')).order_by(
        generations.c.source_id).limit(1)
    candidate = (connection.execute(candidates.where(generations.c.source_id > cursor)).mappings().first()
                 if cursor is not None else None)
    if candidate is None:
        candidate = connection.execute(candidates).mappings().first()
    if not candidate:
        return False
    summary = json.loads(candidate["summary_json"])
    stage = summary.setdefault("copy_profile_backfill", {"cursor": 0, "profile": {}})
    page = connection.execute(select(members.c.object_id, members.c.payload_json).where(
        members.c.tenant_id == tenant, members.c.generation == candidate["generation"],
        members.c.object_id > stage["cursor"]).order_by(members.c.object_id).limit(limit)).all()
    for identity, raw in page:
        payload = json.loads(raw)
        estimate.add_band(stage["profile"], estimate.band(int(payload.get("b") or 0)),
                          _copy_profile_delta(payload, 1))
        stage["cursor"] = identity
    if len(page) < limit:
        if not estimate.valid_profile(summary["totals"], stage["profile"]):
            summary.pop("copy_profile_backfill")
            summary["copy_profile_invalid"] = True
        else:
            summary["copy_profile"] = summary.pop("copy_profile_backfill")["profile"]
    connection.execute(update(generations).where(_key(generations, tenant,
        generation=candidate["generation"])).values(summary_json=_json(summary)))
    _upsert(connection, turn, [dict(tenant_id=tenant, source_id=candidate["source_id"])],
            ("tenant_id",), ("source_id",), skip_unchanged=True)
    return True


def _replace_members(connection, tenant, generation_rows, replacements):
    """Replace a batch, with exact compensation and one write per generation."""
    if not replacements:
        return
    from sqlalchemy import tuple_
    keys = list(replacements)
    previous = {(gen, identity): json.loads(raw) for gen, identity, raw in connection.execute(
        select(members.c.generation, members.c.object_id, members.c.payload_json).where(
            members.c.tenant_id == tenant, tuple_(members.c.generation, members.c.object_id).in_(keys)))}
    summaries = {gen: json.loads(row["summary_json"]) for gen, row in generation_rows.items()}
    rows, removed = [], []
    for (gen, identity), payload in replacements.items():
        summary = summaries[gen]
        prior = previous.get((gen, identity))
        _delta(summary, prior, payload)
        stage = summary.get("copy_profile_backfill")
        if stage and identity <= stage["cursor"]:
            for sign, value in ((-1, prior), (1, payload)):
                if value is not None:
                    estimate.add_band(stage["profile"], estimate.band(int(value.get("b") or 0)),
                                      _copy_profile_delta(value, sign))
        if payload is None:
            removed.append((gen, identity))
        else:
            rows.append(dict(tenant_id=tenant, generation=gen, object_id=identity, payload_json=_json(payload)))
    _upsert(connection, members, rows, ("tenant_id", "generation", "object_id"), ("payload_json",))
    if removed:
        connection.execute(delete(members).where(members.c.tenant_id == tenant,
            tuple_(members.c.generation, members.c.object_id).in_(removed)))
    for gen, summary in summaries.items():
        connection.execute(update(generations).where(_key(generations, tenant, generation=gen)).values(summary_json=_json(summary)))


def sync_objects(connection, tenant, payloads):
    """Mirror current membership and update matching frozen delivery evidence.

    A deleted/replaced object does not erase previously recorded evidence for
    the last complete inventory. A different fingerprint never confirms it.
    Explicit state invalidation of the SAME identity does remove its coverage.
    """
    if not payloads:
        return set()
    identities = list(payloads)
    live_rows, removed = [], []
    for identity, payload in payloads.items():
        if payload and payload.get("c"):
            live_rows.append(dict(tenant_id=tenant, object_id=identity, source_id=payload["s"],
                                  payload_json=_json(_compact(payload))))
        else:
            removed.append(identity)
    _upsert(connection, live, live_rows, ("tenant_id", "object_id"),
            ("source_id", "payload_json"), skip_unchanged=True)
    if removed:
        connection.execute(delete(live).where(live.c.tenant_id == tenant, live.c.object_id.in_(removed)))
    # The object index bounds lookup even when a source contains millions of members.
    old = list(connection.execute(select(members.c.generation, members.c.object_id, members.c.payload_json).where(
        members.c.tenant_id == tenant, members.c.object_id.in_(identities))))
    source_ids = {payload["s"] for payload in payloads.values() if payload}
    gen_ids = {gen for gen, _, _ in old}
    generation_rows = {row["generation"]: row for row in connection.execute(select(generations).where(
        generations.c.tenant_id == tenant,
        or_(generations.c.generation.in_(gen_ids), generations.c.source_id.in_(source_ids)),
        generations.c.state.in_(("ACTIVE", "BUILDING")))).mappings()}
    replacements = {}
    for gen, identity, raw in old:
        row, payload = generation_rows.get(gen), payloads[identity]
        if not row:
            continue
        previous = json.loads(raw)
        if row["state"] == "BUILDING":
            replacements[(gen, identity)] = (_compact(payload) if payload and payload.get("c")
                and payload["s"] == row["source_id"] else None)
        elif payload and payload["s"] == row["source_id"] and payload.get("i") == previous.get("i"):
            replacements[(gen, identity)] = {**previous, "t": payload["t"]}
    for gen, row in generation_rows.items():
        if row["state"] == "BUILDING":
            for identity, payload in payloads.items():
                if payload and payload.get("c") and payload["s"] == row["source_id"]:
                    replacements[(gen, identity)] = _compact(payload)
    changed = {generation_rows[gen]["source_id"] for gen, _ in replacements}
    used = {gen for gen, _ in replacements}
    _replace_members(connection, tenant, {gen: generation_rows[gen] for gen in used}, replacements)
    return changed


def _retire(connection, tenant, generation):
    if generation:
        connection.execute(update(generations).where(_key(generations, tenant, generation=generation)).values(state="RETIRED"))


def _pending(connection, tenant, source_id):
    from app import console_capture_namespace
    return console_capture_namespace.pending(connection, tenant, source_id=source_id, unknown_objects=True)


def _copy_page_postgres(connection, tenant, source_id, gen, row, limit):
    """Copy/fold one indexed page inside PostgreSQL, not one Python packet/row.

    Existing BUILDING members may already contain differential updates ahead
    of the cursor. Compensate those exact members in the SAME statement; never
    assume the page is new or rebuild/aggregate the whole source. The only
    returned payload is one aggregate per storage class (bounded by limit).
    """
    bucket = estimate.band_sql("coalesce((p->>'b')::bigint,0)")
    stats = list(connection.execute(text(f"""
        WITH page AS MATERIALIZED (
            SELECT object_id,payload_json FROM console_inventory_live
            WHERE tenant_id=:tenant AND source_id=:source AND object_id>:cursor
            ORDER BY object_id LIMIT :limit
        ), previous AS MATERIALIZED (
            SELECT prior.payload_json FROM page p CROSS JOIN LATERAL (
                SELECT m.payload_json FROM console_inventory_members m
                WHERE m.tenant_id=:tenant AND m.generation=:gen AND m.object_id=p.object_id
                LIMIT 1
            ) prior
        ), written AS (
            INSERT INTO console_inventory_members (tenant_id,generation,object_id,payload_json)
            SELECT :tenant,:gen,object_id,payload_json FROM page
            ON CONFLICT (tenant_id,generation,object_id) DO UPDATE SET payload_json=excluded.payload_json
            RETURNING object_id
        ), deltas AS (
            SELECT -1 AS sign,payload_json::jsonb AS p FROM previous
            UNION ALL SELECT 1,payload_json::jsonb FROM page
        )
        SELECT coalesce(nullif(p->>'k',''),'UNKNOWN') AS tier, {bucket} AS bucket,
            sum(sign) AS objects,sum(sign*coalesce((p->>'b')::bigint,0)) AS bytes,
            sum(CASE WHEN p->>'t' IN ('TRANSFERRED','VERIFIED','PRESENT_IN_DESTINATION') THEN sign ELSE 0 END) AS confirmed_objects,
            sum(CASE WHEN p->>'t' IN ('TRANSFERRED','VERIFIED','PRESENT_IN_DESTINATION') THEN sign*coalesce((p->>'b')::bigint,0) ELSE 0 END) AS confirmed_bytes,
            (SELECT count(*) FROM written) AS page_count,
            (SELECT max(object_id) FROM written) AS last_id
        FROM deltas GROUP BY 1,2 ORDER BY 1,2
        """), dict(tenant=tenant, source=source_id, gen=gen, cursor=row['cursor_id'], limit=limit)).mappings())
    summary = json.loads(row['summary_json'])
    for delta in stats:
        for name in ('objects', 'bytes', 'confirmed_objects', 'confirmed_bytes'):
            summary['totals'][name] += int(delta[name])
        if 'copy_profile' in summary:
            estimate.add_band(summary['copy_profile'], delta['bucket'], delta)
        classes = summary['storage_classes']
        tier = classes.setdefault(delta['tier'], dict(objects=0, bytes=0))
        for name in ('objects', 'bytes'):
            tier[name] += int(delta[name])
        if not tier['objects'] and not tier['bytes']:
            del classes[delta['tier']]
    if any(value < 0 for value in summary['totals'].values()):
        raise RuntimeError('Inventory generation contribution invariant violated')
    count = int(stats[0]['page_count']) if stats else 0
    if count:
        connection.execute(update(generations).where(_key(generations, tenant, generation=gen)).values(
            summary_json=_json(summary), cursor_id=stats[0]['last_id']))
    return count


def advance(connection, tenant, limit, *, source_id=None, covered_bootstrap=False):
    """One source and at most ``limit`` indexed members per admitted unit.

    Proven executive bootstrap coverage permits a private copy while later
    captured inputs await acknowledgement, never activation. Source metadata
    is share-locked on PostgreSQL so a new discovery cannot cross the
    publication boundary in the same transaction. Delivery deltas remain live.
    """
    if limit <= 0:
        return {"processed": 0, "touched": set()}
    query = select(heads).where(heads.c.tenant_id == tenant, heads.c.paused.is_(False),
        or_(heads.c.building_generation.is_not(None), and_(heads.c.complete.is_(True),
            or_(heads.c.rebuild_requested.is_(True), heads.c.active_token.is_(None), heads.c.active_token != heads.c.requested_token))))
    if source_id is not None:
        query = query.where(heads.c.source_id == source_id)
    candidates = list(connection.execute(query.order_by(heads.c.checked_at.asc().nulls_first(), heads.c.source_id)
        .limit(MAX_SOURCE_PROBES)).mappings())
    for head in candidates:
        source_id = head['source_id']
        connection.execute(update(heads).where(_key(heads, tenant, source_id=source_id)).values(
            checked_at=datetime.now(timezone.utc)))
        suffix = " FOR SHARE SKIP LOCKED" if connection.dialect.name == "postgresql" else ""
        source = connection.execute(text("SELECT * FROM sources WHERE id=:id" + suffix), {"id": source_id}).mappings().first()
        if source is not None:
            break
        # SKIP LOCKED also returns no row. Check existence with ordinary MVCC
        # before retiring anything; never erase a busy source's generations.
        if connection.scalar(text('SELECT id FROM sources WHERE id=:id'), {'id': source_id}) is None:
            break
    else:
        return {"processed": 0, "touched": set()}
    token = completion(source) if source else None
    building = (connection.execute(select(generations).where(
        _key(generations, tenant, generation=head["building_generation"]))).mappings().one()
        if head["building_generation"] else None)
    if not token or (building and token != building["token"]):
        _retire(connection, tenant, head["building_generation"])
        connection.execute(update(heads).where(_key(heads, tenant, source_id=source_id)).values(building_generation=None))
        if source:
            observe_source(connection, tenant, source)
        else:
            _retire(connection, tenant, head["active_generation"])
            connection.execute(delete(heads).where(_key(heads, tenant, source_id=source_id)))
        return {"processed": 1, "touched": {source_id}}
    if covered_bootstrap:
        from app import console_read_models as rm, console_executive_readiness as readiness
        current = rm.state(connection)
        blocked = not readiness.covered(connection, current, source)
    else:
        blocked = _pending(connection, tenant, source_id)
    if blocked:
        return {"processed": 0, "touched": set()}
    gen = head["building_generation"]
    if not gen:
        gen = uuid.uuid4().hex
        row = dict(tenant_id=tenant, generation=gen, source_id=source_id, token=token,
                   discovery_generation=int(source.get("discovery_generation") or 0),
                   completed_at=str(source["discovery_completed_at"]), state="BUILDING", cursor_id=0,
                   summary_json=_json({"totals": {"objects": 0, "bytes": 0, "confirmed_objects": 0, "confirmed_bytes": 0},
                                       "storage_classes": {}, "copy_profile": {}}))
        connection.execute(generations.insert().values(**row))
        connection.execute(update(heads).where(_key(heads, tenant, source_id=source_id)).values(
            building_generation=gen, requested_token=token, complete=True))
    else:
        row = building
    if connection.dialect.name == 'postgresql':
        count = _copy_page_postgres(connection, tenant, source_id, gen, row, limit)
    else:
        page = list(connection.execute(select(live.c.object_id, live.c.payload_json).where(
            live.c.tenant_id == tenant, live.c.source_id == source_id, live.c.object_id > row["cursor_id"])
            .order_by(live.c.object_id).limit(limit)))
        _replace_members(connection, tenant, {gen: row}, {(gen, identity): json.loads(raw) for identity, raw in page})
        if page:
            connection.execute(update(generations).where(_key(generations, tenant, generation=gen)).values(cursor_id=page[-1][0]))
        count = len(page)
    # A BUILDING generation is private and sync_objects compensates late
    # changes on either side of its cursor. Captured work must not starve its
    # bounded copy, but MUST still fence activation of the complete inventory.
    waiting = bool(covered_bootstrap and count < limit
        and readiness.pending(connection, current, source_id))
    if count < limit and not waiting:
        # Pointer and all source/project publication occur in this transaction.
        _retire(connection, tenant, head["active_generation"])
        connection.execute(update(generations).where(_key(generations, tenant, generation=gen)).values(state="ACTIVE"))
        connection.execute(update(heads).where(_key(heads, tenant, source_id=source_id)).values(
            active_generation=gen, active_token=token, building_generation=None, rebuild_requested=False))
    if waiting and not count:
        return {"processed": 0, "copied_objects": 0, "touched": set(),
                "publication_wait": "CAPTURE_PENDING"}
    return {"processed": max(1, count), "copied_objects": count, "touched": {source_id}}


def collect(connection, tenant, limit):
    """No cascades or inventory-size DELETE in a consolidation transaction."""
    from app import console_generation_rebuild as rebuild
    row = connection.execute(select(generations.c.generation).where(generations.c.tenant_id == tenant,
        generations.c.state == "RETIRED", rebuild.collectible(connection, tenant, generations.c.generation))
        .order_by(generations.c.generation).limit(1)).scalar_one_or_none()
    if row is None:
        return 0
    ids = list(connection.execute(select(members.c.object_id).where(
        _key(members, tenant, generation=row)).order_by(members.c.object_id).limit(limit)).scalars())
    if ids:
        connection.execute(delete(members).where(_key(members, tenant, generation=row), members.c.object_id.in_(ids)))
    if len(ids) < limit:
        connection.execute(delete(generations).where(_key(generations, tenant, generation=row)))
    return max(1, len(ids))


def published(connection, tenant, source_id):
    row = connection.execute(select(generations, heads.c.paused, heads.c.building_generation, heads.c.rebuild_requested).join(heads, and_(heads.c.tenant_id == generations.c.tenant_id,
        heads.c.active_generation == generations.c.generation)).where(
            heads.c.tenant_id == tenant, heads.c.source_id == source_id)).mappings().first()
    if not row:
        return {"inventory_observed": False, "inventory_complete": False, "inventory_status": "UNKNOWN",
                "inventory_generation": None, "totals": {}, "storage_classes": {}}
    summary = json.loads(row["summary_json"])
    summary.pop("copy_profile", None)
    summary.pop("copy_profile_backfill", None)
    summary.pop("copy_profile_invalid", None)
    return {**summary, "inventory_observed": True, "inventory_complete": True,
            "inventory_status": "COMPLETE", "inventory_generation": row["generation"],
            "completion_token": row["token"],
            "consolidation_paused": row["paused"],
            "rebuilding": bool(row["building_generation"] or row["rebuild_requested"]),
            "discovery_generation": row["discovery_generation"], "completed_at": row["completed_at"]}


def remove_source(connection, tenant, source_id):
    row = connection.execute(select(heads).where(_key(heads, tenant, source_id=source_id))).mappings().first()
    if row:
        _retire(connection, tenant, row["active_generation"])
        _retire(connection, tenant, row["building_generation"])
        connection.execute(delete(heads).where(_key(heads, tenant, source_id=source_id)))


def pending(connection, tenant):
    row = connection.execute(select(checkpoint).where(checkpoint.c.tenant_id == tenant)).mappings().first()
    if not row or not row["objects_done"] or not row["sources_done"]:
        return True
    work = connection.execute(select(heads.c.source_id).where(heads.c.tenant_id == tenant, heads.c.paused.is_(False),
        or_(heads.c.building_generation.is_not(None), and_(heads.c.complete.is_(True),
            or_(heads.c.rebuild_requested.is_(True), heads.c.active_token.is_(None), heads.c.active_token != heads.c.requested_token))))
        .limit(1)).first() is not None
    from app import console_generation_rebuild as rebuild
    return work or connection.execute(select(generations.c.generation).where(
        generations.c.tenant_id == tenant, generations.c.state == "RETIRED",
        rebuild.collectible(connection, tenant, generations.c.generation)).limit(1)).first() is not None


def configure_rebuild(engine, source_id, *, cancel=False):
    """Administrative request only; never copies or counts inventory rows.

    Cancellation pauses this source's generation builder, not its transfers or
    capture. Re-requesting resumes it with a new candidate; active generation
    and its matching delivery updates remain available throughout.
    """
    from app.console_read_models import state, _lock, enqueue, ProjectionUnavailable, scopes, projection_transaction
    from app import console_generation_rebuild as rebuild, console_generation_context as context
    context.require_active()
    with projection_transaction(engine) as connection:
        if not _lock(connection):
            raise ProjectionUnavailable("Consolidação ocupada; tente novamente.")
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL lock_timeout='500ms'"))
            connection.execute(text("SET LOCAL statement_timeout='3s'"))
        current = state(connection)
        rebuild.require_idle(connection)
        if not scopes.source_allowed(connection, source_id):
            raise ProjectionUnavailable("Source fora da cobertura do piloto; reconstrução não iniciada.")
        if not current["capture_enabled"] or not current["baseline_complete"]:
            raise ProjectionUnavailable("Reconstrução exige captura ativa e baseline concluído.")
        suffix = " FOR SHARE" if connection.dialect.name == "postgresql" else ""
        source = connection.execute(text("SELECT * FROM sources WHERE id=:id" + suffix), {"id": source_id}).mappings().first()
        if not source:
            raise ProjectionUnavailable("Source não encontrada.")
        if not cancel and not completion(source):
            raise ProjectionUnavailable("Reconstrução exige inventário completo; o parcial não será publicado.")
        observe_source(connection, current["tenant_id"], source)
        condition = _key(heads, current["tenant_id"], source_id=source_id)
        head = connection.execute(select(heads).where(condition)).mappings().one()
        if cancel:
            _retire(connection, current["tenant_id"], head["building_generation"])
            connection.execute(update(heads).where(condition).values(
                building_generation=None, paused=True, rebuild_requested=False))
        else:
            connection.execute(update(heads).where(condition).values(paused=False, rebuild_requested=True))
        enqueue(connection, current, "sources", source_id)
        return {"source_id": source_id, "paused": cancel, "rebuild_requested": not cancel,
                "active_generation": head["active_generation"], "inventory_scanned": False}
