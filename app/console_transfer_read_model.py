"""Full queue serializer inputs from cells, indexed identities and bounded PKs.

The public queue DTO stays owned by main.transfer_queue. This module is a
console-only adapter: no provider calls, leases, priorities or domain writes.
"""

from collections import defaultdict
from datetime import timedelta
from types import SimpleNamespace

from sqlalchemy import select

from app import console_queue_index as queue, console_read_facts as facts

DETAIL_LIMIT = 512
EVENT_LIMIT = 1000
TRANSFER_KINDS = {"SUBMIT_BATCH_RESTORE", "POLL_RESTORE", "TRANSFER_CONTINUOUS"}
WAVE_EVENT_STATES = {
    "WAVE_CREATED": "RESTORE SCHEDULED", "DYNAMIC_RESTORE_RELEASED": "RESTORE SCHEDULED",
    "BATCH_RESTORE_SUBMITTED": "RESTORE REQUESTED", "RESTORE_REQUEST_ACCEPTED": "RESTORE ACCEPTED",
    "PERMISSION_PREFLIGHT_RESTORE_VALIDATED": "RESTORE PERMISSION VALIDATED",
    "RESTORE_OBJECTS_RELEASED": "RESTORE + TRANSFER", "RESTORE_AVAILABLE": "RESTORE COMPLETED",
    "CONTINUOUS_WAVE_COMPLETED": "COMPLETED", "RESTORE_REQUEST_FAILED": "RESTORE REQUEST FAILED", "WAVE_PAUSED": "PAUSED",
}


class LaneTiers:
    """Build the five cards from the same snapshot as their headline totals."""
    def __init__(self):
        self.cards = defaultdict(dict)

    def add(self, card, tier, count, size):
        if not count:
            return
        totals = self.cards[card].setdefault(tier or "UNKNOWN", {"objects": 0, "bytes": 0})
        totals["objects"] += count
        totals["bytes"] += size

    def waiting(self, state, tier, count, size):
        if state in queue.WAITING:
            self.add("available" if state in {"READY", "AVAILABLE"} else "retry", tier, count, size)

    def lease(self, state, tier, count, size, active_size):
        self.add("leased", tier, count, size)
        if state == "TRANSFERRING":
            self.add("active", tier, count, active_size)
        elif state not in {"TRANSFERRED", "VERIFIED"}:
            self.add("reserved", tier, count, size)

    def complete(self, lane):
        # Never display a partial breakdown during replay or reconciliation.
        return {card: dict(sorted(tiers.items())) for card, tiers in self.cards.items()
                if sum(t["objects"] for t in tiers.values()) == lane[card + "_items"]
                and sum(t["bytes"] for t in tiers.values()) == lane[card + "_bytes"]}


def ledger_rows(view, kind, identities):
    import json
    from app.console_read_models import ledger
    identities = list(set(identities))
    if len(identities) > DETAIL_LIMIT:
        from app.console_read_models import ProjectionUnavailable
        raise ProjectionUnavailable("Detalhes de execução excedem o limite seguro da projeção.")
    if not identities:
        return {}
    return {identity: json.loads(raw) for identity, raw in view.connection.execute(select(
        ledger.c.entity_id, ledger.c.payload_json).where(ledger.c.tenant_id == view.tenant,
            ledger.c.entity_type == kind, ledger.c.entity_id.in_(identities)))}


def objects(view, identities):
    identities = list(set(identities))
    key = ("queue-object-details", tuple(sorted(identities)))
    if key in view.cache:
        return view.cache[key]
    payloads = ledger_rows(view, "objects", identities)
    rows = view.point_details("objects", identities, ("id", "object_key"))
    result = {}
    for row in rows:
        payload = payloads.get(row["id"])
        if payload is None:
            from app.console_read_models import ProjectionUnavailable
            raise ProjectionUnavailable("Progresso do objeto ainda em consolidação.")
        result[row["id"]] = SimpleNamespace(**row, state=payload["t"], source_id=payload["s"],
            transfer_started_at=facts.timestamp(payload.get("fact_started_at")),
            wave_id=payload.get("w"), size_bytes=int(payload.get("b") or 0), storage_class=payload.get("k"),
            transfer_progress_bytes=int(payload.get("p") or 0), transfer_rate_mbps=float(payload.get("v") or 0),
            transfer_elapsed_seconds=float(payload.get("e") or 0), transfer_progress_at=facts.timestamp(payload.get("last_progress_at")))
    view.cache[key] = result
    return result


def items(view, identities, *, decision=False):
    identities = list(set(identities))
    payloads = ledger_rows(view, "transfer_queue_items", identities)
    columns = ("id", "decision_reason", "priority_details_json", "predicted_transfer_seconds") if decision else ("id",)
    rows = view.point_details("transfer_queue_items", identities, columns)
    result = {}
    for row in rows:
        payload = payloads.get(row["id"])
        if payload is None:
            from app.console_read_models import ProjectionUnavailable
            raise ProjectionUnavailable("Posição da fila ainda em consolidação.")
        result[row["id"]] = SimpleNamespace(**row, source_id=payload["s"], wave_id=payload["w"],
            object_id=payload.get("object_id"), state=payload["t"], size_bytes=int(payload.get("b") or 0),
            priority_score=int(payload.get("priority_score") or 0), priority_band=payload.get("priority_band") or "NORMAL",
            restore_expires_at=facts.timestamp(payload.get("fact_expires_at")),
            available_at=facts.timestamp(payload.get("available_at")),
            last_dispatched_at=facts.timestamp(payload.get("last_dispatched_at")),
            lease_expires_at=facts.timestamp(payload.get("lease_expires_at")))
    return result


class Inputs:
    def __init__(self, view, project_id):
        from app import main
        self.view = view
        self.tiers = LaneTiers()
        query = select(main.Source)
        if project_id is not None:
            query = query.where(main.Source.migration_project_id == project_id)
        self.sources = {source.id: source for source in view.session.scalars(query)}
        if any(values.get("owner_mismatches") for identity in self.sources
               for name, values in view.groups("source", identity).items() if name.startswith("queue:")):
            from app.console_read_models import ProjectionUnavailable
            raise ProjectionUnavailable("Ownership da fila inconsistente com a source da wave; validar o estado operacional.")
        self.waves = {wave.id: wave for wave in view.session.scalars(select(main.Wave).where(
            main.Wave.source_id.in_(self.sources)))}
        self.visible_waves = {wave.id: wave for wave in self.waves.values()
            if wave.status != "PAUSED" and self.sources[wave.source_id].archived_at is None}

    def task_inputs(self):
        from app import main
        if hasattr(self, "_tasks_result"):
            return self._tasks_result
        ids, polling_count = [], 0
        for wave in self.visible_waves.values():
            if wave.status == "COMPLETED":
                continue
            for dimension, values in self.view.groups("wave", wave.id).items():
                if dimension in {"meta:tasks:"+state+":"+kind for state in ("READY", "RUNNING")
                                 for kind in ("POLL_RESTORE", "SUBMIT_BATCH_RESTORE")}:
                    polling_count += values.get("objects", 0)
            for kind in ("queue_tasks_running_transfer", "queue_tasks_running", "queue_tasks_ready"):
                identity = self.view.connection.execute(select(facts.facts.c.entity_id).where(
                    facts.facts.c.tenant_id == self.view.tenant, facts.facts.c.entity_type == kind,
                    facts.facts.c.wave_id == wave.id, facts.facts.c.requested_at.is_not(None))
                    .order_by(facts.facts.c.requested_at, facts.facts.c.entity_id).limit(1)).scalar_one_or_none()
                if identity is not None:
                    ids.append(identity)
                    break
        tasks = list(self.view.session.scalars(select(main.Task).where(main.Task.id.in_(ids))
            .order_by(main.Task.available_at, main.Task.id))) if ids else []
        self._tasks_result = (tasks, int(polling_count))
        return self._tasks_result

    def lane_rows(self):
        result = []
        for wave in self.visible_waves.values():
            for dimension, values in self.view.groups("wave", wave.id).items():
                if dimension.startswith("lane-tier:"):
                    _, state, tier = dimension.split(":", 2)
                    self.tiers.waiting(state, tier, values["objects"], values.get("bytes", 0))
                if dimension.startswith("queue:") and dimension[6:] in queue.ACTIVE and values.get("objects"):
                    state = dimension[6:]
                    result.append((wave.id, state, values["objects"], values.get("bytes", 0),
                        queue.boundary(self.view.connection, self.view.tenant, "wave", wave.id, "available_at", [state]),
                        queue.boundary(self.view.connection, self.view.tenant, "wave", wave.id, "expires_at", [state])))
        return result

    def object_totals(self, wave_ids):
        result = {}
        for identity in wave_ids:
            values = self.view.totals("wave", identity, all_revisions=True)
            result[identity] = dict(total_files=values["objects"], total_bytes=values["bytes"],
                restored_files=values["restored_objects"], restored_bytes=values["restored_bytes"],
                transferred_files=values["transferred_objects"], transferred_bytes=values["transferred_bytes"],
                failed_files=values['failed_objects'], failed_bytes=values['failed_bytes'],
                elapsed_seconds=int(values["elapsed_seconds"]), transfer_started_at=facts.edge(
                    self.view.connection, self.view.tenant, "transferring_objects", "wave", identity, "started_at"))
        return result

    def in_flight(self, wave_ids):
        from app import main
        ids_by_wave = {}
        for identity in wave_ids:
            # Match the serializer's slot count. Remaining active work is
            # represented by cells and the independent lane worker list.
            ids_by_wave[identity] = list(self.view.connection.execute(select(facts.facts.c.entity_id).where(
                facts.facts.c.tenant_id == self.view.tenant, facts.facts.c.entity_type == "transferring_objects",
                facts.facts.c.wave_id == identity).order_by(facts.facts.c.entity_id).limit(main.RAIJU_MIN_WORKERS)).scalars())
        details = objects(self.view, [identity for ids in ids_by_wave.values() for identity in ids])
        return {wave: [details[identity] for identity in ids if identity in details] for wave, ids in ids_by_wave.items()}

    def events(self, wave_ids):
        from app import main
        from app.console_read_models import ProjectionUnavailable
        result = {}
        for identity in wave_ids:
            ids = list(self.view.connection.execute(select(facts.facts.c.entity_id).where(
                facts.facts.c.tenant_id == self.view.tenant, facts.facts.c.entity_type == "wave_state_events",
                facts.facts.c.wave_id == identity).order_by(facts.facts.c.observed_at, facts.facts.c.entity_id)
                .limit(EVENT_LIMIT+1)).scalars())
            if len(ids) > EVENT_LIMIT:
                raise ProjectionUnavailable("Histórico de estados aguarda preparação do detalhe paginado.")
            result[identity] = list(self.view.session.scalars(select(main.Event).where(main.Event.id.in_(ids))
                .order_by(main.Event.created_at, main.Event.id))) if ids else []
        return result

    def priority_rows(self):
        result = defaultdict(int)
        for identity in self.sources:
            for dimension, values in self.view.groups("source", identity).items():
                if dimension.startswith("priority:"):
                    result[dimension[9:]] += int(values.get("objects", 0))
        return list(result.items())

    def queue_count(self, scope, identity, state, name="objects"):
        return int(self.view.groups(scope, identity).get("queue:"+state, {}).get(name, 0))

    def handoffs(self):
        return sum(self.queue_count("source", identity, "LEASED", "handoff") for identity in self.sources)

    def lease_rows(self):
        from app.console_read_models import ProjectionUnavailable
        rows = list(self.view.connection.execute(select(queue.positions).where(
            queue.positions.c.tenant_id == self.view.tenant, queue.positions.c.state == "LEASED",
            queue.positions.c.source_id.in_(self.sources)).order_by(queue.positions.c.entity_id)
            .limit(DETAIL_LIMIT+1)).mappings())
        if len(rows) > DETAIL_LIMIT:
            raise ProjectionUnavailable("Leases excedem o limite seguro de detalhes da projeção.")
        queue_details = items(self.view, [row["entity_id"] for row in rows])
        object_details = objects(self.view, [row["object_id"] for row in rows])
        result, reconciled, reconciled_bytes = [], 0, 0
        for row in rows:
            item, obj = queue_details.get(row["entity_id"]), object_details.get(row["object_id"])
            if item is None or obj is None:
                continue  # Deleted identities have no legacy inner-join row.
            if obj.state in {"TRANSFERRED", "VERIFIED"}:
                reconciled += 1
                reconciled_bytes += row["size_bytes"]
            wave, source = self.visible_waves.get(row["wave_id"]), self.sources[row["source_id"]]
            if wave is not None:
                self.tiers.lease(obj.state, obj.storage_class, 1, row["size_bytes"], obj.size_bytes or row["size_bytes"])
            if obj.state == "TRANSFERRING" and wave is not None:
                result.append((item, obj, wave, source))
        floor = facts.timestamp("0001-01-01T00:00:00+00:00")
        result.sort(key=lambda row: (row[3].id, row[0].last_dispatched_at or floor, row[0].id))
        return result, reconciled, reconciled_bytes

    def next_item(self):
        candidates = [row for wave in self.visible_waves for row in [queue.candidate(
            self.view.connection, self.view.tenant, wave)] if row is not None]
        if not candidates:
            return None
        floor = facts.timestamp("0001-01-01T00:00:00+00:00")
        row = min(candidates, key=lambda row: (-row["priority_score"], row["expires_unknown"],
            facts.timestamp(row["expires_at"]) or floor, facts.timestamp(row["available_at"]) or floor, row["entity_id"]))
        return items(self.view, [row["entity_id"]], decision=True).get(row["entity_id"])

    def oldest_available(self):
        values = [value for identity in self.sources for value in [queue.boundary(self.view.connection,
            self.view.tenant, "source", identity, "available_at", queue.WAITING)] if value is not None]
        return min(values) if values else None

    def recent_batches(self):
        from app import main
        ids = []
        for source in self.sources.values():
            if source.archived_at is not None:
                continue
            ids.extend(self.view.connection.execute(select(facts.facts.c.entity_id).where(
                facts.facts.c.tenant_id == self.view.tenant,
                facts.facts.c.entity_type == "transfer_dispatch_batches", facts.facts.c.source_id == source.id,
                facts.facts.c.observed_at.is_not(None))
                .order_by(facts.facts.c.observed_at.desc(), facts.facts.c.entity_id.desc()).limit(8)).scalars())
        return list(self.view.session.scalars(select(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id.in_(ids))
            .order_by(main.TransferDispatchBatch.started_at.desc()).limit(8))) if ids else []

    def rate_samples(self, source_id, now):
        from app import main
        ids = list(self.view.connection.execute(select(facts.facts.c.entity_id).where(
            facts.facts.c.tenant_id == self.view.tenant, facts.facts.c.entity_type == "positive_lane_measurements",
            facts.facts.c.source_id == source_id, facts.facts.c.observed_at >= now-timedelta(hours=6))
            .order_by(facts.facts.c.observed_at.desc(), facts.facts.c.entity_id.desc()).limit(1080)).scalars())
        return list(self.view.session.scalars(select(main.TransferLaneMeasurement.aggregate_mbps).where(
            main.TransferLaneMeasurement.id.in_(ids)).order_by(main.TransferLaneMeasurement.observed_at.desc()))) if ids else []
