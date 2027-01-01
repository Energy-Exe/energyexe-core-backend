"""Predictive Signals (EPR-241): every per-turbine condition record of an asset, and what each person has seen.

The signals are the pipeline's condition records (``scada.opportunity_record``, record_kind 'condition'), read with
schema-qualified raw SQL like the rest of the register. Each record is joined to the register row built from the
same finding, which carries the revenue range and the id the evidence text is read by.

The seen record is app-authored (``scada_signal_seen``, a public table written through the ORM): one row per
person, asset and record key, with the status the signal had when the person last looked. The server stores and
returns the pipeline's status word as it is; which statuses read as the same word on the page is the client's
business, so "changed" is decided there.
"""

import re
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional

import structlog
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.scada_signal_seen import VISIT_MARKER, ScadaSignalSeen

logger = structlog.get_logger(__name__)

_SIGNALS_SQL = """
    SELECT x.record_key, x.trigger, x.name, x.cls, x.status, x.resolved, x.issue, x.scope_id,
           x.action_scope AS turbine,
           CAST(x.payload_json AS jsonb) ->> 'component' AS component,
           CAST(x.payload_json AS jsonb) #>> '{source,label_text}' AS component_text,
           r.id AS register_id, r.cond_mean_lo AS range_lo, r.cond_mean_hi AS range_hi,
           fa.status AS lifecycle_status
    FROM scada.opportunity_record x
    LEFT JOIN scada.opportunity_register r
      ON r.farm = x.farm AND r.asset_code = x.asset_code AND COALESCE(r.trigger, '') = x.action_trigger
      AND r.scope = x.action_scope AND r.cls = x.action_cls
      AND r.item = CAST(x.payload_json AS jsonb) #>> '{provenance,register_item}'
    LEFT JOIN scada_finding_action fa
      ON fa.farm = x.farm AND fa.asset_code = x.asset_code AND fa.trigger = x.action_trigger
      AND fa.scope = x.action_scope AND fa.cls = x.action_cls
    WHERE x.farm = :farm AND x.asset_code = :asset AND x.record_kind = 'condition'
    ORDER BY x.record_key, r.id
"""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def turbine_order(turbine: str) -> tuple[str, int, str]:
    """Sort key that reads T2 before T10: the letters, then the number, then the whole id."""
    m = re.match(r"^(\D*)(\d+)", turbine)
    return (m.group(1), int(m.group(2)), turbine) if m else (turbine, -1, turbine)


def signal_code(scope_id: Optional[str]) -> Optional[str]:
    """The check a condition record came from: its scope id is ``<turbine>|<check>[:<what it is about>]``."""
    if not scope_id or "|" not in scope_id:
        return None
    return scope_id.split("|", 1)[1] or None


def shape_signals(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One item per record key, in key order. A record whose key matches two register rows (it should not) keeps
    the first, so a signal is never listed twice."""
    out: List[Dict[str, Any]] = []
    taken: set[str] = set()
    for row in rows:
        key = row["record_key"]
        if key in taken:
            continue
        taken.add(key)
        item = {k: v for k, v in row.items() if k != "scope_id"}
        item["code"] = signal_code(row.get("scope_id"))
        item["resolved"] = bool(row.get("resolved"))
        out.append(item)
    return out


def with_seen(
    items: List[Dict[str, Any]], seen: Dict[str, Optional[str]]
) -> tuple[List[Dict[str, Any]], bool]:
    """Give each signal the caller's seen state; the flag is True on a first visit (no seen record at all).

    On a first visit every signal reads as seen at its present status: the page records what is there instead
    of calling all of it new."""
    first_visit = not seen
    for item in items:
        key = item["record_key"]
        if first_visit:
            item["seen"], item["seen_status"] = True, item.get("status")
        else:
            item["seen"], item["seen_status"] = key in seen, seen.get(key)
    return items, first_visit


class ScadaSignalService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def records(self, farm: str, asset: str) -> List[Dict[str, Any]]:
        rows = await self.db.execute(text(_SIGNALS_SQL), {"farm": farm, "asset": asset})
        return shape_signals(dict(r._mapping) for r in rows.fetchall())

    async def run(self, farm: str, asset: str) -> Dict[str, Any]:
        row = (
            await self.db.execute(
                text(
                    "SELECT currency, run_id, window_start_year, window_end_year "
                    "FROM scada.opportunity_run WHERE farm = :farm AND asset_code = :asset"
                ),
                {"farm": farm, "asset": asset},
            )
        ).fetchone()
        return dict(row._mapping) if row else {}

    async def turbines(self, farm: str, asset: str) -> List[str]:
        """Every turbine the asset's run assessed: the turbines named by its per-turbine findings and condition
        records together. The page needs it to say how many turbines carry nothing; the farm list cannot give it
        (it counts a farm, not an asset, and holds no turbines at all for a farm without chart tables).
        """
        rows = await self.db.execute(
            text(
                "SELECT DISTINCT split_part(scope_id, '|', 1) AS turbine FROM scada.opportunity_record "
                "WHERE farm = :farm AND asset_code = :asset AND record_kind IN ('finding', 'condition') "
                "AND scope_kind IN ('TURB', 'TURB_YR')"
            ),
            {"farm": farm, "asset": asset},
        )
        return sorted((r.turbine for r in rows.fetchall() if r.turbine), key=turbine_order)

    async def statuses(self, farm: str, asset: str) -> Dict[str, Optional[str]]:
        """Every signal's record key with its status today (the light read behind a seen write)."""
        rows = await self.db.execute(
            text(
                "SELECT record_key, status FROM scada.opportunity_record "
                "WHERE farm = :farm AND asset_code = :asset AND record_kind = 'condition'"
            ),
            {"farm": farm, "asset": asset},
        )
        return {r.record_key: r.status for r in rows.fetchall()}

    async def seen(self, user_id: int, farm: str, asset: str) -> Dict[str, Optional[str]]:
        """The caller's seen record for the asset: record key -> status when seen (the visit marker included)."""
        rows = await self.db.execute(
            select(ScadaSignalSeen.record_key, ScadaSignalSeen.status).where(
                ScadaSignalSeen.user_id == user_id,
                ScadaSignalSeen.farm == farm,
                ScadaSignalSeen.asset_code == asset,
            )
        )
        return {key: status for key, status in rows.all()}

    async def signals(self, user_id: int, farm: str, asset: str) -> Dict[str, Any]:
        items, first_visit = with_seen(
            await self.records(farm, asset), await self.seen(user_id, farm, asset)
        )
        return {
            "farm": farm,
            "asset_code": asset,
            **(await self.run(farm, asset)),
            "turbines": await self.turbines(farm, asset),
            "first_visit": first_visit,
            "items": items,
        }

    async def mark_seen(
        self, user_id: int, farm: str, asset: str, statuses: Dict[str, Optional[str]]
    ) -> int:
        """Record these signals as seen by this person at the statuses given, and that they have visited.

        Load-then-write rather than a Postgres upsert so the same code runs on the test database. Two tabs
        writing the same new key at once can collide on the unique key: the loser starts over once, by which
        time the row exists and is only updated."""
        for attempt in (1, 2):
            try:
                return await self._write_seen(user_id, farm, asset, statuses)
            except IntegrityError:
                await self.db.rollback()
                if attempt == 2:
                    raise
        return 0  # unreachable; keeps the type checker content

    async def _write_seen(
        self, user_id: int, farm: str, asset: str, statuses: Dict[str, Optional[str]]
    ) -> int:
        existing = {
            row.record_key: row
            for row in (
                await self.db.execute(
                    select(ScadaSignalSeen).where(
                        ScadaSignalSeen.user_id == user_id,
                        ScadaSignalSeen.farm == farm,
                        ScadaSignalSeen.asset_code == asset,
                    )
                )
            ).scalars()
        }
        now = _utcnow()
        wanted = {VISIT_MARKER: None, **statuses} if VISIT_MARKER not in existing else statuses
        for key, status in wanted.items():
            row = existing.get(key)
            if row is None:
                self.db.add(
                    ScadaSignalSeen(
                        user_id=user_id,
                        farm=farm,
                        asset_code=asset,
                        record_key=key,
                        status=status,
                        seen_at=now,
                    )
                )
            else:
                row.status, row.seen_at = status, now
        await self.db.commit()
        logger.info(
            "scada_signals_seen", user_id=user_id, farm=farm, asset_code=asset, n=len(statuses)
        )
        return len(statuses)
