"""SCADA cause findings service: the written finding for each value-ledger cause, read-only over
``scada.opportunity_ledger_finding`` and ``opportunity_ledger_statement``.

The pipeline writes both tables (``scada opportunities ledger-interpret-persist``); the format is
energyexe-scada-pipeline ``docs/reference/cause-findings-format.md`` (``cause-findings/1``). The stored JSON is
returned as it was written; nothing here computes a figure or a rating.

Read rule: findings are served only for the ledger run the ledger route is serving now (the asset's current,
non-stale run), and only when both the statement row and at least one finding row carry that run id. Draft
wording is served to internal staff only. In every other case, and on any fault while reading, the answer is
``{"status": "none"}``: the figures page never depends on this service.
"""

import json
from typing import Any, Dict, List, Optional

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.services.scada_ledger_service import ScadaLedgerService, scada_ledger_present

logger = structlog.get_logger(__name__)

FORMAT = "cause-findings/1"
KINDS = {"cause": "causes", "action": "actions", "turbine": "turbines"}
APPROVED = "APPROVED"

_STATEMENT_SQL = """
    SELECT run_id, register_run_id, format, currency, wording_status, periods_json, statement_json
    FROM scada.opportunity_ledger_statement
    WHERE farm = :farm AND asset_code = :asset
"""
_FINDINGS_SQL = """
    SELECT kind, record_json
    FROM scada.opportunity_ledger_finding
    WHERE farm = :farm AND asset_code = :asset AND run_id = :run_id
    ORDER BY position
"""

# Seen tables are remembered; absence is rechecked per call (a migration lights the route up without a restart),
# and a failed read forgets them again (a downgrade under a running process recovers by itself).
_tables_seen = False


async def scada_ledger_findings_present(db: AsyncSession) -> bool:
    """True when both cause-findings tables exist in the connected database."""
    global _tables_seen
    if _tables_seen:
        return True
    n = (
        await db.execute(
            text(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'scada' "
                "AND table_name IN ('opportunity_ledger_finding', 'opportunity_ledger_statement')"
            )
        )
    ).scalar()
    _tables_seen = n == 2
    return _tables_seen


def build_document(
    farm: str, asset: str, statement: Dict[str, Any], rows: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """The cause-findings document from its stored rows, records in the order they were written."""
    records: Dict[str, List[Dict[str, Any]]] = {name: [] for name in KINDS.values()}
    for row in rows:
        records[KINDS[row["kind"]]].append(json.loads(row["record_json"]))
    return {
        "format": statement["format"],
        "farm": farm,
        "asset_code": asset,
        "ledger_run_id": statement["run_id"],
        "register_run_id": statement["register_run_id"],
        "currency": statement["currency"],
        "periods": json.loads(statement["periods_json"]),
        "records": records,
        "statement": json.loads(statement["statement_json"]),
    }


class ScadaLedgerFindingService:
    def __init__(self, db: AsyncSession):
        self.db = db

    @staticmethod
    def _none(reason: str, farm: str, asset: str, **extra: Any) -> Dict[str, Any]:
        logger.info(
            "scada_ledger_findings_none", reason=reason, farm=farm, asset_code=asset, **extra
        )
        return {"status": "none", "ledger_run_id": None, "document": None}

    async def get(self, farm: str, asset: str, *, staff: bool) -> Dict[str, Any]:
        """The asset's cause findings for the ledger run being served, or ``none``. Never raises."""
        global _tables_seen
        try:
            return await self._get(farm, asset, staff=staff)
        except Exception:
            _tables_seen = False
            logger.warning(
                "scada_ledger_findings_failed", farm=farm, asset_code=asset, exc_info=True
            )
            try:  # a failed statement leaves the transaction aborted; hand the session back clean
                await self.db.rollback()
            except Exception:
                pass
            return {"status": "none", "ledger_run_id": None, "document": None}

    async def _get(self, farm: str, asset: str, *, staff: bool) -> Dict[str, Any]:
        if not await scada_ledger_present(self.db) or not await scada_ledger_findings_present(
            self.db
        ):
            return self._none("tables_absent", farm, asset)
        run = await ScadaLedgerService(self.db).current(farm, asset)
        if run is None:
            return self._none("no_current_ledger", farm, asset)
        run_id = run["run_id"]
        result = await self.db.execute(text(_STATEMENT_SQL), {"farm": farm, "asset": asset})
        statement: Optional[Dict[str, Any]] = next((dict(r._mapping) for r in result), None)
        if statement is None:
            return self._none("no_findings", farm, asset, ledger_run_id=run_id)
        if statement["run_id"] != run_id:
            return self._none(
                "other_ledger_run",
                farm,
                asset,
                ledger_run_id=run_id,
                findings_run_id=statement["run_id"],
            )
        if statement["format"] != FORMAT:
            return self._none("other_format", farm, asset, format=statement["format"])
        if statement["wording_status"] != APPROVED and not staff:
            return self._none("draft_wording", farm, asset, ledger_run_id=run_id)
        result = await self.db.execute(
            text(_FINDINGS_SQL), {"farm": farm, "asset": asset, "run_id": run_id}
        )
        rows = [dict(r._mapping) for r in result]
        if not rows:
            return self._none("no_finding_rows", farm, asset, ledger_run_id=run_id)
        return {
            "status": "ok",
            "ledger_run_id": run_id,
            "document": build_document(farm, asset, statement, rows),
        }
