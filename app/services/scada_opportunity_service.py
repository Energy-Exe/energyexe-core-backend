"""SCADA opportunities service — read-only over the ``scada.*`` findings lane.

Serves the Revenue-at-Risk register the pipeline persists (energyexe-scada-pipeline
opportunities/persist.py → scada.opportunity_register / opportunity_run /
dim_opportunity_trigger). Same posture as ScadaService: schema-qualified raw SQL on the ordinary
session, no separate engine. The register row's ``trigger`` is LEFT-joined to the catalog dim for
its human name/domain/persona (register rows carry DET_aux / CHANGEPOINT / filename stems that are
not v7 codes, so it is not an FK).

The headline sums only the additive class totals (REALIZED + RECOVERABLE + CURTAILMENT); classes
are never cross-summed — CONDITIONAL is a per-event exposure, ALERT/CONTEXT carry no additive amount.

D-081 (EPR-183): every read is scoped to one asset — ``(farm, asset_code)`` is the key of every gold table, and
one farm can publish several assets (Raggovidda RG1 and RG2). Amounts are in the asset's reporting currency
(``opportunity_run.currency``; the ``*_gbp*`` column names are legacy). A farm the pipeline marks ``internal``
(``scada.dim_farm.internal``) is served to EnergyExe staff only. A line the asset declares not assessed (D-078)
carries no figure and is never summed as zero.
"""

import json
from typing import Any, Dict, List, Optional

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = structlog.get_logger(__name__)

_ADDITIVE_CLASSES = ("REALIZED", "RECOVERABLE", "CURTAILMENT")

# Register row columns returned to the API (dim fields joined on). Deploy pipeline migration
# f138a6b7c8d9 before this code: price_basis / offtake_regime are nullable on legacy rows.
_REGISTER_SELECT = """
    r.farm, r.asset_code, r.id, r.run_id, r.trigger, r.scope, r.scope_kind, r.item, r.status, r.cls, r.basis,
    r.price_basis, r.offtake_regime,
    r.gbp_year, r.cond_mean_lo, r.cond_mean_hi, r.cond_worst_hi, r.cond_worst_month,
    r.value_of_acting_early, r.additive, r.confidence, r.note, r.now_costing_gbp, r.now_floor_gbp,
    r.now_basis, r.now_available, r.now_confounded, r.rank_gbp,
    t.name AS trigger_name, t.domain, t.action_type, t.persona_primary, t.commercial_upside, t.lead_time,
    fa.status AS lifecycle_status, fa.notes AS lifecycle_notes, fa.acknowledged_at, fa.resolved_at,
    fa.updated_at AS lifecycle_updated_at,
    COALESCE(NULLIF(TRIM(CONCAT_WS(' ', u.first_name, u.last_name)), ''), u.username, u.email) AS lifecycle_actor
"""

# Phase 7b: attach the human lifecycle state (scada_finding_action, a public core table) to each
# register row by the stable natural key. LEFT joins → null lifecycle on an unworked finding. The
# register's nullable trigger is COALESCE(...,'')-d to match the '' the action table normalises to.
_LIFECYCLE_JOIN = """
    LEFT JOIN scada_finding_action fa
      ON fa.farm = r.farm AND fa.asset_code = r.asset_code AND fa.trigger = COALESCE(r.trigger, '')
      AND fa.scope = r.scope AND fa.cls = r.cls
    LEFT JOIN users u ON u.id = fa.updated_by
"""

# The interpretation records (pipeline migration a7d3e9c51b20, EPR-182): one row per line, finding and condition
# of the persisted run, in the export form (a reserved-window value is null with withheld = true). The lifecycle
# key a record shows is (farm, action_trigger, action_scope, action_cls): a line's and a condition's own register
# key, a finding's parent line key; actions are never transferred to findings.
# D-095: the register row's own run carries the wording the asset published for its line (the pipeline's line record,
# one per (farm, asset_code, trigger); ``name`` is the trigger declaration's name). It is preferred over the global
# catalogue name, which is derived from the v7 spreadsheet and is the same for every asset. Joined only where the
# interpretation tables exist; the run_id match keeps a register row from borrowing another run's wording.
_LINE_NAME_SELECT = ", ln.name AS line_name"
_LINE_NAME_JOIN = """
    LEFT JOIN scada.opportunity_record ln
      ON ln.farm = r.farm AND ln.asset_code = r.asset_code AND ln.run_id = r.run_id
      AND ln.record_kind = 'line' AND ln.record_key = r.trigger
"""

_RECORD_SELECT = """
    x.record_kind, x.record_key, x.asset_code, x.run_id, x.trigger, x.name, x.scope_kind, x.scope_id, x.parent_line,
    x.cls, x.additive, x.applicability, x.tier, x.magnitude_tier, x.branch, x.status, x.resolved, x.confounded,
    x.value_gbp, x.value_gbp_per_year, x.energy_mwh, x.value_basis, x.withheld,
    x.period_start, x.period_end, x.period_basis, x.issue, x.evidence, x.action_operational,
    x.action_commercial, x.wording_status, x.rank
"""
_RECORD_LIFECYCLE_JOIN = """
    LEFT JOIN scada_finding_action fa
      ON fa.farm = x.farm AND fa.asset_code = x.asset_code AND fa.trigger = x.action_trigger
      AND fa.scope = x.action_scope AND fa.cls = x.action_cls
"""
_RECORD_ORDER = (
    "ORDER BY x.rank ASC NULLS LAST, ABS(COALESCE(x.value_gbp_per_year, 0)) DESC, x.record_key ASC"
)

# Once the findings tables are seen they never disappear mid-process; absence is rechecked per call
# so a fresh persist / migration lights the feature up without a backend restart.
_tables_seen = False
_by_year_seen = False
_records_seen = False
_asset_keys_seen = False

_CLASS_SLOT = {"REALIZED": "realized", "RECOVERABLE": "recoverable", "CURTAILMENT": "curtailment"}
_BY_YEAR_SERIES = (("real", "gbp_real"), ("constant_price", "gbp_constant_price"))


async def scada_opportunities_present(db: AsyncSession) -> bool:
    """True when the opportunities findings tables exist in the connected database."""
    global _tables_seen
    if _tables_seen:
        return True
    try:
        result = await db.execute(
            text(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'scada' AND table_name = 'opportunity_register' LIMIT 1"
            )
        )
        present = result.scalar() is not None
    except Exception:
        logger.warning("scada_opportunities_check_failed", exc_info=True)
        return False
    if present:
        _tables_seen = True
    return present


async def scada_by_year_present(db: AsyncSession) -> bool:
    """True when the per-year tables (pipeline migration a9c3e7f1b2d4, EPR-131) exist here.

    Checked separately from the base register: an environment can carry the v1 register long
    before the by-year rows are materialised, and the client renders that as 'not yet loaded'."""
    global _by_year_seen
    if _by_year_seen:
        return True
    try:
        table = (
            await db.execute(
                text(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = 'scada' AND table_name = 'opportunity_register_by_year' LIMIT 1"
                )
            )
        ).scalar() is not None
        column = (
            await db.execute(
                text(
                    "SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema = 'scada' AND table_name = 'opportunity_run' "
                    "AND column_name = 'decade_only_triggers' LIMIT 1"
                )
            )
        ).scalar() is not None
        present = table and column
    except Exception:
        logger.warning("scada_by_year_check_failed", exc_info=True)
        return False
    if present:
        _by_year_seen = True
    return present


async def scada_records_present(db: AsyncSession) -> bool:
    """True when the interpretation tables (pipeline migration a7d3e9c51b20, EPR-182) exist here.

    Checked separately from the base register, like the per-year tables: the client renders absence as
    'not yet published' and never reports it."""
    global _records_seen
    if _records_seen:
        return True
    try:
        present = (
            await db.execute(
                text(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = 'scada' AND table_name = 'opportunity_statement' LIMIT 1"
                )
            )
        ).scalar() is not None
    except Exception:
        logger.warning("scada_records_check_failed", exc_info=True)
        return False
    if present:
        _records_seen = True
    return present


async def scada_asset_keys_present(db: AsyncSession) -> bool:
    """True when the gold tables carry the per-asset keys (pipeline migration e5b8c2d4f6a1, D-081).

    Every query here filters on ``asset_code`` and reads ``opportunity_run.currency``; before that migration the
    endpoints answer 503 rather than serve a farm-wide mix of assets."""
    global _asset_keys_seen
    if _asset_keys_seen:
        return True
    try:
        present = (
            await db.execute(
                text(
                    "SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema = 'scada' AND table_name = 'opportunity_run' "
                    "AND column_name = 'currency' LIMIT 1"
                )
            )
        ).scalar() is not None
    except Exception:
        logger.warning("scada_asset_keys_check_failed", exc_info=True)
        return False
    if present:
        _asset_keys_seen = True
    return present


def run_wording(row: Dict[str, Any]) -> Dict[str, Any]:
    """A register row with the wording of its own run (D-095).

    ``trigger_name`` is the name the run's line record carries, the catalogue name when the run has none. A row that
    is CONTEXT and not additive is a description, not a loss to act on, so the catalogue's action type and commercial
    upside (written for the trigger as a priced opportunity) are not served with it. The rule reads the row's own
    class and additivity; no trigger code is named here."""
    out = dict(row)
    line_name = (out.pop("line_name", None) or "").strip()
    if line_name:
        out["trigger_name"] = line_name
    if out.get("cls") == "CONTEXT" and not out.get("additive"):
        out["action_type"] = None
        out["commercial_upside"] = None
    return out


def parse_statement(row: Dict[str, Any]) -> Dict[str, Any]:
    """The statement row with its JSON text parsed (stored as text so the pipeline writes it verbatim)."""
    out = dict(row)
    out["statement"] = json.loads(out.pop("statement_json") or "{}")
    return out


def record_end_year(statement_json: Optional[str]) -> Optional[int]:
    """The last calendar year of the run's record, as its own statement gives it (``period.record_end_year``,
    inclusive). None when the statement has none or cannot be read, and then nothing is filtered."""
    try:
        period = (json.loads(statement_json or "{}") or {}).get("period") or {}
        year = period.get("record_end_year")
        return int(year) if year is not None else None
    except (TypeError, ValueError, AttributeError):
        return None


def rows_within_record(rows: List[Dict[str, Any]], end_year: Optional[int]) -> List[Dict[str, Any]]:
    """The per-year rows without the years after the record's last year.

    Intervals are stamped at their end, so a record that closes on 1 January leaves one ten-minute interval stamped
    in the next year. The suite opens a year for it, and a line with no per-year source is held flat at its yearly
    average in that sliver too: the chart then drew a year the record does not hold (Björkhöjden: "2025", minus
    SEK 94 thousand from the overlap adjustment). The run's statement names the record's years; a year after its
    last one is not served. A record that really ends inside a year keeps that year, flagged partial as before.
    With no end year, or if nothing would be left, the rows come back unchanged."""
    if end_year is None:
        return rows
    kept = [r for r in rows if int(r["year"]) <= end_year]
    return kept or rows


def split_csv(value: Optional[str]) -> List[str]:
    """'OPS_08,OPS_09' -> ['OPS_08', 'OPS_09'] (the run row stores the flat-line list as a comma string)."""
    return [p.strip() for p in (value or "").split(",") if p.strip()]


def summarise_by_year(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Class totals per (series, year), real series first then constant-price, years ascending.

    Done in Python rather than SQL: at most ~165 rows, the SQLite test suite cannot run scada.*
    SQL, and computing it from the same rows the client tabulates means chart, table and CSV
    reconcile by construction. Numeric columns arrive as Decimal -> float(v or 0); a class whose
    lines are all null (e.g. constant-price CURTAILMENT) sums to 0, the row basis says why."""
    acc: Dict[tuple, Dict[str, Any]] = {}
    for r in rows:
        year = int(r["year"])
        slot = _CLASS_SLOT.get(str(r.get("cls")))
        for series, key in _BY_YEAR_SERIES:
            d = acc.setdefault(
                (series, year),
                {
                    "year": year,
                    "series": series,
                    "realized": 0.0,
                    "recoverable": 0.0,
                    "curtailment": 0.0,
                    "total": 0.0,
                    "partial_year": False,
                },
            )
            d["partial_year"] = d["partial_year"] or bool(r.get("partial_year"))
            if slot is None:
                continue
            v = float(r.get(key) or 0)
            d[slot] += v
            d["total"] += v
    order = {series: i for i, (series, _) in enumerate(_BY_YEAR_SERIES)}
    return [acc[k] for k in sorted(acc, key=lambda k: (order[k[0]], k[1]))]


def attach_condition_labels(
    items: List[Dict[str, Any]], labels: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Give each per-turbine register row the code or signal it is about and that code's text.

    ``labels`` are the persisted condition records reduced to their lifecycle key, the register item they were built
    from, the component (an alarm code, a component or a signal) and, where the pipeline read the asset's code legend
    (D-088: DIAG_33's alarm codes), the legend's text and the legend concept. A register row matches the record built
    from it: same (trigger, scope, cls) and the same item string — one register key can carry several rows (one per
    alarm code), so the item is what tells them apart. FLEET lines and rows with no record get nulls. ``component_legend``
    set with no text means the legend does not describe the code."""
    by_key = {
        (
            lab.get("action_trigger") or "",
            lab.get("action_scope"),
            lab.get("action_cls"),
            lab.get("register_item"),
        ): lab
        for lab in labels
    }
    for item in items:
        hit = None
        if item.get("scope") != "FLEET":
            hit = by_key.get(
                (item.get("trigger") or "", item.get("scope"), item.get("cls"), item.get("item"))
            )
        item["component"] = (hit or {}).get("component")
        item["component_text"] = (hit or {}).get("component_text")
        item["component_legend"] = (hit or {}).get("component_legend")
    return items


# Energy behind a register line (the Money / Energy view of Value in Play). The register stores money only; the
# line's findings (scada.opportunity_record, record_kind 'finding') carry the energy each turbine or turbine-year lost.
# A line's energy is read only when EVERY one of its findings carries a figure: one withheld or unmeasured finding and
# the sum would read low, so the line gets no energy rather than a partial one.
_LINE_ENERGY_SQL = """
    SELECT x.action_trigger AS trigger, x.action_cls AS cls,
           COUNT(*) AS n, COUNT(x.energy_mwh) AS n_energy, SUM(x.energy_mwh) AS mwh,
           BOOL_AND(x.scope_kind = 'TURB_YR') AS per_year
    FROM scada.opportunity_record x
    WHERE x.farm = :farm AND x.asset_code = :asset AND x.run_id = :run_id
      AND x.record_kind = 'finding' AND x.action_scope = 'FLEET'
    GROUP BY x.action_trigger, x.action_cls
"""

# The same findings split by calendar year, for lines whose findings are all per turbine-year (TURB_YR).
_YEAR_ENERGY_SQL = """
    SELECT x.action_trigger AS trigger, x.action_cls AS cls,
           CAST(EXTRACT(YEAR FROM x.period_start) AS INTEGER) AS year, SUM(x.energy_mwh) AS mwh
    FROM scada.opportunity_record x
    WHERE x.farm = :farm AND x.asset_code = :asset AND x.run_id = :run_id
      AND x.record_kind = 'finding' AND x.action_scope = 'FLEET' AND x.period_start IS NOT NULL
    GROUP BY x.action_trigger, x.action_cls, CAST(EXTRACT(YEAR FROM x.period_start) AS INTEGER)
"""


def complete_lines(stats: List[Dict[str, Any]]) -> Dict[tuple, Dict[str, Any]]:
    """The lines whose every finding carries energy, keyed by (trigger, cls)."""
    return {
        (s["trigger"], s["cls"]): s
        for s in stats
        if s.get("n") and s.get("n_energy") == s.get("n") and s.get("mwh") is not None
    }


def attach_line_energy(
    items: List[Dict[str, Any]], stats: List[Dict[str, Any]], ann_years: Any
) -> List[Dict[str, Any]]:
    """Set ``energy_mwh_year`` on each FLEET line: its findings' energy over the record, per year (the same
    averaging as ``gbp_year``). None on per-turbine rows, on a line with no complete energy, and with no years.
    """
    lines = complete_lines(stats)
    years = float(ann_years) if ann_years else 0.0
    for item in items:
        hit = (
            lines.get((item.get("trigger"), item.get("cls")))
            if item.get("scope") == "FLEET"
            else None
        )
        item["energy_mwh_year"] = float(hit["mwh"]) / years if hit and years > 0 else None
    return items


def fill_year_energy(
    rows: List[Dict[str, Any]], stats: List[Dict[str, Any]], by_year: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Fill a by-year row's missing ``energy_mwh`` from its line's findings, when every finding of the line is
    one turbine-year and carries energy. A row the pipeline already gave energy keeps it; a year with no
    finding stays None (not 0)."""
    lines = {k for k, s in complete_lines(stats).items() if s.get("per_year")}
    per_year = {
        (y["trigger"], y["cls"], int(y["year"])): y["mwh"]
        for y in by_year
        if y.get("mwh") is not None
    }
    for row in rows:
        if row.get("energy_mwh") is not None or (row.get("trigger"), row.get("cls")) not in lines:
            continue
        mwh = per_year.get((row.get("trigger"), row.get("cls"), int(row["year"])))
        if mwh is not None:
            row["energy_mwh"] = float(mwh)
    return rows


def class_summary(n: int, gbp: Any, not_assessed: Any) -> Dict[str, Any]:
    """One class's rollup. ``gbp`` is the SQL SUM over the additive lines that carry a figure (NULL when none
    does): a class whose additive lines are all declared not assessed has no amount; a class with no additive
    line (CONDITIONAL, ALERT, CONTEXT) keeps 0, as before D-081."""
    na = int(not_assessed or 0)
    amount = float(gbp) if gbp is not None else (None if na else 0.0)
    return {"count": int(n), "gbp_year": amount, "not_assessed": na}


class ScadaOpportunityService:
    def __init__(self, db: AsyncSession, *, include_internal: bool = False):
        self.db = db
        # EnergyExe staff (is_superuser AND is_internal) also see the farms dim_farm marks internal.
        self.include_internal = include_internal

    async def farm_slugs(self, include_internal: Optional[bool] = None) -> List[str]:
        """Farms that have a persisted register run (the ones this feature can serve), internal farms only for staff.

        Read from ``opportunity_run`` (one row per published asset), not from the register rows: an asset whose every
        line is declared not assessed publishes a run, its statement and its line records but no register row
        (Lutelandet, D-093), and must still be served as "not assessed", not as an unknown farm."""
        every = self.include_internal if include_internal is None else include_internal
        result = await self.db.execute(
            text(
                "SELECT DISTINCT r.farm FROM scada.opportunity_run r "
                "LEFT JOIN scada.dim_farm d ON d.farm = r.farm "
                "WHERE :every OR NOT COALESCE(d.internal, false) ORDER BY r.farm"
            ),
            {"every": every},
        )
        return [row.farm for row in result.fetchall()]

    async def assets(self, farm: str) -> List[Dict[str, Any]]:
        """The assets this farm has published, each with its reporting currency (one run row per asset)."""
        rows = await self.db.execute(
            text(
                "SELECT asset_code, currency, site_name FROM scada.opportunity_run "
                "WHERE farm = :farm ORDER BY asset_code"
            ),
            {"farm": farm},
        )
        return [dict(r._mapping) for r in rows.fetchall()]

    async def _register_sql(self) -> tuple[str, str]:
        """The register select list and its joins; the run's line name is read where the record table exists."""
        if await scada_records_present(self.db):
            return _REGISTER_SELECT + _LINE_NAME_SELECT, _LIFECYCLE_JOIN + _LINE_NAME_JOIN
        return _REGISTER_SELECT, _LIFECYCLE_JOIN

    def _filters(
        self, farm: str, asset: str, cls, domain, trigger, additive_only, min_gbp
    ) -> tuple[str, Dict[str, Any]]:
        clauses = ["r.farm = :farm", "r.asset_code = :asset"]
        params: Dict[str, Any] = {"farm": farm, "asset": asset}
        if cls:
            clauses.append("r.cls = :cls")
            params["cls"] = cls
        if domain:
            clauses.append("t.domain = :domain")
            params["domain"] = domain
        if trigger:
            clauses.append("r.trigger = :trigger")
            params["trigger"] = trigger
        if additive_only:
            clauses.append("r.additive IS TRUE")
        if min_gbp is not None:
            clauses.append("r.rank_gbp >= :min_gbp")
            params["min_gbp"] = min_gbp
        return " AND ".join(clauses), params

    async def list_opportunities(
        self,
        farm: str,
        *,
        asset: str,
        cls: Optional[str] = None,
        domain: Optional[str] = None,
        trigger: Optional[str] = None,
        additive_only: bool = False,
        min_gbp: Optional[float] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        where, params = self._filters(farm, asset, cls, domain, trigger, additive_only, min_gbp)
        join = "scada.opportunity_register r LEFT JOIN scada.dim_opportunity_trigger t ON t.code = r.trigger"
        select, joins = await self._register_sql()
        rows = await self.db.execute(
            text(
                f"SELECT {select} FROM {join} {joins} WHERE {where} "
                "ORDER BY r.rank_gbp DESC, r.id ASC LIMIT :limit OFFSET :offset"
            ),
            {**params, "limit": limit, "offset": offset},
        )
        summary = await self.summary(farm, asset)
        currency = summary["currency"] if summary else None
        items = [
            {**run_wording(dict(row._mapping)), "currency": currency} for row in rows.fetchall()
        ]
        labels = (
            await self.condition_labels(farm, asset) if await scada_records_present(self.db) else []
        )
        attach_condition_labels(items, labels)
        await self._attach_energy(farm, asset, summary, items)
        # COUNT stays on the base join — the lifecycle and line-name LEFT JOINs are 1:1 so they can't change it.
        total = (
            await self.db.execute(text(f"SELECT COUNT(*) FROM {join} WHERE {where}"), params)
        ).scalar() or 0
        return {"items": items, "total": int(total), "summary": summary}

    async def condition_labels(self, farm: str, asset: str) -> List[Dict[str, Any]]:
        """The condition records' lifecycle key, source register item, component and legend text (see
        ``attach_condition_labels``), read from the export record the pipeline persisted as JSON text.
        """
        rows = await self.db.execute(
            text(
                "SELECT x.action_trigger, x.action_scope, x.action_cls, "
                "CAST(x.payload_json AS jsonb) #>> '{provenance,register_item}' AS register_item, "
                "CAST(x.payload_json AS jsonb) ->> 'component' AS component, "
                "CAST(x.payload_json AS jsonb) #>> '{source,label_text}' AS component_text, "
                "CAST(x.payload_json AS jsonb) #>> '{source,legend}' AS component_legend "
                "FROM scada.opportunity_record x "
                "WHERE x.farm = :farm AND x.asset_code = :asset AND x.record_kind = 'condition'"
            ),
            {"farm": farm, "asset": asset},
        )
        return [dict(r._mapping) for r in rows.fetchall()]

    async def summary(self, farm: str, asset: str) -> Optional[Dict[str, Any]]:
        """Asset-level register snapshot: run provenance + per-class counts/amounts (filter-independent).

        A class's amount sums its additive lines that carry a figure; a FLEET line with no figure is one the
        asset declares not assessed (D-078) and is counted in ``not_assessed``, never summed as zero. A class whose
        every additive line is not assessed has no amount (null)."""
        run = (
            await self.db.execute(
                text(
                    "SELECT farm, asset_code, currency, run_id, site_name, generated_at, window_start_year, "
                    "window_end_year, ann_years, realized_gbp_year, recoverable_gbp_year, curtailment_gbp_year, "
                    "headline_gbp_year, n_rows, register_version "
                    "FROM scada.opportunity_run WHERE farm = :farm AND asset_code = :asset"
                ),
                {"farm": farm, "asset": asset},
            )
        ).fetchone()
        if run is None:
            return None
        by_class_rows = await self.db.execute(
            text(
                "SELECT cls, COUNT(*) AS n, "
                "SUM(gbp_year) FILTER (WHERE additive) AS gbp, "
                "COUNT(*) FILTER (WHERE scope = 'FLEET' AND gbp_year IS NULL) AS not_assessed "
                "FROM scada.opportunity_register WHERE farm = :farm AND asset_code = :asset "
                "GROUP BY cls ORDER BY cls"
            ),
            {"farm": farm, "asset": asset},
        )
        by_class = {
            row.cls: class_summary(row.n, row.gbp, row.not_assessed)
            for row in by_class_rows.fetchall()
        }
        out = dict(run._mapping)
        out["by_class"] = by_class
        out["assets"] = await self.assets(farm)
        return out

    async def get(self, farm: str, id: int, asset: str) -> Optional[Dict[str, Any]]:
        select, joins = await self._register_sql()
        row = await self.db.execute(
            text(
                f"SELECT {select}, run.currency FROM scada.opportunity_register r "
                "LEFT JOIN scada.dim_opportunity_trigger t ON t.code = r.trigger "
                "JOIN scada.opportunity_run run ON run.farm = r.farm AND run.asset_code = r.asset_code "
                f"{joins} "
                "WHERE r.farm = :farm AND r.asset_code = :asset AND r.id = :id"
            ),
            {"farm": farm, "asset": asset, "id": id},
        )
        found = row.fetchone()
        if found is None:
            return None
        item = run_wording(dict(found._mapping))
        await self._attach_energy(farm, asset, await self.summary(farm, asset), [item])
        return item

    async def _energy_stats(
        self, farm: str, asset: str, run_id: Optional[str]
    ) -> List[Dict[str, Any]]:
        """Per-line finding energy of the asset's current run; empty where the record table is absent."""
        if not run_id or not await scada_records_present(self.db):
            return []
        rows = await self.db.execute(
            text(_LINE_ENERGY_SQL), {"farm": farm, "asset": asset, "run_id": run_id}
        )
        return [dict(r._mapping) for r in rows.fetchall()]

    async def _attach_energy(
        self, farm: str, asset: str, summary: Optional[Dict[str, Any]], items: List[Dict[str, Any]]
    ) -> None:
        run_id = summary.get("run_id") if summary else None
        stats = await self._energy_stats(farm, asset, run_id)
        attach_line_energy(items, stats, summary.get("ann_years") if summary else None)

    async def by_year(self, farm: str, asset: str) -> Optional[Dict[str, Any]]:
        """The per-year view (EPR-131): run provenance + (year, trigger) rows + totals + trend.
        None when the farm has no run or no by-year rows (a v1-only persist). Years after the record's last year,
        as the run's statement gives it, are not served (``rows_within_record``)."""
        run = (
            await self.db.execute(
                text(
                    "SELECT farm, asset_code, currency, run_id, generated_at, window_start_year, "
                    "window_end_year, ann_years, headline_gbp_year, price_basis_gbp_mwh, price_basis_note, "
                    "decade_only_triggers FROM scada.opportunity_run WHERE farm = :farm AND asset_code = :asset"
                ),
                {"farm": farm, "asset": asset},
            )
        ).fetchone()
        if run is None:
            return None
        rows = [
            dict(r._mapping)
            for r in (
                await self.db.execute(
                    text(
                        "SELECT farm, year, trigger, run_id, cls, label, gbp_real, basis_real, "
                        "gbp_constant_price, basis_constant_price, energy_mwh, partial_year, "
                        "recon_status, recon_delta_gbp "
                        "FROM scada.opportunity_register_by_year WHERE farm = :farm AND asset_code = :asset "
                        "ORDER BY year, cls, trigger"
                    ),
                    {"farm": farm, "asset": asset},
                )
            ).fetchall()
        ]
        if not rows:
            return None
        if await scada_records_present(self.db):
            # the statement of the same run names the record's years; see rows_within_record
            stated = (
                await self.db.execute(
                    text(
                        "SELECT statement_json FROM scada.opportunity_statement "
                        "WHERE farm = :farm AND asset_code = :asset AND run_id = :run_id"
                    ),
                    {"farm": farm, "asset": asset, "run_id": run.run_id},
                )
            ).scalar()
            rows = rows_within_record(rows, record_end_year(stated))
        stats = await self._energy_stats(farm, asset, run.run_id)
        if stats:
            years = await self.db.execute(
                text(_YEAR_ENERGY_SQL), {"farm": farm, "asset": asset, "run_id": run.run_id}
            )
            fill_year_energy(rows, stats, [dict(y._mapping) for y in years.fetchall()])
        trend = [
            dict(r._mapping)
            for r in (
                await self.db.execute(
                    text(
                        "SELECT series, cls, n_full_years, slope_gbp_per_year, intercept_gbp, se_slope, "
                        "ci_lo, ci_hi, r2, year_first, year_last, note "
                        "FROM scada.opportunity_by_year_trend WHERE farm = :farm AND asset_code = :asset "
                        "ORDER BY series, cls"
                    ),
                    {"farm": farm, "asset": asset},
                )
            ).fetchall()
        ]
        out = dict(run._mapping)
        out["decade_only_triggers"] = split_csv(out.pop("decade_only_triggers", None))
        out["years"] = sorted({int(r["year"]) for r in rows})
        out["rows"] = rows
        out["summary"] = summarise_by_year(rows)
        out["trend"] = trend
        return out

    async def triggers(self) -> List[Dict[str, Any]]:
        rows = await self.db.execute(
            text(
                "SELECT code, name, domain, sub_domain, layer, action_type, persona_primary, "
                "persona_secondary, commercial_upside, confidence, lead_time, schema_status "
                "FROM scada.dim_opportunity_trigger ORDER BY code"
            )
        )
        return [dict(row._mapping) for row in rows.fetchall()]

    async def statement(self, farm: str, asset: str) -> Optional[Dict[str, Any]]:
        """The asset statement (EPR-181): per value class sums, the overlap adjustment, the reporting floor, the
        ranked findings, the coverage section. None when this farm has none persisted."""
        row = (
            await self.db.execute(
                text(
                    "SELECT farm, run_id, asset_code, currency, statement_json, rendered_md, computed_at "
                    "FROM scada.opportunity_statement WHERE farm = :farm AND asset_code = :asset"
                ),
                {"farm": farm, "asset": asset},
            )
        ).fetchone()
        return parse_statement(dict(row._mapping)) if row else None

    async def text_for(
        self, farm: str, id: int, *, asset: str, limit: int = 50
    ) -> Optional[Dict[str, Any]]:
        """The interpretation text of one register row: a FLEET line's own record and its findings (ranked as the
        statement ranks them), or a turbine row's condition records (one register key can carry several).
        """
        reg = await self.get(farm, id, asset)
        if reg is None:
            return None
        key = {
            "farm": farm,
            "asset": asset,
            "trigger": reg.get("trigger") or "",
            "scope": reg["scope"],
            "cls": reg["cls"],
        }
        match = "x.farm = :farm AND x.asset_code = :asset AND x.action_trigger = :trigger AND x.action_scope = :scope AND x.action_cls = :cls"
        out: Dict[str, Any] = {
            "register_id": id,
            "line": None,
            "findings": [],
            "findings_total": 0,
            "conditions": [],
        }
        if reg["scope"] == "FLEET":
            line = (
                await self.db.execute(
                    text(
                        f"SELECT {_RECORD_SELECT} FROM scada.opportunity_record x "
                        f"WHERE {match} AND x.record_kind = 'line'"
                    ),
                    key,
                )
            ).fetchone()
            out["line"] = dict(line._mapping) if line else None
            rows = await self.db.execute(
                text(
                    f"SELECT {_RECORD_SELECT} FROM scada.opportunity_record x "
                    f"WHERE {match} AND x.record_kind = 'finding' {_RECORD_ORDER} LIMIT :limit"
                ),
                {**key, "limit": limit},
            )
            out["findings"] = [dict(r._mapping) for r in rows.fetchall()]
            out["findings_total"] = int(
                (
                    await self.db.execute(
                        text(
                            f"SELECT COUNT(*) FROM scada.opportunity_record x "
                            f"WHERE {match} AND x.record_kind = 'finding'"
                        ),
                        key,
                    )
                ).scalar()
                or 0
            )
        else:
            rows = await self.db.execute(
                text(
                    f"SELECT {_RECORD_SELECT} FROM scada.opportunity_record x "
                    f"WHERE {match} AND x.record_kind = 'condition' ORDER BY x.record_key"
                ),
                key,
            )
            out["conditions"] = [dict(r._mapping) for r in rows.fetchall()]
        return out

    async def conditions(self, farm: str, asset: str) -> List[Dict[str, Any]]:
        """Every condition record of the farm with the lifecycle state of its register key."""
        rows = await self.db.execute(
            text(
                f"SELECT {_RECORD_SELECT}, x.action_trigger, x.action_scope, x.action_cls, "
                "fa.status AS lifecycle_status FROM scada.opportunity_record x "
                f"{_RECORD_LIFECYCLE_JOIN} WHERE x.farm = :farm AND x.asset_code = :asset "
                "AND x.record_kind = 'condition' ORDER BY x.cls, x.action_scope, x.record_key"
            ),
            {"farm": farm, "asset": asset},
        )
        return [dict(r._mapping) for r in rows.fetchall()]
