"""SCADA portal endpoints — the 14-chart dashboard over gold schema `scada`.

Thin wrappers over ScadaService (one endpoint per chart; SQL source of truth is
energyexe-scada-pipeline/docs/ui/queries.sql). All endpoints 503 gracefully when
the scada schema is absent (prod before the scada prod cut) and 404 on unknown
farm slugs. Any authenticated (active, approved) user may read — no farm-level
ACL yet by explicit product decision; revisit before onboarding a second client.
"""

from datetime import date
from typing import Any, Dict, List, Optional

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.agent_access import is_internal_staff
from app.core.config import get_settings
from app.core.deps import get_current_active_user, get_current_internal_user, get_db
from app.core.scada_access import drop_hidden, filter_rows, scada_farm_scope, scada_hidden_farms
from app.models.user import User
from app.scada_preview.schemas import AnyIngestionSummary
from app.scada_preview.service import IngestionSummaryService
from app.schemas.scada import ScadaFarmsResponse
from app.services.scada_degradation_service import ScadaDegradationService
from app.services.scada_performance_service import (
    PerformanceColumnsMissing,
    ScadaPerformanceService,
)
from app.services.scada_service import ScadaService, scada_schema_present

logger = structlog.get_logger(__name__)
router = APIRouter()

DEFAULT_FARM = "hill_of_towie"


@router.get("/ingestion-summary", response_model=AnyIngestionSummary)
async def get_ingestion_summary(
    farm: str = Query(..., min_length=1, max_length=100, pattern=r"^[a-z0-9_]+$"),
    run_id: str | None = Query(None, min_length=1, max_length=128),
    # Internal staff only (is_superuser AND users.is_internal): the measured delivery is a
    # partner's data and is not a client surface yet (SFE Lutelandet, EPR-143 boundary).
    current_user: User = Depends(get_current_internal_user),
    db: AsyncSession = Depends(get_db),
) -> AnyIngestionSummary:
    """Read an immutable measured-data run; never starts ingestion or calculation."""
    if not get_settings().SCADA_INGESTION_ENABLED:
        raise HTTPException(503, "Measured ingestion data not available")
    return await IngestionSummaryService(db).get(farm, run_id)


async def _service(db: AsyncSession) -> ScadaService:
    if not await scada_schema_present(db):
        raise HTTPException(status_code=503, detail="SCADA data not available")
    return ScadaService(db)


async def _validated_farm(service: ScadaService, farm: str) -> str:
    if farm not in await service.farm_slugs():
        raise HTTPException(status_code=404, detail=f"Unknown SCADA farm: {farm}")
    return farm


@router.get("/farms", response_model=ScadaFarmsResponse)
async def get_farms(
    current_user: User = Depends(get_current_active_user),
    scope: frozenset[str] | None = Depends(scada_farm_scope),
    db: AsyncSession = Depends(get_db),
) -> Any:
    """Farm metadata + data-through dates for the freshness header."""
    service = await _service(db)
    result = await service.farms(include_internal=is_internal_staff(current_user))
    # The measured profile is merged for internal staff only; every other caller sees the
    # legacy farm list unchanged (no `ingestion` key, so the client never renders it).
    if is_internal_staff(current_user) and get_settings().SCADA_INGESTION_ENABLED:
        measured = await IngestionSummaryService(db).farms()
        by_farm = {row["farm"]: row for row in result["farms"]}
        for row in measured["farms"]:
            if row["farm"] in by_farm:
                by_farm[row["farm"]]["ingestion"] = row["ingestion"]
            else:
                result["farms"].append(row)
    result["farms"] = filter_rows(result["farms"], scope)
    return result


@router.get("/heartbeat")
async def get_heartbeat(
    days: int = Query(90, ge=7, le=365),
    current_user: User = Depends(get_current_active_user),
    scope: frozenset[str] | None = Depends(scada_farm_scope),
    hidden: frozenset[str] = Depends(scada_hidden_farms),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    out = await service.heartbeat(days=days)
    return {
        farm: v
        for farm, v in out.items()
        if farm not in hidden and (scope is None or farm in scope)
    }


@router.get("/energy-waterfall")
async def get_energy_waterfall(
    farm: str = Query(DEFAULT_FARM),
    start: date = Query(...),
    end: date = Query(...),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.energy_waterfall(farm=farm, start=start, end=end)


@router.get("/revenue-waterfall")
async def get_revenue_waterfall(
    farm: str = Query(DEFAULT_FARM),
    start: date = Query(...),
    end: date = Query(...),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.revenue_waterfall(farm=farm, start=start, end=end)


@router.get("/availability")
async def get_availability(
    farm: str = Query(DEFAULT_FARM),
    days: int = Query(60, ge=7, le=366),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.availability(farm=farm, days=days)


@router.get("/completeness")
async def get_completeness(
    farm: str = Query("penmanshiel"),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.completeness(farm=farm)


@router.get("/data-quality")
async def get_data_quality(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Data Quality page (EPR-230): coverage cards and the Opportunity Schema triggers."""
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.data_quality(farm=farm)


@router.get("/degradation")
async def get_degradation(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.degradation(farm=farm)


@router.get("/downtime-fingerprint")
async def get_downtime_fingerprint(
    farm: str = Query(DEFAULT_FARM),
    year: int = Query(..., ge=2015, le=2100),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.downtime_fingerprint(farm=farm, year=year)


@router.get("/alarm-pareto")
async def get_alarm_pareto(
    farm: str = Query(DEFAULT_FARM),
    year: int = Query(..., ge=2015, le=2100),
    limit: int = Query(10, ge=1, le=50),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.alarm_pareto(farm=farm, year=year, limit=limit)


@router.get("/cumulative-losses")
async def get_cumulative_losses(
    farm: str = Query(DEFAULT_FARM),
    year: int = Query(..., ge=2015, le=2100),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> List[Dict[str, Any]]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.cumulative_losses(farm=farm, year=year)


@router.get("/settlement-recon")
async def get_settlement_recon(
    farm: str = Query(DEFAULT_FARM),
    year: int = Query(..., ge=2015, le=2100),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.settlement_recon(farm=farm, year=year)


@router.get("/scada-vs-boav")
async def get_scada_vs_boav(
    farm: str = Query(DEFAULT_FARM),
    year: int = Query(..., ge=2015, le=2100),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.scada_vs_boav(farm=farm, year=year)


@router.get("/aeroup")
async def get_aeroup(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.aeroup(farm=farm)


@router.get("/annual-cost")
async def get_annual_cost(
    start_year: int = Query(2022, ge=2015, le=2100),
    end_year: int = Query(2024, ge=2015, le=2100),
    current_user: User = Depends(get_current_active_user),
    scope: frozenset[str] | None = Depends(scada_farm_scope),
    hidden: frozenset[str] = Depends(scada_hidden_farms),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    if end_year < start_year:
        raise HTTPException(status_code=422, detail="end_year must be >= start_year")
    service = await _service(db)
    out = await service.annual_cost(start_year=start_year, end_year=end_year)
    out["rows"] = drop_hidden(out["rows"], hidden)
    if scope is not None:
        out["rows"] = filter_rows(out["rows"], scope)
        # The £ labels are Hill of Towie's (the one priced farm in this chart).
        if "hill_of_towie" not in scope:
            out["gbp"] = {}
    return out


@router.get("/method-mix")
async def get_method_mix(
    current_user: User = Depends(get_current_active_user),
    scope: frozenset[str] | None = Depends(scada_farm_scope),
    hidden: frozenset[str] = Depends(scada_hidden_farms),
    db: AsyncSession = Depends(get_db),
) -> List[Dict[str, Any]]:
    service = await _service(db)
    farms = None if scope is None else sorted(scope)
    if hidden:
        # The chart sums over farms, so the farms are named rather than a row dropped after.
        farms = sorted(set(farms or await service.farm_slugs()) - hidden)
    return await service.method_mix(farms=farms)


@router.get("/league")
async def get_league(
    farm: str = Query(DEFAULT_FARM),
    year: int = Query(..., ge=2015, le=2100),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> List[Dict[str, Any]]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.league(farm=farm, year=year)


# ---- Performance page (EPR-203) ---------------------------------------------
# Wind-normalised index, P50 and the lost-energy league from losses_daily's
# performance-bucket columns. 503 until the gold publish carrying them lands.

_PERIOD = r"^(12m|24m|3y|5y|all)$"


async def _performance_service(
    db: AsyncSession, farm: str, turbine: str | None = None
) -> ScadaPerformanceService:
    service = await _service(db)
    await _validated_farm(service, farm)
    perf = ScadaPerformanceService(db)
    if turbine and await perf.turbine_rated_kw(farm, turbine) is None:
        raise HTTPException(status_code=404, detail=f"Unknown turbine {turbine} for {farm}")
    return perf


@router.get("/performance")
async def get_performance(
    farm: str = Query(DEFAULT_FARM),
    period: str = Query("24m", pattern=_PERIOD),
    granularity: str = Query("month", pattern=r"^(day|month|year)$"),
    turbine: str | None = Query(None, min_length=1, max_length=32),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Index bars (day/month/year), spot price and the P50 block for one farm or turbine."""
    perf = await _performance_service(db, farm, turbine)
    try:
        return await perf.performance(farm, period, granularity, turbine)
    except PerformanceColumnsMissing:
        raise HTTPException(status_code=503, detail="Performance data not available yet")


@router.get("/performance-league")
async def get_performance_league(
    farm: str = Query(DEFAULT_FARM),
    period: str = Query("24m", pattern=_PERIOD),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Per-turbine energy gained or lost against expected over the period, worst first."""
    perf = await _performance_service(db, farm)
    try:
        return await perf.league(farm, period)
    except PerformanceColumnsMissing:
        raise HTTPException(status_code=503, detail="Performance data not available yet")


# ---- Degradation page (EPR-202) ---------------------------------------------
# Ageing ladder, mid-wind fade and the cost of ageing, every year to 2050 in one
# payload so the horizon, turbine, view and loss mode change without a refetch.


@router.get("/degradation-outlook")
async def get_degradation_outlook(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Per-turbine ageing trends projected to 2050, and the generation and revenue they cost."""
    service = await _service(db)
    await _validated_farm(service, farm)
    return await ScadaDegradationService(db).outlook(farm)


# ---- silver-viz charts (2026-08-03 build) -----------------------------------
# Same guard rails as above; every endpoint is farm+year scoped unless the
# chart is inherently multi-year. Farm-limited signals return empty payloads.

_FARM_YEAR_CHARTS = {
    "curtailment-episodes": "curtailment_episodes",
    "storms": "storms",
    "icing": "icing",
    "outage-gantt": "outage_gantt",
    "state-hours": "state_hours",
    "alarm-heatmap": "alarm_heatmap",
    "temp-cohort": "temp_cohort",
    "yaw-misalignment": "yaw_misalignment",
    "watchdog": "watchdog",
    "wake": "wake",
    "wind-rose": "wind_rose",
    "turbulence": "turbulence",
    "power-curve-density": "power_curve_density",
    "grid-quality": "grid_quality",
    "pq-envelope": "pq_envelope",
    "energy-recon": "energy_recon",
    "qc-bits": "qc_bits",
    # round-4: reliability & losses page + folded additions
    "loss-league": "loss_league",
    "loss-monthly": "loss_monthly",
    "mtbf-mttr": "mtbf_mttr",
    "alarm-transitions": "alarm_transitions",
    "fleet-timers": "fleet_timers",
    "duration-curve": "duration_curve",
    "pitch-curve": "pitch_curve",
    "diurnal": "diurnal",
    "density-curve": "density_curve",
    "ramps": "ramps",
    # round-5: farm map, year in review, analyst tools
    "alarm-explorer": "alarm_explorer",
    "year-summary": "year_summary",
    "calendar": "calendar",
}


def _register_farm_year_chart(path: str, method_name: str) -> None:
    @router.get(f"/{path}", name=f"get_{method_name}")
    async def _endpoint(
        farm: str = Query(DEFAULT_FARM),
        year: int = Query(..., ge=2015, le=2100),
        current_user: User = Depends(get_current_active_user),
        db: AsyncSession = Depends(get_db),
    ) -> Dict[str, Any]:
        service = await _service(db)
        await _validated_farm(service, farm)
        return await getattr(service, method_name)(farm=farm, year=year)


for _path, _method in _FARM_YEAR_CHARTS.items():
    _register_farm_year_chart(_path, _method)


# The farm map's three views: one year, or every year at once (EPR-213, "All years" on the Map).
_MAP_CHARTS = {
    "layout-map": "layout_map",
    "direction-map": "direction_map",
    "map-metrics": "map_metrics",
}


def _register_map_chart(path: str, method_name: str) -> None:
    @router.get(f"/{path}", name=f"get_{method_name}")
    async def _endpoint(
        farm: str = Query(DEFAULT_FARM),
        year: Optional[int] = Query(None, ge=2015, le=2100),
        all_years: bool = Query(False),
        current_user: User = Depends(get_current_active_user),
        db: AsyncSession = Depends(get_db),
    ) -> Dict[str, Any]:
        if year is None and not all_years:
            raise HTTPException(status_code=422, detail="Give a year, or all_years=true")
        service = await _service(db)
        await _validated_farm(service, farm)
        return await getattr(service, method_name)(farm=farm, year=None if all_years else year)


for _path, _method in _MAP_CHARTS.items():
    _register_map_chart(_path, _method)


@router.get("/wind-index")
async def get_wind_index(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.wind_index(farm=farm)


@router.get("/midwind-fade")
async def get_midwind_fade(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Per-turbine mean power in the 7-8 m/s band across years."""
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.midwind_fade(farm=farm)


@router.get("/portfolio")
async def get_portfolio(
    current_user: User = Depends(get_current_active_user),
    scope: frozenset[str] | None = Depends(scada_farm_scope),
    hidden: frozenset[str] = Depends(scada_hidden_farms),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """All farms on one monthly strip: CF, availability and the day-ahead-priced
    revenue loss (``rev_loss_gbp``, null for unpriced months)."""
    service = await _service(db)
    out = await service.portfolio()
    out["farms"] = drop_hidden(filter_rows(out["farms"], scope), hidden)
    return out


@router.get("/replay-days")
async def get_replay_days(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Curated whole-history replay days for the map's playback mode."""
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.replay_days(farm=farm)


@router.get("/replay")
async def get_replay(
    day: date = Query(...),
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """One curated day's 10-min points as aligned arrays."""
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.replay(farm=farm, day=day)


@router.get("/self-consumption")
async def get_self_consumption(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.self_consumption(farm=farm)


# --- turbine detail page: one dossier per turbine ---


@router.get("/turbines")
async def get_turbines(
    farm: str = Query(DEFAULT_FARM),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Turbine picker payload for the detail page."""
    service = await _service(db)
    await _validated_farm(service, farm)
    return await service.turbines(farm=farm)


# turbine + farm + year charts
_TURBINE_YEAR_CHARTS = {
    "turbine-summary": "turbine_summary",
    "turbine-power-curve": "turbine_power_curve",
    "turbine-daily-rel": "turbine_daily_rel",
    "turbine-timers": "turbine_timers",
    "turbine-alarm-timeline": "turbine_alarm_timeline",
    "turbine-alarm-pareto": "turbine_alarm_pareto",
    "turbine-rose": "turbine_rose",
    "turbine-losses": "turbine_losses",
}

# turbine + farm whole-history charts (the life-view lanes)
_TURBINE_CHARTS = {
    "turbine-life": "turbine_life",
    "turbine-perf-index": "turbine_perf_index",
    "turbine-temp-trend": "turbine_temp_trend",
}


def _register_turbine_year_chart(path: str, method_name: str) -> None:
    @router.get(f"/{path}", name=f"get_{method_name}")
    async def _endpoint(
        turbine: str = Query(..., min_length=1, max_length=32),
        farm: str = Query(DEFAULT_FARM),
        year: int = Query(..., ge=2015, le=2100),
        current_user: User = Depends(get_current_active_user),
        db: AsyncSession = Depends(get_db),
    ) -> Dict[str, Any]:
        service = await _service(db)
        await _validated_farm(service, farm)
        return await getattr(service, method_name)(farm=farm, turbine=turbine, year=year)


def _register_turbine_chart(path: str, method_name: str) -> None:
    @router.get(f"/{path}", name=f"get_{method_name}")
    async def _endpoint(
        turbine: str = Query(..., min_length=1, max_length=32),
        farm: str = Query(DEFAULT_FARM),
        current_user: User = Depends(get_current_active_user),
        db: AsyncSession = Depends(get_db),
    ) -> Dict[str, Any]:
        service = await _service(db)
        await _validated_farm(service, farm)
        return await getattr(service, method_name)(farm=farm, turbine=turbine)


for _path, _method in _TURBINE_YEAR_CHARTS.items():
    _register_turbine_year_chart(_path, _method)

for _path, _method in _TURBINE_CHARTS.items():
    _register_turbine_chart(_path, _method)
