"""Schemas for the SCADA opportunities (Revenue-at-Risk register) endpoints.

Unlike the SCADA chart endpoints (untyped dicts), this surface is a structured list contract worth
typing — it mirrors the core /opportunities envelope ({items, total, summary}) but ranks by £
(rank_gbp), which the core feature has no column for.
"""

from datetime import date, datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field


class ScadaOpportunity(BaseModel):
    """One register line: a priced FLEET trigger or a per-turbine condition/alert."""

    model_config = ConfigDict(extra="ignore")

    farm: str
    # D-081: the asset this row belongs to and its reporting currency (the *_gbp* names are legacy: every amount
    # is in ``currency``). A line the asset declares not assessed carries no amount (gbp_year null), never 0.
    asset_code: Optional[str] = None
    currency: Optional[str] = None
    id: int
    run_id: str
    trigger: Optional[str] = None
    trigger_name: Optional[str] = None
    domain: Optional[str] = None
    action_type: Optional[str] = None
    persona_primary: Optional[str] = None
    commercial_upside: Optional[str] = None
    lead_time: Optional[str] = None
    scope: str
    scope_kind: str
    item: Optional[str] = None
    status: Optional[str] = None
    cls: str
    basis: Optional[str] = None
    # Vendor metadata for this analysis; separate from by-year constant-price normalization.
    # Null until a legacy register is regenerated. Private PPA terms are never served here.
    price_basis: Optional[str] = None
    offtake_regime: Optional[str] = None
    gbp_year: Optional[float] = None
    cond_mean_lo: Optional[float] = None
    cond_mean_hi: Optional[float] = None
    cond_worst_hi: Optional[float] = None
    cond_worst_month: Optional[int] = None
    value_of_acting_early: Optional[float] = None
    additive: bool
    confidence: Optional[str] = None
    note: Optional[str] = None
    now_costing_gbp: Optional[float] = None
    now_floor_gbp: Optional[float] = None
    now_basis: Optional[str] = None
    now_available: Optional[bool] = None
    now_confounded: Optional[bool] = None
    rank_gbp: float
    # The energy behind a FLEET line, MWh per year over the record (the same averaging as gbp_year): the sum of the
    # line's findings' energy, only when every finding carries one. Null on per-turbine rows and older persists.
    energy_mwh_year: Optional[float] = None
    # D-088: on a per-turbine row, the code or signal the row is about and, where the pipeline read the asset's code
    # legend (Raggovidda's alarm codes), that code's text; legend set with no text = the legend does not describe it.
    # Filled on the list endpoint from the persisted condition records; null on FLEET lines and on older persists.
    component: Optional[str] = None
    component_text: Optional[str] = None
    component_legend: Optional[str] = None

    # Phase 7b finding lifecycle — LEFT-joined from scada_finding_action by the stable natural key
    # (farm, trigger, scope, cls). Null on an unworked finding (implicit status NEW).
    lifecycle_status: Optional[str] = None
    lifecycle_notes: Optional[str] = None
    acknowledged_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    lifecycle_updated_at: Optional[datetime] = None
    lifecycle_actor: Optional[str] = None


class ScadaClassSummary(BaseModel):
    """One class's rollup in the asset's currency. ``gbp_year`` sums the additive lines that carry a figure; it is
    null when every additive line of the class is declared not assessed (``not_assessed`` counts those lines).
    """

    count: int
    gbp_year: Optional[float] = None
    not_assessed: int = 0


class ScadaAsset(BaseModel):
    """One asset a farm publishes (D-081): its code, reporting currency and site name."""

    asset_code: str
    currency: str
    site_name: Optional[str] = None


class ScadaOpportunitySummary(BaseModel):
    """Asset-level register snapshot — run provenance + per-class rollup (filter-independent)."""

    farm: str
    asset_code: Optional[str] = None
    currency: Optional[str] = None
    run_id: str
    site_name: Optional[str] = None
    generated_at: datetime
    window_start_year: Optional[int] = None
    window_end_year: Optional[int] = None
    ann_years: Optional[int] = None
    realized_gbp_year: Optional[float] = None
    recoverable_gbp_year: Optional[float] = None
    curtailment_gbp_year: Optional[float] = None
    headline_gbp_year: Optional[float] = None
    n_rows: int
    register_version: Optional[str] = None
    by_class: Dict[str, ScadaClassSummary]
    # Every asset this farm publishes (a phase selector when there are several).
    assets: List[ScadaAsset] = []


class ScadaOpportunityListResponse(BaseModel):
    items: List[ScadaOpportunity]
    total: int
    summary: Optional[ScadaOpportunitySummary] = None


# --- Per-year Revenue-at-Risk (EPR-131) -----------------------------------------------------------
# Served from scada.opportunity_register_by_year / opportunity_by_year_trend (pipeline persist v2).
# One row per (year, trigger) with the real-price and constant-price series side by side; the
# class totals per (series, year) are computed in the service so chart, table and CSV agree.


class ScadaByYearRow(BaseModel):
    """One (year, trigger) line: the suite's real-price value and its constant-price twin."""

    model_config = ConfigDict(extra="ignore")

    farm: str
    year: int
    trigger: str
    run_id: str
    cls: str
    label: Optional[str] = None
    gbp_real: Optional[float] = None
    basis_real: Optional[str] = None
    gbp_constant_price: Optional[float] = None
    basis_constant_price: Optional[str] = None
    energy_mwh: Optional[float] = None
    partial_year: bool
    recon_status: Optional[str] = None
    recon_delta_gbp: Optional[float] = None


class ScadaByYearSummary(BaseModel):
    """Class totals for one (series, year); a class with only null lines sums to 0."""

    year: int
    series: str  # real | constant_price
    realized: float
    recoverable: float
    curtailment: float
    total: float
    partial_year: bool


class ScadaByYearTrend(BaseModel):
    """Fitted trend per (series, class) over FULL years only. x is the calendar year, so the fitted
    value for year y is ``intercept_gbp + slope_gbp_per_year * y``; stats are null when n < 3."""

    model_config = ConfigDict(extra="ignore")

    series: str
    cls: str  # REALIZED | RECOVERABLE | CURTAILMENT | TOTAL
    n_full_years: int
    slope_gbp_per_year: Optional[float] = None
    intercept_gbp: Optional[float] = None
    se_slope: Optional[float] = None
    ci_lo: Optional[float] = None
    ci_hi: Optional[float] = None
    r2: Optional[float] = None
    year_first: Optional[int] = None
    year_last: Optional[int] = None
    note: Optional[str] = None


class ScadaOpportunityByYear(BaseModel):
    """The per-year view for one asset: run provenance + rows + per-(series, year) totals + trend."""

    farm: str
    asset_code: Optional[str] = None
    currency: Optional[str] = None
    run_id: str
    generated_at: datetime
    window_start_year: Optional[int] = None
    window_end_year: Optional[int] = None
    ann_years: Optional[int] = None
    headline_gbp_year: Optional[float] = None
    price_basis_gbp_mwh: Optional[float] = None  # in ``currency`` per MWh (legacy name)
    price_basis_note: Optional[str] = None
    decade_only_triggers: List[str]
    years: List[int]
    rows: List[ScadaByYearRow]
    summary: List[ScadaByYearSummary]
    trend: List[ScadaByYearTrend]


class ScadaTrigger(BaseModel):
    code: str
    name: Optional[str] = None
    domain: Optional[str] = None
    sub_domain: Optional[str] = None
    layer: Optional[str] = None
    action_type: Optional[str] = None
    persona_primary: Optional[str] = None
    persona_secondary: Optional[str] = None
    commercial_upside: Optional[str] = None
    confidence: Optional[str] = None
    lead_time: Optional[str] = None
    schema_status: Optional[str] = None


class ScadaFindingActionUpdate(BaseModel):
    """Request to set a finding's lifecycle state, keyed by its stable natural key.

    The client passes the finding's natural key (already on every register row) rather than the
    volatile register ``id`` — the pipeline reassigns ``id`` on every persist. ``status`` must be one
    of ACKNOWLEDGED / CONFIRMED / DISMISSED / RESOLVED (validated in the endpoint). ``asset_code`` may be
    omitted when the farm publishes one asset (D-081). Lengths are the ``scada_finding_action`` columns'.
    """

    farm: str = Field(max_length=64)
    asset_code: Optional[str] = Field(None, max_length=16)
    trigger: Optional[str] = Field(None, max_length=48)
    scope: str = Field(max_length=32)
    cls: str = Field(max_length=16)
    status: str = Field(max_length=20)
    notes: Optional[str] = None


class ScadaFindingActionResult(BaseModel):
    """The persisted lifecycle state returned after a write."""

    farm: str
    asset_code: str
    trigger: str
    scope: str
    cls: str
    status: str
    notes: Optional[str] = None
    acknowledged_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    actor: Optional[str] = None


class ScadaInterpretationRecord(BaseModel):
    """One interpretation record (EPR-182): a line, a finding or a condition, with its ISSUE / EVIDENCE / ACTION
    text. Export form: inside a reserved window the value fields are null and ``withheld`` is true.
    """

    model_config = ConfigDict(extra="ignore")

    record_kind: str
    record_key: str
    asset_code: Optional[str] = None
    run_id: str
    trigger: str
    name: Optional[str] = None
    scope_kind: str
    scope_id: str
    parent_line: Optional[str] = None
    cls: str
    additive: Optional[bool] = None
    applicability: Optional[str] = None
    tier: Optional[str] = None
    magnitude_tier: Optional[str] = None
    branch: Optional[str] = None
    status: Optional[str] = None
    resolved: Optional[bool] = None
    confounded: Optional[bool] = None
    value_gbp: Optional[float] = None
    value_gbp_per_year: Optional[float] = None
    energy_mwh: Optional[float] = None
    value_basis: Optional[str] = None
    withheld: bool = False
    period_start: Optional[date] = None
    period_end: Optional[date] = None
    period_basis: Optional[str] = None
    issue: Optional[str] = None
    evidence: Optional[str] = None
    action_operational: Optional[str] = None
    action_commercial: Optional[str] = None
    wording_status: Optional[str] = None
    rank: Optional[int] = None
    lifecycle_status: Optional[str] = None


class ScadaOpportunityText(BaseModel):
    """The interpretation of one register row: a FLEET line's own record and its ranked findings, or the
    condition records of a turbine row."""

    register_id: int
    line: Optional[ScadaInterpretationRecord] = None
    findings: List[ScadaInterpretationRecord] = []
    findings_total: int = 0
    conditions: List[ScadaInterpretationRecord] = []


class ScadaAssetStatement(BaseModel):
    """The asset statement (EPR-181) as the pipeline persisted it; ``statement`` is its export-form JSON."""

    farm: str
    run_id: str
    asset_code: Optional[str] = None
    currency: str
    statement: Dict[str, Any]
    rendered_md: str
    computed_at: Optional[datetime] = None


# --- Predictive Signals (EPR-241) -----------------------------------------------------------------
# Every per-turbine condition record of an asset, with what the person asking has already seen. Unlike the
# register list this read has no row limit: a farm with many turbines has more signals than one page of it.


class ScadaSignal(BaseModel):
    """One signal: a condition record of one turbine, with the caller's own seen state."""

    # The record's own key, stable across publications (the register ``id`` is not); the seen record hangs on it.
    record_key: str
    turbine: str
    trigger: str
    # The check the record came from and, after a colon, what it is about (a component or an alarm code),
    # for example ``diag_thermal_by_component:gbx_brg_hs_gen`` or ``diag33_alarm_recurrence:113033``.
    code: Optional[str] = None
    name: Optional[str] = None
    cls: str
    status: Optional[str] = None
    resolved: bool = False
    issue: Optional[str] = None
    component: Optional[str] = None
    component_text: Optional[str] = None
    # What a stop of typical length would cost if the condition ends in one, in the asset's currency; only where
    # the register prices the row (conditional rows).
    range_lo: Optional[float] = None
    range_hi: Optional[float] = None
    # The register row built from the same finding (its evidence text and notes are read by id); null if none.
    register_id: Optional[int] = None
    lifecycle_status: Optional[str] = None
    # False = the caller has never seen this signal. ``seen_status`` is the status it had when they last did.
    seen: bool = True
    seen_status: Optional[str] = None


class ScadaSignalsResponse(BaseModel):
    farm: str
    asset_code: str
    currency: Optional[str] = None
    run_id: Optional[str] = None
    window_start_year: Optional[int] = None
    window_end_year: Optional[int] = None
    # Every turbine the run assessed, in reading order, whether or not it carries a signal.
    turbines: List[str] = []
    # True when the caller has never opened this asset's signals: every item then reads as seen, and the page
    # records them all (PUT /signals/seen with ``all``) so that later visits can tell what is new.
    first_visit: bool = False
    items: List[ScadaSignal]


class ScadaSignalsSeenUpdate(BaseModel):
    """Record signals as seen by the caller, at the status they have now. ``all`` takes every signal of the asset;
    otherwise the keys named (keys that name no signal today are ignored)."""

    all: bool = False
    record_keys: List[str] = Field(default_factory=list, max_length=5000)


class ScadaSignalsSeenResult(BaseModel):
    marked: int
