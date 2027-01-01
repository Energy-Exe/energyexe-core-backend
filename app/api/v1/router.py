"""Main API router."""

from fastapi import APIRouter, Depends

from app.api.v1.endpoints import (
    admin,
    agent_question_templates,
    alerts,
    audit_logs,
    auth,
    bidzones,
    brain_agent,
    cables,
    comparison,
    consents,
    control_areas,
    countries,
    data_anomalies,
    exchange_rates,
    export,
    external_data_sources,
    financial_data,
    financial_entities,
    generation,
    generation_units,
    import_jobs,
)
from app.api.v1.endpoints import map as map_endpoints
from app.api.v1.endpoints import (
    market_balance_areas,
    methodology_sections,
    opportunities,
    owners,
    p50_targets,
    performance_analytics,
    performance_pipeline,
    platform_updates,
    portfolio,
    ppas,
    price_data,
    projects,
    raw_data_fetch,
    regions,
    report_commentary,
    reports,
    scada,
    scada_builder,
    scada_ledger,
    scada_opportunities,
    scada_ppas,
    states,
    structural_constraints,
    substations,
    turbine_models,
    turbine_units,
    users,
    weather_data,
    weather_imports,
    windfarm_reports,
    windfarm_timeline,
    windfarms,
)
from app.core.scada_access import enforce_scada_farm_scope, enforce_scada_staff_only

api_router = APIRouter()

# Include all endpoint routers
api_router.include_router(auth.router, prefix="/auth", tags=["authentication"])
api_router.include_router(admin.router, prefix="/admin", tags=["admin"])
api_router.include_router(audit_logs.router, prefix="/audit-logs", tags=["audit-logs"])
api_router.include_router(users.router, prefix="/users", tags=["users"])
api_router.include_router(consents.router, prefix="/consents", tags=["consents"])
api_router.include_router(countries.router, prefix="/countries", tags=["countries"])
api_router.include_router(states.router, prefix="/states", tags=["states"])
api_router.include_router(regions.router, prefix="/regions", tags=["regions"])
api_router.include_router(bidzones.router, prefix="/bidzones", tags=["bidzones"])
api_router.include_router(
    market_balance_areas.router, prefix="/market-balance-areas", tags=["market-balance-areas"]
)
api_router.include_router(control_areas.router, prefix="/control-areas", tags=["control-areas"])
api_router.include_router(
    generation_units.router, prefix="/generation-units", tags=["generation-units"]
)
api_router.include_router(owners.router, prefix="/owners", tags=["owners"])
api_router.include_router(projects.router, prefix="/projects", tags=["projects"])
api_router.include_router(turbine_models.router, prefix="/turbine-models", tags=["turbine-models"])
api_router.include_router(windfarms.router, prefix="/windfarms", tags=["windfarms"])
api_router.include_router(substations.router, prefix="/substations", tags=["substations"])
api_router.include_router(turbine_units.router, prefix="/turbine-units", tags=["turbine-units"])
api_router.include_router(cables.router, prefix="/cables", tags=["cables"])
api_router.include_router(ppas.router, prefix="/ppas", tags=["ppas"])
api_router.include_router(
    financial_entities.router, prefix="/financial-entities", tags=["financial-entities"]
)
api_router.include_router(financial_data.router, prefix="/financial-data", tags=["financial-data"])
api_router.include_router(exchange_rates.router, prefix="/exchange-rates", tags=["exchange-rates"])

# New unified generation data endpoints
api_router.include_router(generation.router, prefix="/generation", tags=["generation"])

# Price data and analytics endpoints
api_router.include_router(price_data.router)

# Comparison and analytics endpoints
api_router.include_router(comparison.router, prefix="/comparison", tags=["comparison"])

# Portfolio management endpoints
api_router.include_router(portfolio.router, prefix="/portfolios", tags=["portfolios"])

# Windfarm timeline and evolution endpoints
api_router.include_router(windfarm_timeline.router, prefix="/windfarms", tags=["windfarm-timeline"])

# External data sources endpoints
api_router.include_router(
    external_data_sources.router, prefix="/external-sources", tags=["external-sources"]
)

# Raw data fetching endpoints (fetch from APIs and store in generation_data_raw)
api_router.include_router(raw_data_fetch.router, prefix="/raw-data", tags=["raw-data"])

# Data quality and anomaly detection endpoints
api_router.include_router(data_anomalies.router, prefix="/data-anomalies", tags=["data-anomalies"])

# Scheduled import jobs management
api_router.include_router(import_jobs.router, prefix="/import-jobs", tags=["import-jobs"])

# Weather data endpoints
api_router.include_router(weather_data.router)

# Weather import jobs management
api_router.include_router(
    weather_imports.router, prefix="/weather-imports", tags=["weather-imports"]
)

# Windfarm performance reports endpoints
api_router.include_router(windfarm_reports.router, tags=["windfarm-reports"])

# P50 target management and analysis endpoints
api_router.include_router(p50_targets.router, tags=["p50-targets"])

# Report commentary (LLM-generated) endpoints
api_router.include_router(
    report_commentary.router, prefix="/report-commentary", tags=["report-commentary"]
)

# Data export endpoints
api_router.include_router(export.router, prefix="/export", tags=["export"])

# Opportunity detection endpoints
api_router.include_router(opportunities.router, prefix="/opportunities", tags=["opportunities"])

# Performance analysis pipeline endpoints
api_router.include_router(
    performance_pipeline.router, prefix="/performance-pipeline", tags=["performance-pipeline"]
)

# Client Performance Analytics section (EPR-186)
api_router.include_router(
    performance_analytics.router,
    prefix="/performance-analytics",
    tags=["performance-analytics"],
)

# Structural-constraint flags (Module 1b)
api_router.include_router(
    structural_constraints.router,
    prefix="/structural-constraints",
    tags=["structural-constraints"],
)

# Alerts and notifications endpoints
api_router.include_router(alerts.router, prefix="/alerts", tags=["alerts"])

# Brain Agent (Claude Agent SDK) endpoints
api_router.include_router(brain_agent.router, prefix="/brain-agent", tags=["brain-agent"])

# Map page endpoints (client-ui #44 — performance scores, financial metrics, AI interpretation)
api_router.include_router(map_endpoints.router, prefix="/map", tags=["map"])

# Agent question templates (per-route suggested questions for client portal)
api_router.include_router(
    agent_question_templates.router,
    prefix="/agent-question-templates",
    tags=["agent-question-templates"],
)

# Methodology sections (client-ui #177 — admin-editable methodology, also fed to brain-agent)
api_router.include_router(
    methodology_sections.router,
    prefix="/methodology-sections",
    tags=["methodology-sections"],
)

# Platform updates (admin-authored announcements shown on the client dashboard)
api_router.include_router(
    platform_updates.router,
    prefix="/platform-updates",
    tags=["platform-updates"],
)

# SCADA portal (14-chart dashboard over gold schema `scada`; 503s until the schema exists)
# Every SCADA router below carries the per-user farm guard (a farm-limited demo / pilot login may
# only name its own farms; see app/core/scada_access.py). It is a no-op for unrestricted users.
_SCADA_FARM_GUARD = [Depends(enforce_scada_farm_scope)]
# The chart data also refuses a staff-only farm to everyone but EnergyExe staff (EPR-240). The
# register and the ledger below make that check themselves, with their own answer.
_SCADA_CHART_GUARD = [*_SCADA_FARM_GUARD, Depends(enforce_scada_staff_only)]

api_router.include_router(
    scada.router, prefix="/scada", tags=["scada"], dependencies=_SCADA_CHART_GUARD
)

# SCADA Builder (EPR-221) — prompt → chart spec, and one dataset's rows; read-only.
api_router.include_router(
    scada_builder.router,
    prefix="/scada/builder",
    tags=["scada-builder"],
    dependencies=_SCADA_CHART_GUARD,
)

# SCADA opportunities — Revenue-at-Risk register (503s until the findings tables are populated)
api_router.include_router(
    scada_opportunities.router,
    prefix="/scada/opportunities",
    tags=["scada-opportunities"],
    dependencies=_SCADA_FARM_GUARD,
)

# SCADA PPAs — EPR-97's detailed offtake structure. Superadmin-gated and audited, unlike the
# read-only /scada charts. Entirely separate from the Perform /ppas router above.
api_router.include_router(scada_ppas.router, prefix="/scada/ppas", tags=["scada-ppas"])

# SCADA value ledger — the new method's results over the scada.opportunity_ledger_* tables, internal
# staff (or a farm-limited SCADA grant, for its own farms); SCADA_LEDGER_ENABLED=false switches it off.
api_router.include_router(
    scada_ledger.router,
    prefix="/scada/ledger",
    tags=["scada-ledger"],
    dependencies=_SCADA_FARM_GUARD,
)

# Reports platform (EPR-81/82 — generated reports store + async two-pass pipeline)
api_router.include_router(reports.router, prefix="/reports", tags=["reports"])

# Legacy endpoints - commented out as they're replaced by unified generation endpoints
# api_router.include_router(entsoe.router, prefix="/entsoe", tags=["entsoe"])
# api_router.include_router(elexon.router, prefix="/elexon", tags=["elexon"])
# api_router.include_router(eia.router, prefix="/eia", tags=["eia"])
# api_router.include_router(taipower.router, prefix="/taipower", tags=["taipower"])
