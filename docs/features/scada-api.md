# SCADA API

The backend's read side of the SCADA platform: the portal dashboard charts, the Revenue-at-Risk
register, the shared PPA register, the private offtake export used by the offline preparer, and
the isolated measured-data preview. **The pipeline that produces the data lives in the sibling
repo** — its canonical guide is
[`energyexe-scada-pipeline/docs/opportunities/SCADA_OPPORTUNITY_SCHEMA.md`](../../../energyexe-scada-pipeline/docs/opportunities/SCADA_OPPORTUNITY_SCHEMA.md)
(that link, like the others into the pipeline repo below, assumes the four repos are checked
out side by side under one workspace directory). Decisions are numbered `D-0xx` there.

## Data contract

All pipeline-owned tables live in Postgres schema **`scada`** (gold roll-ups, the opportunity
register) and are **not** on the `search_path` — every query is schema-qualified raw SQL on the
ordinary request session; no separate engine. The SQL source of truth for the charts is the
pipeline's `docs/ui/queries.sql`. Every `/scada` endpoint returns **503** while the `scada`
schema (or the findings tables) is absent on an environment and **404** on an unknown farm slug.
The agent (brain agent) sees only these gold roll-ups — raw 10-minute data was removed from its
reach on 2026-10-02 ([`brain-agent/scada-integration.md`](brain-agent/scada-integration.md)).

## Endpoints

| Prefix / module | Auth | What |
|---|---|---|
| `/api/v1/scada` — `scada.py` → `ScadaService` | any authenticated active user (`get_current_active_user`); the frontend's `canAccessScada` gate decides who sees the portal. Two farm rules apply on every route that takes `?farm=`, both in `app/core/scada_access.py` and mounted in `app/api/v1/router.py`: a farm-limited demo or pilot login reads its own farms only, and a farm the pipeline marks staff-only (`scada.dim_farm.internal`) is a 404 for everyone but EnergyExe staff (EPR-240; the all-farm charts leave such a farm out, and a farm granted to a login by name stays readable by it). The same two rules cover `/api/v1/scada/builder` | `GET /farms`, `/heartbeat`, and one endpoint per dashboard chart: `energy-waterfall`, `revenue-waterfall`, `availability`, `completeness` (months from the farm's first to last data month; months before a turbine's COD hatched), `data-quality` (EPR-230: four coverage cards over the farm's whole period, from `completeness_daily`, `dim_signal_capability` and `price_data`, plus the Opportunity Schema triggers table driven by the provisional `app/data/scada_trigger_sources.json`), `degradation`, `downtime-fingerprint`, `alarm-pareto`, `cumulative-losses`, `settlement-recon`, `scada-vs-boav`, `aeroup`, `annual-cost`, `method-mix`, `league`, `wind-index`, `midwind-fade`, `portfolio`, `replay-days`, `replay`, `self-consumption`, `turbines`. `GET /ingestion-summary` (measured-run summary, v1/v2 schema) requires `get_current_internal_user`. |
| `/api/v1/scada/opportunities` — `scada_opportunities.py` → `ScadaOpportunityService`, `ScadaFindingService` | same as above | Revenue-at-Risk register persisted by the pipeline (`scada.opportunity_register` / `opportunity_run` / `dim_opportunity_trigger`): `GET /` (ranked feed), `/summary`, `/triggers`, `/by-year`, `/{id}`; `PUT /actions` writes the human lifecycle state (acknowledge / resolve / notes) into the public table `scada_finding_action`, keyed by the natural key `(farm, trigger, scope, cls)` — never by register row id, which changes on every run. The £ headline sums only additive classes (REALIZED + RECOVERABLE + CURTAILMENT). A row's `trigger_name` is the name its own run published for the line (`scada.opportunity_record`, `record_kind = 'line'`, same farm, asset, run and trigger), falling back to the catalogue name; a row that is CONTEXT and not additive is returned with null `action_type` and `commercial_upside` (D-095). The catalogue table is never edited for wording. |
| `/api/v1/scada/opportunities/signals` — `scada_opportunities.py` → `ScadaSignalService` | same as the register | The Predictive Signals page (EPR-241). `GET /signals?farm=&asset=` returns every condition record of the asset (`scada.opportunity_record`, `record_kind = 'condition'`) in one answer, not paged: the record's own key, its turbine, check code, status and sentence, the revenue range and register row id where the register has the same line, the asset's full turbine list, and for the person asking whether each signal has been seen and the status it had then. `PUT /signals/seen?farm=&asset=` with `{all: true}` or `{record_keys: [...]}` records signals as seen; the status stored is read on the server, never taken from the request. The record is the public table `scada_signal_seen` (one row per person, asset and record key; a row with an empty key marks that the person has visited). A person with no rows for an asset gets `first_visit: true` and every signal as seen, so a first visit lists nothing as new. The write is allowed for read-only and farm-limited logins: it records only what that person has looked at. |
| `/api/v1/scada/ledger` — `scada_ledger.py` → `ScadaLedgerService`, `ScadaLedgerFindingService` | **`get_ledger_reader`** (internal staff, or a login granted SCADA for that farm); switched off with `SCADA_LEDGER_ENABLED=false` (503) | The value ledger (the new Value in Play) the pipeline publishes into `scada.opportunity_ledger_run` / `opportunity_ledger_cause`, read-only. `GET /assets?farm=` lists a farm's assets with a ledger. `GET /?farm=&asset=` returns the typed document (pipeline format `value-ledger/2`) and the finding statuses on its causes; a ledger built beside an older register run answers `status: "stale"` with no document. `GET /findings?farm=&asset=` returns the written finding for each cause (pipeline format `cause-findings/1`, tables `scada.opportunity_ledger_finding` / `opportunity_ledger_statement`), passed through as the pipeline stored it. It is a request of its own so that it can never fail the figures: it answers 200 `status: "none"` when there is no current ledger, when no findings were published for the ledger run being served, when the tables do not exist yet, on any fault while reading, and for draft wording read by anyone but internal staff. Format pages: energyexe-scada-pipeline `docs/reference/value-ledger-format.md` and `docs/reference/cause-findings-format.md` |
| `/api/v1/scada/ppas` — `scada_ppas.py` → `ScadaPpaService` (EPR-97, EPR-143) | **`get_current_internal_user`** (superuser AND `is_internal`); every route audited with `@audit_action` ([`audit-system.md`](audit-system.md)) | The detailed SCADA offtake-contract register, **shared per wind farm** (one official set of terms per farm, "entered by" provenance in `created_by_id`). `GET ""`, `GET/DELETE /by-code/{ppa_code}`, `GET/PUT/DELETE /{ppa_id}`, `POST ""`. Overlapping *Active* terms on one farm are refused at entry (D-041) inside one transaction with farm-level locks. Completely separate from the Perform `/ppas` table. |
| `/api/v1/scada/builder` — `scada_builder.py` → `ScadaBuilderService` (EPR-221) | `GET /data`: any authenticated active user. `POST /spec`: **`get_current_superuser`** (it calls Claude, so it costs money) | The client portal's Builder page. `GET /data?farm&dataset&months` returns one of 17 fixed datasets (monthly series, yearly, per turbine, per category) over the farm's last 3/6/12/24 months as `{rows:[{key,label,value,value2?,partial?}], period, currency, value2_label, empty_reason}`. Formulas match the existing pages: revenue is null for a month with no priced hours, downtime cost per turbine shares each day's farm downtime cost so it sums to the revenue waterfall, alarm categories use the farm's own code mapping (`empty_reason: "unmapped"` otherwise), P50 and the index come from `ScadaPerformanceService`. `POST /spec {prompt}` asks `SCADA_BUILDER_MODEL` (default `claude-opus-5-5`, effort low, JSON-schema output) to pick a dataset, chart, period and title from the fixed lists — never numbers. Any failure is a 503 and the client falls back to keyword matching. |
| `scripts/export_scada_offtake.py` → `app/services/scada_offtake_export.py`, `scada_private_files.py` | operator CLI, not an HTTP route | EPR-138 stage 1: exports a farm's PPA terms and platform FX into **private local JSON** for the pipeline's offline preparer. Output roots are validated against a deny-list of sync folders (Dropbox, OneDrive, …) and the files are written with restrictive permissions. Never a valuation API. Historical notes: [`docs/archive/scada-opportunities/`](../archive/scada-opportunities/). |
| `app/scada_preview/` + `scripts/start_sfe_preview.py` | local fixture login only | Isolated local-only FastAPI app serving immutable measured-data runs from a local `energyexe_sfe_preview` database. Independent of `app.main` and `app.core`. Runbook: [`docs/operations/sfe-local-preview.md`](../operations/sfe-local-preview.md). |

`SCADA_INGESTION_ENABLED` (`config.py`) gates the measured-ingestion surface in the main app.

## Related operations docs

- Partner uploads into the inbound S3 drop zone (`infra/partner_inbound.tf`):
  [`partner-upload-sfe.md`](../operations/partner-upload-sfe.md),
  [`partner-upload-varanger-kraft.md`](../operations/partner-upload-varanger-kraft.md).
- Granting `is_internal`: [`EPR-143-internal-users-grant.md`](../operations/EPR-143-internal-users-grant.md).
- Pipeline-side publishing to a database (the "staging" secret that points at prod): the
  pipeline repo's `docs/operations/db-publishing.md`.

## Tests

`tests/test_scada_endpoints.py`, `tests/test_scada_preview_schemas.py` (byte-compares
`schemas_v2.py` with the pipeline's `summary_contract_v2.py` when the sibling checkout exists),
`preview_tests/` (outside `testpaths`, run by hand).

The signals routes: `tests/test_scada_signals.py` (shaping, first visit, the seen table, the
two routes with the database reads replaced).

The ledger routes: `tests/test_scada_ledger_endpoints.py`, `tests/test_scada_ledger_document.py`,
`tests/test_scada_ledger_findings_endpoints.py`. Two more run only against an isolated local Postgres, named by
`SCADA_LEDGER_PG_TEST_URL` (loopback, database name ending `_test`; never a shared database):
`tests/test_scada_ledger_postgres.py` and `tests/test_scada_ledger_findings_postgres.py`. The fixtures under
`tests/fixtures/value_ledger/` and `tests/fixtures/cause_findings/` are copies of the pipeline's format samples;
each folder's README names the commit they were copied from.
