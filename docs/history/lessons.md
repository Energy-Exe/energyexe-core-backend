# Lessons from retired session logs

Session logs are not kept in the repo (see the conventions in
[`docs/README.md`](../README.md)). When one is deleted, the durable lesson is
recorded here with the date it was learned. The user-facing change goes to the
workspace `UPDATES.md`.

Each entry names the log it came from so `git log --all -- <path>` can recover
the full text if ever needed.

## 2026-02-12 — ENTSOE data gap (FR consumption rows, GB `entsoe-py` crash)

From `docs/sessions/2026-02-12-entsoe-data-gap-fix.md` (deleted 2026-10-04).

- When the ENTSOE client learns to parse a new column (here `data_direction`:
  generation vs consumption), **every consumer** must change in the same PR —
  `app/services/entsoe_client.py`, `raw_data_storage_service.py` and
  `scripts/seeds/raw_generation_data/entsoe/import_from_api.py`. The import
  script was missed and FR rows collided on the unique key.
- `INSERT ... ON CONFLICT DO UPDATE` rejects two rows with the same key **inside
  one batch** ("cannot affect row a second time"). Split or de-duplicate before
  inserting; the fix stored consumption with `source_type='api_consumption'`.
- `entsoe-py` does not survive an empty `Acknowledgement_MarketDocument`
  response (`'RangeIndex' object has no attribute 'set_levels'`). Wrap
  per-plant queries and treat that error as "no data", so one control area
  cannot block the others.
- An import that stores 0 records must **fail loudly**. The job was marked
  `success` with `records_imported=0` for three weeks; the gap was only noticed
  when a downstream aggregation crashed.

## 2026-04-16 — Performance pipeline backfill (1,468 windfarms)

From `docs/pipeline_backfill_investigation_2026-04-16.md` and the run output in
`docs/backfill_2026_04_16/` (deleted 2026-10-04).

- 80% of failures were **NaN wind data**, i.e. an upstream ERA5 import problem,
  not a pipeline bug. Check input coverage before debugging module code.
- "Phantom OK": the log said `OK` but nothing was committed. One failed INSERT
  left the SQLAlchemy session in a "rolled back due to a previous exception
  during flush" state and the next query's **autoflush** aborted the whole
  transaction. Fix was in `_load_hourly_data` / `performance_anomaly_service.py`
  (flush explicitly, or `with db.no_autoflush`), then re-run the 131 farms.
- A long backfill needs a per-windfarm **retry list** derived from the DB
  state, not from the log file — logs lie when commits are rolled back.

## 2026-05-25/26 — Pipeline correctness backfill (246 hourly-source farms)

From `docs/pipeline/SESSION_2026_05_25_PROGRESS.md` and
`SESSION_2026_05_26_SUMMARY.md` (deleted 2026-10-04). The engineering
outcome is frozen in [`HANDOFF-2026-05-25.md`](HANDOFF-2026-05-25.md).

- Production was **missing five Alembic migrations**; Module 5/6 persistence had
  been failing silently for weeks. Always compare `alembic current` on prod
  with `alembic heads` before trusting nightly results.
- **RDS pool cascade**: RDS drops an idle connection mid-transaction, asyncpg
  raises `ConnectionDoesNotExistError`, SQLAlchemy cannot roll back the invalid
  SAVEPOINT and every later operation on that session fails. `pool_pre_ping`
  only protects the checkout boundary. Mitigations that worked: one fresh
  session per windfarm, lower parallelism (4 → 2 cut the error rate from ~30%
  to ~6%), and restart-to-reset. `scripts/jobs/run_detection_shard.py` encodes
  the session-per-windfarm pattern.
- **Shared transaction hazard** (Ormonde 7404): Modules 1–6 and the peer
  aggregate refresh ran in one transaction, so a refresh failure after ~7 min
  of CPU work rolled back correct module results. Commit module output first;
  treat follow-on refreshes as best-effort.
- The spec script's `pd.read_csv(dayfirst=True)` silently corrupted ISO
  timestamps (month/day swapped for day ≤ 12, NaT otherwise) — a "sign-flip"
  headline was an artefact. Pin reference-pipeline patches
  (`tests/reference/spec_patches.py`) and re-derive any headline from patched
  output before publishing it.
- Module 1b run-grouping per hour fragments real multi-month constraints
  (EAO 2024: 320 sub-runs). Month-level grouping with a 25% flagged-share
  threshold was the fix.
- Keep laptops awake (`caffeinate`) and `tee` the log for multi-hour runs; two
  of eight runs were lost to sleep/restart.

## 2026-10-14 — Module 4 averaged two stray hours into a 200 index (EPR-184)

Confirmed structural-constraint periods are masked out of the Module 3/4/5 sample. A confirmed period that ended at
2025-12-31 21:00 on Smøla left two hours in December 2025; `WindNormalisationService` averaged them, wrote a 200
monthly index and, because the yearly index is the mean of monthly means, a 191 yearly index. Fix: a month needs
`MIN_MONTH_HOURS` (100) qualifying hours, and the run now NULLs normalisation values on rows inside its span that it
did not compute, so values from an earlier run cannot survive next to fresh ones. Related: when a windfarm's COD moves,
the stale-row rule is "period ends before the first non-ramp-up hour", not "year < COD year".

## 2026-10-30 — A brain-agent query pinned prod RDS CPU for 6 hours

An admin agent session wrote its own psycopg2 script instead of going through `db.py`, so the 30 s guard in `db.py`
never applied. The query aggregated all of `generation_data` (`COUNT(DISTINCT hour) ... GROUP BY windfarm_id, year`)
and joined it to `financial_data` on a `make_date(...)` filter the planner estimated at 1 row, so the full 26M-row
sort ran inside a nested loop once per financial row, spilling to temp files (~330 write IOPS, 7.3 TB of temp files
in the database's stats). The agent `pkill`ed its script after two minutes, but killing a client does not cancel a
running query, and nothing noticed the dead socket. CPU sat at 90–96 % from 09:20 to 15:25 UTC until the query was
cancelled with `pg_cancel_backend`. Fixes: `statement_timeout = 120s` on the `brain_agent_ro` and
`brain_agent_client_ro` roles (prod and staging), `-c statement_timeout=120000` in the sandbox's `PGOPTIONS` (libpq
applies it to every connection the agent opens), and `client_connection_check_interval = 10s` on database
`energyexe_db` (prod and staging) so a query whose client has gone is stopped. Prod uses the default parameter group,
so these are role/database settings rather than parameter-group changes (no reboot needed).

## 2026-10-31 — Every pipeline module divided by today's nameplate (EPR-184 follow-up)

`p_pu = generation / nameplate_capacity_mw` for every hour of a farm's history. Installed capacity is not constant: 13 of
250 farms with performance data changed capacity after ramp-up (Smøla 150.4 → 145.8 MW in Feb 2024, Midtfjellet 12.5 →
149.6 MW over 2012-2018). The bias reached the power curve, the wind-normalised index, ODI lost MWh, degradation (a
capacity step read as a trend) and the commercial proxy, and the curve builder's 1.02 ceiling threw away every full-load
hour on a farm whose real capacity exceeded its nameplate. Two things to remember: (1) the stamped
`generation_data.capacity_mw` is NOT a usable basis — it is copied from the unit at import time, never refreshed on edit,
NULL on some paths, and only present for hours where the unit reported a row; capacity must come from `generation_units`
dates (`app/utils/capacity.py`). (2) The anchor for scaling must be frame-independent (today, not "last hour in the
frame") — otherwise a one-year load and a full-history load put the same hour on different bases — and must refuse to
scale when today's units disagree with nameplate beyond rounding (Mailiao: 46 MW of units vs 36 MW nameplate would have
produced an invented 28.2 MW history).

## 2026-10-31 — Re-running the pipeline on staging looked like a hang; it was a micro RDS reading from disk

Three attempts to re-run 17 farms on staging after the capacity-basis change "hung": 0 % CPU on the laptop, the only
database session idle, nothing new in the log for an hour. None of it was a hang. Staging's database is a db.t4g.micro
(about 150 MB free memory), so the per-year generation query that Module 6 runs once per data year (`_load_hourly_data
(year, year)`, on top of the full-span load the other modules share) reads every page from disk; with two or three farms
running at once read IOPS climbed to ~2,200 against the 3,000 gp3 ceiling and a single year took minutes. What hid this:
the runner redirected stdout to a file, so Python block-buffered structlog's output (nothing appears until 8 KB
accumulates, and the tail is lost when the process is killed), and my one-hour cap killed runs that were still working.
Things that now exist so this does not repeat: `kill -USR1 <pid>` on `scripts/backfill_pipeline.py` prints every pending
asyncio task's stack (the dump showed the task awaiting an asyncpg reply, and `pg_stat_activity` then showed that
session `active` in `DataFileRead`); run with `PYTHONUNBUFFERED=1`; run one farm per process rather than one process per
batch; macOS has no `timeout`/`gtimeout`, so enforce a cap from Python (`subprocess.Popen(...).wait(timeout=...)`). Two
more lessons from the same day. (1) Yearly `performance_summaries` rows have `month = NULL`, which the unique key treats
as distinct, so older runs can leave a stale yearly row next to the current one (1,905 such keys across 243 farms on
staging); a before/after compare that pairs rows by key then reports phantom changes — the snapshot script now keeps the
most recently updated row per key, and the clean baseline for a code change is "old code, same data, same day" (a
worktree at the pre-change commit run against the same database), not whatever the last scheduled run left behind.
(2) Staging's outputs predated the run by ten days and were produced by a different image; comparing them with today's run
mixed code drift, data drift and the change under test. Follow-up worth doing: Module 6 should slice the already-loaded
full-span frame per year instead of re-running the loader, which would remove N heavy queries per farm from the nightly run.

## 2026-11-01 — A local API on a branch with a new model creates its table on staging

Learned while shipping EPR-202 (the per-user `user_preferences` table).

`init_db()` in `app/core/database.py` runs `Base.metadata.create_all` every time the app starts. The local `.env`
points at the staging database, so starting the API from a branch that adds a model (here to check the new endpoint
against real data) quietly created `user_preferences` on staging, without the migration and without its
`server_default`. `alembic current` still showed the previous revision, so the migration then failed with
`DuplicateTableError`, and the staging deploy (which runs `alembic upgrade head`) would have failed the same way.
Before migrating, compare `alembic current` with the tables that exist (`to_regclass('public.<table>')`); if the
table is there but the revision is not, the table came from `create_all`. It is safe to drop only when it is empty and
nothing on the deployed code uses it; then run the real migration, which also rehearses it on PostgreSQL before
production. Production is not exposed to this, because no laptop API points at it.

## 2026-11-03 — Promoting part of staging to production (one-off)

The production deploy copies the image tagged `staging`, so it always ships everything that is on the staging branch. When the capacity-basis work was ready but two SCADA pages (EPR-202, EPR-203) had landed on staging after it and were still in testing, there was no clean way to promote only the first part:

- Reverting the two pages on staging would have crashed staging: its database already carried the EPR-202 migration, and the container runs `alembic upgrade head` before starting, which fails when the code no longer knows the database's current revision.
- The staging image built for the capacity-only commit had already been purged from the registry.

What was done instead: a branch at the capacity-only commit (cc8ce7e) was merged into master with the promotion workflow paused, the image was rebuilt from that exact commit on a laptop (`docker buildx build --platform linux/amd64 --target production --build-arg GIT_SHA=…`), pushed to the production repository under its commit tag, retagged `latest`, and the service force-redeployed. The workflow was re-enabled straight after.

Lessons: merge work to staging in the order you intend to promote it, or hold later work on its feature branch until the earlier piece has gone to production. If a partial promotion is unavoidable, rebuild from the commit rather than reverting on staging, and never revert a merge whose migration has already been applied to the staging database.

## 2026-12-08 — Upstream API changes: an outside API changed and we reported "0 records"

In November 2026 Elexon renamed the date filters of its generation endpoint (B1610 stream) from `from`/`to` to `settlementDateFrom`/`settlementDateTo`. The old names started returning HTTP 400. Our Elexon client turned that 400 into an empty table, the import script reported "0 records imported", and the nightly `elexon-daily` job failed from 12 November to 7 December. One alarm email was sent on the first night and none after, because the only alarm was "the failed-run queue is not empty", which stays on once it has fired.

Lessons:

- An empty answer and a rejected request are different things. Every Elexon fetch returns `(table, metadata)` and never raises; callers must read `metadata["errors"]` (`error_texts()` in `app/services/elexon_client.py`). A genuine "nothing that day" is HTTP 200 with an empty list.
- The import scripts must put the upstream error on stderr. The job runner stores the start of stderr as the job's error, which is what the admin Import jobs page and the trigger Lambda's log show.
- A script that exits 0 after an upstream error is worse than one that fails. The Elexon price import and the curtailment-volume import did this until this fix: a rejected request would have been recorded as a successful run with nothing imported.
- An alarm on a level ("queue not empty") emails once. For a nightly job, alarm on the event ("this run failed") so that every failed night sends an email, and put the job's name in the alarm name.
- Before adding an alarm on log lines, count those lines over a month. The first design here would have fired on about half the nights, because the slow ENTSOE price import routinely outlasts the trigger's wait and logs a timeout that is not a failure.

## 2026-12-18 — A retry that arrives after the work finished must not start it again

On 2026-12-16 the queue of failed schedules held one event for `entsoe-prices-daily`, and a day later the "no run for 26 hours" alarm fired. Nothing had failed: the import ran three times that night and succeeded each time. The trigger Lambda waits 270 seconds for an answer and Lambda retries about a minute later. The endpoint's guard only recognised a run that was still running. The first run took 324 seconds and ended 4 seconds before the retry, so the retry started the import again; that one took 302 seconds, and the third 297. All three attempts timed out, so the event went to the queue, and no attempt printed the line the "it ran" alarm counts.

It had been happening quietly since the import slowed down in late October (about 80 seconds in September, about 300 in December): 9 of 31 nights ran the import two or three times (11 extra runs). Only the night when every run was slower than 270 seconds raised an alarm.

Lessons:

- A guard against duplicates has to cover "just finished" as well as "still running". A retry is sent because the caller stopped waiting, and the work often ends in exactly that gap.
- Reuse only a success, and only for the same dates. A failed run must be retried, and a backfill is different work.
- When a wait limit sits close to how long the job takes, the outcome depends on a few seconds. Watch the duration of a job, and not only whether it failed.
- Before concluding that data is missing, count the rows per day. Both alarms described a failure; the table showed every day complete.

## 2026-12-19 — A daily import that never looks back loses every day its source publishes late

On 18 December `elexon-daily` asked Elexon for 8 December and got nothing, nine times (three
attempts in each of three Lambda invocations). Three alarms fired and all three were right: Elexon
had published 7 and 9 December and nothing for the 8th, for any unit.

- **Ask the source directly before touching our code.** The same request against Elexon's public
  API for the days around the gap showed in a minute that the day was empty at the source and that
  our request was sound.
- **Look for earlier cases in the tables, not only in the alarms.** Counting rows per day showed
  2, 11 and 15–18 September 2026 empty or nearly empty. Those nights failed the same way before
  the per-job alarms existed; Elexon filled the days later and nothing went back for them.
- **A job that imports "today minus N" needs a way back.** The nightly run now re-asks for days
  that hold less than half the usual number of rows (see "Late days" in
  [`docs/operations/scheduled-jobs.md`](../operations/scheduled-jobs.md)).
- Redriving the failed event from the queue does nothing useful here: the Lambda takes no date, so
  a redrive asks for "today minus 10" of the day it is redriven, not for the day that failed.
- **Count hours, not only days, after a backfill.** The backfill of 2 and 11 September left each
  day at 23 of 24 hours. Elexon's API filters on the UTC time of the half-hour, not on the
  settlement day, so in summer the first UK hour of a day comes with the call for the day before.
  That call had run before Elexon published the late day. A count per day against "half the usual
  day" cannot see one missing hour; a count per hour did, and it also showed 16 thin days earlier
  in 2026 (13 and 16–26 January, 1, 16 and 19 May, 27 June) that the first look, which started on
  1 September, had not covered.

## 2027-01-01 — A local server creates new tables on the staging database

Learned while shipping the Predictive Signals read (EPR-241, pull request #276). No session log.

- The API's startup step (`init_db` in `app/core/database.py`) runs `Base.metadata.create_all`.
  A developer's `.env` usually points at the staging database. So a local server started from a
  branch that adds a model creates that table on staging by itself, with no Alembic version
  stamped.
- If that happens before the staging deploy runs `alembic upgrade head`, the migration fails on
  "relation already exists" and the new container does not start. On 1 January the staging
  migration ran a few seconds before a local start would have created the same table.
- **Order for a branch that adds a model:** merge to `staging`, let the deploy apply the migration
  (check `alembic_version` and that the table exists), and only then start a local server from
  that code. The same holds for a server started from a git worktree.
