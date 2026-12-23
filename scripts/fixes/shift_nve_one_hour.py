#!/usr/bin/env python
"""One-off correction: move every stored NVE hour back by one hour.

NVE's hourly files are on Norwegian winter time all year (UTC+1). Until December 2026 both
import paths read the file hour as UTC, so every NVE row sits one hour late
(`app/utils/nve_time.py` has the evidence). The import is fixed; this script corrects the rows
that were imported before the fix:

    generation_data      source = 'NVE':  hour                      - 1 hour
    generation_data_raw  source = 'NVE':  period_start, period_end  - 1 hour
                                          (and data.timestamp when present)

Safety:
  * Dry run by default. `--apply` writes.
  * Refuses any database host that is not the staging instance, unless that exact host is
    passed with `--allow-host`. Production is reached through the tunnel on purpose, never by
    default.
  * Runs once. A marker row in `import_job_executions` (job_name `nve-hour-shift-v1`) is
    written in the same transaction as the shift; a second run finds it and refuses.
  * One transaction. Either both tables are shifted and the marker exists, or nothing changed.
  * Per-unit row counts and energy sums are taken before and after and must be equal.
  * `--apply --rehearse-unit ID --rehearse-identifier CODE` runs every statement, the check and the
    marker insert for one unit and rolls back. Run it before the real run: the first real run
    (staging, 23 December 2026) failed after five hours on a syntax error in the third statement.

Both tables have a unique key that includes the hour. Moving every row by one hour in a single
UPDATE can collide with the neighbouring row that has not moved yet, so each table is moved in
two steps: far out of range (minus 1000 years and one hour), then back by 1000 years.

    DATABASE_URL=... python scripts/fixes/shift_nve_one_hour.py                 # dry run
    DATABASE_URL=... python scripts/fixes/shift_nve_one_hour.py --apply --report out.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
from datetime import datetime, timezone
from urllib.parse import unquote, urlsplit

import asyncpg

MARKER_JOB = "nve-hour-shift-v1"
STAGING_HOST_PREFIX = "energyexedb-staging."
SOURCE = "NVE"

PER_UNIT_HOURLY = """
    select generation_unit_id as unit, count(*) as n, coalesce(sum(generation_mwh), 0)::text as mwh,
           min(hour) as first_hour, max(hour) as last_hour
    from generation_data where source = $1 group by 1 order by 1
"""
PER_ID_RAW = """
    select identifier as unit, count(*) as n, coalesce(sum(value_extracted), 0)::text as mwh,
           min(period_start) as first_hour, max(period_start) as last_hour
    from generation_data_raw where source = $1 group by 1 order by 1
"""


# The four statements, in order. ``{scope}`` is empty for the real run and one unit's predicate for a
# rehearsal. Kept as short lines on purpose: a line wrap inside one of these once split a keyword.
SHIFT_HOURLY_OUT = (
    "update generation_data set hour = hour - interval '1000 years 1 hour' "
    "where source = $1{scope}"
)
SHIFT_HOURLY_BACK = (
    "update generation_data set hour = hour + interval '1000 years' " "where source = $1{scope}"
)
SHIFTED_STAMP = (
    "to_char(((data->>'timestamp')::timestamptz - interval '1 hour') at time zone 'UTC', "
    '\'YYYY-MM-DD"T"HH24:MI:SS"+00:00"\')'
)
SHIFT_RAW_OUT = (
    "update generation_data_raw set "
    "period_start = period_start - interval '1000 years 1 hour', "
    "period_end = period_end - interval '1 hour', "
    "data = case when data ? 'timestamp' "
    "then jsonb_set(data, '{{timestamp}}', to_jsonb(" + SHIFTED_STAMP + ")) else data end "
    "where source = $1{scope}"
)
SHIFT_RAW_BACK = (
    "update generation_data_raw set period_start = period_start + interval '1000 years' "
    "where source = $1{scope}"
)
MARKER_INSERT = (
    "insert into import_job_executions "
    "(job_name, source, job_type, import_start_date, import_end_date, status, started_at, "
    "completed_at, duration_seconds, records_imported, records_updated, api_calls_made, "
    "retry_count, max_retries, job_metadata, created_at, updated_at) "
    "values ($1, $2, 'manual', $3, $4, 'success', $5, $6, $7, 0, $8, 0, 0, 0, $9, now(), now())"
)


class Rehearsal(Exception):
    """Raised inside the transaction to roll a rehearsal back."""


def connection_parts(url: str, allow_host: str | None) -> dict:
    u = urlsplit(re.sub(r"^postgresql\+asyncpg://", "postgresql://", url))
    host = u.hostname or ""
    if not host.startswith(STAGING_HOST_PREFIX) and host != (allow_host or ""):
        sys.exit(
            f"refusing: the database host is not staging and was not named with --allow-host ({host[:12]}...)"
        )
    return dict(
        host=host,
        port=u.port or 5432,
        user=unquote(u.username or ""),
        password=unquote(u.password or ""),
        database=u.path.lstrip("/"),
    )


def expected_after(before: list[dict]) -> list[dict]:
    """What the per-unit summary must be after the shift: same rows and energy, both ends one hour earlier."""
    hour = __import__("datetime").timedelta(hours=1)
    return [
        {**r, "first_hour": r["first_hour"] - hour, "last_hour": r["last_hour"] - hour}
        for r in before
    ]


async def summary(con, sql: str) -> list[dict]:
    return [dict(r) for r in await con.fetch(sql, SOURCE)]


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--apply", action="store_true", help="write the correction (default: dry run)")
    ap.add_argument("--allow-host", help="exact database host to allow besides staging")
    ap.add_argument("--report", help="write the before and after summaries to this JSON file")
    ap.add_argument(
        "--rehearse-unit",
        help="with --apply: run every statement for this generation_unit_id only, check it, roll back",
    )
    ap.add_argument("--rehearse-identifier", help="that unit's NVE code in generation_data_raw")
    ns = ap.parse_args()

    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL is not set")
    con = await asyncpg.connect(
        ssl="require",
        timeout=60,
        # the run is hours of silence on one connection: ask the server to probe it
        server_settings={"tcp_keepalives_idle": "60", "tcp_keepalives_interval": "20"},
        **connection_parts(url, ns.allow_host),
    )
    try:
        await con.execute("set statement_timeout = 0")
        done = await con.fetchval(
            "select count(*) from import_job_executions where job_name = $1", MARKER_JOB
        )
        if done:
            sys.exit(
                f"refusing: the marker row {MARKER_JOB} exists; this database is already corrected"
            )

        print(f"{datetime.now(timezone.utc):%H:%M:%SZ} reading the summaries before", flush=True)
        hourly_before = await summary(con, PER_UNIT_HOURLY)
        raw_before = await summary(con, PER_ID_RAW)
        rows_hourly = sum(r["n"] for r in hourly_before)
        rows_raw = sum(r["n"] for r in raw_before)
        print(f"generation_data:     {rows_hourly:,} NVE rows in {len(hourly_before)} units")
        print(f"generation_data_raw: {rows_raw:,} NVE rows in {len(raw_before)} identifiers")
        if not ns.apply:
            print("dry run: nothing written. Each row would move back one hour.")
            return

        rehearse = ns.rehearse_unit is not None
        if rehearse:
            if not ns.rehearse_identifier:
                sys.exit("--rehearse-unit needs --rehearse-identifier (the unit's NVE code)")
            unit, ident = int(ns.rehearse_unit), str(ns.rehearse_identifier)
            hourly_before = [r for r in hourly_before if r["unit"] == unit]
            raw_before = [r for r in raw_before if r["unit"] == ident]
            if not hourly_before or not raw_before:
                sys.exit("rehearsal: that unit or identifier holds no NVE rows")
            hourly_scope = f" and generation_unit_id = {unit}"
            raw_scope = " and identifier = $2"
            raw_args = (SOURCE, ident)
            rows_hourly = sum(r["n"] for r in hourly_before)
            rows_raw = sum(r["n"] for r in raw_before)
        else:
            hourly_scope, raw_scope, raw_args = "", "", (SOURCE,)

        started = datetime.now(timezone.utc)
        print(f"{started:%H:%M:%SZ} starting the four updates", flush=True)
        try:
            async with con.transaction():
                await con.execute(SHIFT_HOURLY_OUT.format(scope=hourly_scope), SOURCE)
                moved_hourly = await con.execute(
                    SHIFT_HOURLY_BACK.format(scope=hourly_scope), SOURCE
                )
                await con.execute(SHIFT_RAW_OUT.format(scope=raw_scope), *raw_args)
                moved_raw = await con.execute(SHIFT_RAW_BACK.format(scope=raw_scope), *raw_args)

                hourly_after = await summary(con, PER_UNIT_HOURLY)
                raw_after = await summary(con, PER_ID_RAW)
                if rehearse:
                    hourly_after = [r for r in hourly_after if r["unit"] == unit]
                    raw_after = [r for r in raw_after if r["unit"] == ident]
                if hourly_after != expected_after(hourly_before) or raw_after != expected_after(
                    raw_before
                ):
                    raise RuntimeError(
                        "the summaries after the shift are not the summaries before, one hour earlier"
                    )

                finished = datetime.now(timezone.utc)
                await con.execute(
                    MARKER_INSERT,
                    MARKER_JOB,
                    SOURCE,
                    min(r["first_hour"] for r in hourly_before).replace(tzinfo=None),
                    max(r["last_hour"] for r in hourly_before).replace(tzinfo=None),
                    started.replace(tzinfo=None),
                    finished.replace(tzinfo=None),
                    (finished - started).total_seconds(),
                    rows_hourly + rows_raw,
                    json.dumps(
                        {
                            "fix": MARKER_JOB,
                            "shift_hours": -1,
                            "generation_data_rows": rows_hourly,
                            "generation_data_raw_rows": rows_raw,
                        }
                    ),
                )
                if rehearse:
                    sample = await con.fetchrow(
                        "select period_start, data->>'timestamp' as stamp from generation_data_raw "
                        "where source = $1 and identifier = $2 order by period_start limit 1",
                        SOURCE,
                        ident,
                    )
                    print(
                        f"rehearsal on unit {unit} / identifier {ident}: {moved_hourly}, {moved_raw}; "
                        f"first raw row now {sample['period_start']} with data.timestamp {sample['stamp']}; "
                        f"marker insert accepted"
                    )
                    raise Rehearsal()
        except Rehearsal:
            left = await con.fetchval(
                "select count(*) from import_job_executions where job_name = $1", MARKER_JOB
            )
            print(f"rehearsal rolled back: nothing written (marker rows: {left})")
            return
        print(
            f"applied: {moved_hourly} (generation_data), {moved_raw} (generation_data_raw); marker row written"
        )
        if ns.report:

            def plain(rows):
                return [
                    {
                        **r,
                        "first_hour": r["first_hour"].isoformat(),
                        "last_hour": r["last_hour"].isoformat(),
                    }
                    for r in rows
                ]

            with open(ns.report, "w") as fh:
                json.dump(
                    {
                        "applied_at": finished.isoformat(),
                        "generation_data": {
                            "before": plain(hourly_before),
                            "after": plain(hourly_after),
                        },
                        "generation_data_raw": {
                            "before": plain(raw_before),
                            "after": plain(raw_after),
                        },
                    },
                    fh,
                    indent=1,
                )
            print(f"report: {ns.report}")
    finally:
        await con.close()


if __name__ == "__main__":
    asyncio.run(main())
