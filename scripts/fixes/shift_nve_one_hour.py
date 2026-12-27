#!/usr/bin/env python
"""One-off correction: move every stored NVE hour back by one hour.

NVE's hourly files are on Norwegian winter time all year (UTC+1). Until December 2026 both
import paths read the file hour as UTC, so every NVE row sits one hour late
(`app/utils/nve_time.py` has the evidence). The import is fixed; this script corrects the rows
that were imported before the fix:

    generation_data      source = 'NVE':  hour                      - 1 hour
    generation_data_raw  source = 'NVE':  period_start, period_end  - 1 hour
                                          (and data.timestamp when present)

How it runs:
  * Dry run by default. `--apply` writes.
  * Refuses any database host that is not the staging instance, unless that exact host is
    passed with `--allow-host`. Production is reached on purpose, never by default.
  * In parts, and it can be stopped and started again. Each generation unit (hourly table) and
    each NVE identifier (raw table) is one short transaction: its rows move, its row count,
    energy sum and first and last hour are checked against what they were, and the marker row
    records the part as done, all together or not at all. A dropped connection or a sleeping
    laptop loses at most the part in flight; the next start continues after the last done part.
  * One marker row in `import_job_executions` (job_name `nve-hour-shift-v1`): status `running`
    with the list of done parts and the summaries taken before anything moved, then `success`.
    A run that finds it `success` refuses. A part can never be moved twice.
  * While it runs, parts already done are on the right hour and the rest are not. Do not read
    NVE figures from the database until the marker says `success`.
  * At the end the whole of both tables is summarised again and compared with the summaries
    taken before the first part.
  * `--reverse --apply` undoes it: every part the marker lists as done moves one hour later again and
    leaves the list, in the same small transactions. It can be stopped and continued, in either
    direction. A part whose rows are not exactly what the correction left (rows imported since) is
    refused. When no part is left the marker row is renamed `nve-hour-shift-v1-reversed`.
  * `--max-minutes N` stops between two parts after N minutes (exit status 3). A small instance has a
    disk allowance that a long run uses up: staging slowed to a halt after 90 minutes and restarted.
  * `--apply --rehearse-unit ID --rehearse-identifier CODE` runs one part of each table and the
    marker update, then rolls back. Run it before the real run.

History: the first run (staging, 23 December 2026) was one transaction over both tables and failed
after five hours on a syntax error; the second died with the laptop asleep. Both rolled back
whole. Hence the fixed statements, the rehearsal, and the parts.

Both tables have a unique key that includes the hour. Moving a unit's rows by one hour in a single
UPDATE can collide with the neighbouring row that has not moved yet, so each part is moved in two
steps: far out of range (minus 1000 years and one hour), then back by 1000 years.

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
from datetime import datetime, timedelta, timezone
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
# One pass: every row of the part moves straight to its place. It works when the rows are visited
# from the earliest hour on, because each row then lands on the hour the row before it has just
# left. The unit index gives that order. If the order is ever not that, the unique key refuses the
# statement, nothing of the part has changed, and the part is moved in two steps instead.
ONE_PASS_HOURLY = (
    "update generation_data set hour = hour - interval '1 hour' where source = $1{scope}"
)
ONE_PASS_RAW = (
    "update generation_data_raw set "
    "period_start = period_start - interval '1 hour', "
    "period_end = period_end - interval '1 hour', "
    "data = case when data ? 'timestamp' "
    "then jsonb_set(data, '{{timestamp}}', to_jsonb(" + SHIFTED_STAMP + ")) else data end "
    "where source = $1{scope}"
)
MARKER_CREATE = (
    "insert into import_job_executions "
    "(job_name, source, job_type, import_start_date, import_end_date, status, started_at, "
    "records_imported, records_updated, api_calls_made, retry_count, max_retries, job_metadata, "
    "created_at, updated_at) "
    "values ($1, $2, 'manual', $3, $4, 'running', $5, 0, 0, 0, 0, 0, $6, now(), now()) returning id"
)
MARKER_PROGRESS = (
    "update import_job_executions set job_metadata = $2, records_updated = $3, updated_at = now() "
    "where id = $1"
)
MARKER_DONE = (
    "update import_job_executions set status = 'success', completed_at = $2, duration_seconds = $3, "
    "job_metadata = $4, updated_at = now() where id = $1"
)
ONE_HOURLY = (
    "select count(*) as n, coalesce(sum(generation_mwh), 0)::text as mwh, "
    "min(hour) as first_hour, max(hour) as last_hour "
    "from generation_data where source = $1{scope}"
)
ONE_RAW = (
    "select count(*) as n, coalesce(sum(value_extracted), 0)::text as mwh, "
    "min(period_start) as first_hour, max(period_start) as last_hour "
    "from generation_data_raw where source = $1{scope}"
)
# An equality the unit index can serve. Rows with no unit are their own part ("is null" needs no value).
HOURLY_SCOPE = " and generation_unit_id = $2"
HOURLY_SCOPE_NO_UNIT = " and generation_unit_id is null"
RAW_SCOPE = " and identifier = $2"
# The way back. No single pass: rows would have to be visited from the latest hour on.
REVERSE_HOURLY_OUT = SHIFT_HOURLY_OUT.replace("1000 years 1 hour", "1000 years -1 hour")
REVERSE_RAW_OUT = (
    SHIFT_RAW_OUT.replace("1000 years 1 hour", "1000 years -1 hour")
    .replace("period_end - interval '1 hour'", "period_end + interval '1 hour'")
    .replace("::timestamptz - interval '1 hour'", "::timestamptz + interval '1 hour'")
)
MARKER_REVERSED = (
    "update import_job_executions set job_name = $2, status = 'success', completed_at = $3, "
    "job_metadata = $4, updated_at = now() where id = $1"
)
PART_TIMEOUT_S = 3600  # the largest part took about a quarter of an hour on staging
PAUSED_EXIT = 3  # stopped between two parts by --max-minutes: start again to continue
ONE_HOUR = timedelta(hours=1)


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
    return [
        {**r, "first_hour": r["first_hour"] - ONE_HOUR, "last_hour": r["last_hour"] - ONE_HOUR}
        for r in before
    ]


def plain(rows: list[dict]) -> list[dict]:
    return [
        {**r, "first_hour": r["first_hour"].isoformat(), "last_hour": r["last_hour"].isoformat()}
        for r in rows
    ]


def unplain(rows: list[dict]) -> list[dict]:
    return [
        {
            **r,
            "first_hour": datetime.fromisoformat(r["first_hour"]),
            "last_hour": datetime.fromisoformat(r["last_hour"]),
        }
        for r in rows
    ]


def stamp() -> str:
    return f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%SZ}"


async def summary(con, sql: str) -> list[dict]:
    return [dict(r) for r in await con.fetch(sql, SOURCE)]


async def connect(url: str, allow_host: str | None):
    con = await asyncpg.connect(
        ssl="require",
        timeout=60,
        # Long quiet statements on one connection: ask the server to probe it. UTC is needed for the
        # two-step move: in a zone with summer time, 1000 years back would merge the repeated autumn hour.
        server_settings={
            "tcp_keepalives_idle": "60",
            "tcp_keepalives_interval": "20",
            "timezone": "UTC",
        },
        **connection_parts(url, allow_host),
    )
    await con.execute("set statement_timeout = 0")
    return con


async def within(con, work, seconds: float):
    """Await ``work``, at most ``seconds``. When time is up the connection is cut first.

    ``asyncio.wait_for`` cancels and then waits for asyncpg to tidy up over the same connection. If
    the server has restarted that never ends, and the run hung for hours (staging, 27 December 2026).
    """
    task = asyncio.ensure_future(work)
    done, _ = await asyncio.wait({task}, timeout=seconds)
    if not done:
        con.terminate()
        task.cancel()
        await asyncio.wait({task}, timeout=30)
        raise asyncio.TimeoutError
    return task.result()


async def move_part(
    con, table: str, key, marker_id: int | None, state: dict | None
) -> tuple[int, str]:
    """Move one unit of one table and record it, in one transaction. Returns the rows moved and how."""
    if table == "hourly":
        one, single, out, back = ONE_HOURLY, ONE_PASS_HOURLY, SHIFT_HOURLY_OUT, SHIFT_HOURLY_BACK
        scope = HOURLY_SCOPE_NO_UNIT if key is None else HOURLY_SCOPE
    else:
        one, single, out, back, scope = (
            ONE_RAW,
            ONE_PASS_RAW,
            SHIFT_RAW_OUT,
            SHIFT_RAW_BACK,
            RAW_SCOPE,
        )
    args = (SOURCE,) if key is None else (SOURCE, key)
    async with con.transaction():
        before = dict(await con.fetchrow(one.format(scope=scope), *args))
        how = "one pass"
        try:
            async with con.transaction():  # a savepoint: a refused pass leaves the part as it was
                await con.execute("set local enable_bitmapscan = off")
                await con.execute("set local enable_seqscan = off")
                await con.execute(single.format(scope=scope), *args)
        except asyncpg.UniqueViolationError:
            how = "two steps"
            await con.execute(out.format(scope=scope), *args)
            await con.execute(back.format(scope=scope), *args)
        after = dict(await con.fetchrow(one.format(scope=scope), *args))
        if before["n"] and after != expected_after([before])[0]:
            raise RuntimeError(f"{table} {key}: after the shift is not before, one hour earlier")
        if await con.fetchval(
            "select count(*) from generation_data where source = $1 and hour < '1500-01-01'"
            if table == "hourly"
            else "select count(*) from generation_data_raw where source = $1 and period_start < '1500-01-01'",
            SOURCE,
        ):
            raise RuntimeError(f"{table} {key}: rows were left out of range")
        if state is not None:
            state["done"][table].append(key)
            state["rows_moved"] += before["n"]
            await con.execute(MARKER_PROGRESS, marker_id, json.dumps(state), state["rows_moved"])
    return before["n"], how


async def move_part_back(con, table: str, key, marker_id: int, state: dict) -> int:
    """Undo one done part and take it off the marker's list, in one transaction."""
    hourly = table == "hourly"
    one = ONE_HOURLY if hourly else ONE_RAW
    out, back = (
        (REVERSE_HOURLY_OUT, SHIFT_HOURLY_BACK) if hourly else (REVERSE_RAW_OUT, SHIFT_RAW_BACK)
    )
    scope = RAW_SCOPE if not hourly else HOURLY_SCOPE_NO_UNIT if key is None else HOURLY_SCOPE
    args = (SOURCE,) if key is None else (SOURCE, key)
    original = next(r for r in unplain(state["before"][table]) if r["unit"] == key)
    want = {k: v for k, v in original.items() if k != "unit"}
    async with con.transaction():
        now = dict(await con.fetchrow(one.format(scope=scope), *args))
        if now != expected_after([want])[0]:
            raise RuntimeError(f"{table} {key}: rows changed since the correction; not reversed")
        await con.execute(out.format(scope=scope), *args)
        await con.execute(back.format(scope=scope), *args)
        if dict(await con.fetchrow(one.format(scope=scope), *args)) != want:
            raise RuntimeError(f"{table} {key}: after the reversal the part is not as it was")
        state["done"][table].remove(key)
        state["rows_moved"] -= now["n"]
        await con.execute(MARKER_PROGRESS, marker_id, json.dumps(state), state["rows_moved"])
    return now["n"]


async def reverse(con, marker, apply: bool) -> None:
    if not marker:
        sys.exit("nothing to reverse: this database has no marker row")
    state, marker_id = json.loads(marker["job_metadata"]), marker["id"]
    todo = [(t, k) for t in ("hourly", "raw") for k in state["done"][t]]
    print(f"{stamp()} {len(todo)} done parts, {state['rows_moved']:,} rows to move one hour later")
    if not apply:
        print("dry run: nothing written.")
        return
    # 'running' again: a reversal under way must not read as a finished correction
    await con.execute(
        "update import_job_executions set status = 'running', updated_at = now() where id = $1",
        marker_id,
    )
    for i, (table, key) in enumerate(todo, 1):
        n = await move_part_back(con, table, key, marker_id, state)
        print(f"{stamp()} {i}/{len(todo)} {table} {key}: {n:,} rows back", flush=True)
    if plain(await summary(con, PER_UNIT_HOURLY)) != state["before"]["hourly"] or (
        plain(await summary(con, PER_ID_RAW)) != state["before"]["raw"]
    ):
        sys.exit("NOT finished: the tables are not as they were before; the marker stays 'running'")
    state["verified"] = "reversed: both tables equal the summaries before the correction"
    await con.execute(
        MARKER_REVERSED, marker_id, f"{MARKER_JOB}-reversed", datetime.utcnow(), json.dumps(state)
    )
    print(f"{stamp()} reversed: both tables are as they were before the correction")


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--apply", action="store_true", help="write the correction (default: dry run)")
    ap.add_argument(
        "--reverse", action="store_true", help="undo the parts the marker lists as done"
    )
    ap.add_argument("--allow-host", help="exact database host to allow besides staging")
    ap.add_argument("--report", help="write the before and after summaries to this JSON file")
    ap.add_argument(
        "--rehearse-unit",
        help="with --apply: move this generation_unit_id and --rehearse-identifier, check, roll back",
    )
    ap.add_argument("--rehearse-identifier", help="that unit's NVE code in generation_data_raw")
    ap.add_argument(
        "--max-minutes",
        type=float,
        help="start no new part after this long and exit with status 3, so the disk can recover",
    )
    ns = ap.parse_args()

    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL is not set")
    con = await connect(url, ns.allow_host)
    try:
        marker = await con.fetchrow(
            "select id, status, job_metadata, started_at from import_job_executions "
            "where job_name = $1 order by id limit 1",
            MARKER_JOB,
        )
        if ns.reverse:
            await reverse(con, marker, ns.apply)
            return
        if marker and marker["status"] == "success":
            sys.exit(
                f"refusing: the marker row {MARKER_JOB} says success; this database is already corrected"
            )

        if ns.rehearse_unit is not None:
            if not (ns.apply and ns.rehearse_identifier):
                sys.exit("a rehearsal needs --apply and --rehearse-identifier")
            if marker:
                sys.exit("refusing to rehearse: a correction is already under way on this database")
            try:
                async with con.transaction():
                    probe = {"done": {"hourly": [], "raw": []}, "rows_moved": 0}
                    mid = await con.fetchval(
                        MARKER_CREATE,
                        MARKER_JOB,
                        SOURCE,
                        datetime.utcnow(),
                        datetime.utcnow(),
                        datetime.utcnow(),
                        json.dumps(probe),
                    )
                    n1, how1 = await move_part(con, "hourly", int(ns.rehearse_unit), mid, probe)
                    n2, how2 = await move_part(con, "raw", str(ns.rehearse_identifier), mid, probe)
                    sample = await con.fetchrow(
                        "select period_start, data->>'timestamp' as stamp from generation_data_raw "
                        "where source = $1 and identifier = $2 order by period_start limit 1",
                        SOURCE,
                        str(ns.rehearse_identifier),
                    )
                    print(
                        f"rehearsal: {n1:,} hourly rows ({how1}) and {n2:,} raw rows ({how2}) moved and "
                        f"checked; first raw row now {sample['period_start']} with data.timestamp {sample['stamp']}; "
                        f"marker recorded {probe['done']}"
                    )
                    raise Rehearsal()
            except Rehearsal:
                left = await con.fetchval(
                    "select count(*) from import_job_executions where job_name = $1", MARKER_JOB
                )
                print(f"rehearsal rolled back: nothing written (marker rows: {left})")
            return

        if marker:
            state = json.loads(marker["job_metadata"])
            marker_id, started = marker["id"], marker["started_at"]
            hourly_before, raw_before = unplain(state["before"]["hourly"]), unplain(
                state["before"]["raw"]
            )
            print(
                f"{stamp()} continuing: {len(state['done']['hourly'])} of {len(hourly_before)} units and "
                f"{len(state['done']['raw'])} of {len(raw_before)} identifiers are done",
                flush=True,
            )
        else:
            print(f"{stamp()} reading the summaries before", flush=True)
            hourly_before = await summary(con, PER_UNIT_HOURLY)
            raw_before = await summary(con, PER_ID_RAW)
        rows_hourly = sum(r["n"] for r in hourly_before)
        rows_raw = sum(r["n"] for r in raw_before)
        print(f"generation_data:     {rows_hourly:,} NVE rows in {len(hourly_before)} units")
        print(f"generation_data_raw: {rows_raw:,} NVE rows in {len(raw_before)} identifiers")
        if not ns.apply:
            print("dry run: nothing written. Each row would move back one hour.")
            return

        if not marker:
            started = datetime.utcnow()
            state = {
                "fix": MARKER_JOB,
                "shift_hours": -1,
                "generation_data_rows": rows_hourly,
                "generation_data_raw_rows": rows_raw,
                "done": {"hourly": [], "raw": []},
                "rows_moved": 0,
                "before": {"hourly": plain(hourly_before), "raw": plain(raw_before)},
            }
            marker_id = await con.fetchval(
                MARKER_CREATE,
                MARKER_JOB,
                SOURCE,
                min(r["first_hour"] for r in hourly_before).replace(tzinfo=None),
                max(r["last_hour"] for r in hourly_before).replace(tzinfo=None),
                started,
                json.dumps(state),
            )
            print(f"{stamp()} marker row {marker_id} written (running)", flush=True)

        todo = [
            ("hourly", r["unit"], r["n"])
            for r in hourly_before
            if r["unit"] not in state["done"]["hourly"]
        ]
        raw_todo = [
            ("raw", r["unit"], r["n"]) for r in raw_before if r["unit"] not in state["done"]["raw"]
        ]
        # one raw part goes second, so that every kind of statement has run within the first minutes
        todo = todo[:1] + raw_todo[:1] + todo[1:] + raw_todo[1:]
        clock = asyncio.get_running_loop().time
        began = clock()
        for i, (table, key, n) in enumerate(todo, 1):
            if ns.max_minutes and clock() - began > ns.max_minutes * 60:
                print(f"{stamp()} paused: {len(todo) - i + 1} parts left", flush=True)
                sys.exit(PAUSED_EXIT)
            for attempt in range(1, 6):
                snapshot = json.loads(json.dumps(state))
                try:
                    _, how = await within(
                        con, move_part(con, table, key, marker_id, state), PART_TIMEOUT_S
                    )
                    break
                except (
                    OSError,
                    asyncio.TimeoutError,
                    asyncpg.PostgresConnectionError,
                    asyncpg.InterfaceError,
                ) as exc:
                    # the part in flight rolled back with its marker update; start it again on a new connection
                    print(
                        f"{stamp()} {table} {key}: connection lost ({type(exc).__name__}), attempt {attempt}",
                        flush=True,
                    )
                    con.terminate()
                    await asyncio.sleep(20)
                    con = await connect(url, ns.allow_host)
                    kept = await con.fetchval(
                        "select job_metadata from import_job_executions where id = $1", marker_id
                    )
                    state = json.loads(kept)
                    if key in state["done"][table]:  # the commit had reached the server
                        how = "committed before the connection dropped"
                        break
                    if state != snapshot:
                        raise RuntimeError(
                            "the marker row changed under this run; another run is active"
                        )
            else:
                sys.exit(f"stopped: {table} {key} failed five times; start again to continue")
            print(f"{stamp()} {i}/{len(todo)} {table} {key}: {n:,} rows, {how}", flush=True)

        print(f"{stamp()} every part done; reading the summaries after", flush=True)
        hourly_after = await summary(con, PER_UNIT_HOURLY)
        raw_after = await summary(con, PER_ID_RAW)
        if hourly_after != expected_after(hourly_before) or raw_after != expected_after(raw_before):
            sys.exit(
                "NOT finished: the summaries after are not the summaries before, one hour earlier; "
                "the marker stays 'running'"
            )
        finished = datetime.utcnow()
        final = dict(state)  # keeps the summaries before: the reversal checks against them
        final[
            "verified"
        ] = "both tables: per-unit rows, energy and first and last hour, before against after"
        await con.execute(
            MARKER_DONE,
            marker_id,
            finished,
            (finished - started).total_seconds(),
            json.dumps(final),
        )
        print(
            f"{stamp()} applied: {rows_hourly:,} hourly rows and {rows_raw:,} raw rows; marker row says success"
        )
        if ns.report:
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
        try:
            await con.close(timeout=10)
        except Exception:  # noqa: BLE001  (a dead connection has nothing left to close)
            con.terminate()


if __name__ == "__main__":
    asyncio.run(main())
