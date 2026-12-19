"""Days a daily import left short, so the nightly run can go back for them.

A daily import asks its source for one day (today minus the source's
publication lag) and never looks back. When the source is late with that day,
the day stays empty unless a person backfills it: Elexon published nothing for
five September 2026 days and for 8 December 2026 at day + 10, and filled the
September days later, after the job had moved on.

A source that declares a ``CatchUpRule`` gets those days asked again by its own
nightly run, each as a separate job row, until they arrive or leave the
lookback window. Nothing here names a source: the rule belongs to the job's
configuration.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Dict, Iterable, List, Tuple
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.generation_data import GenerationData

# Marks a job row made by the catch-up, in job_metadata["trigger"].
CATCH_UP_TRIGGER = "catch_up"


@dataclass(frozen=True)
class CatchUpRule:
    """How one daily job goes back for days its source published late."""

    # How many days before tonight's day are checked.
    lookback_days: int
    # The source's own calendar: its "day" is a day in this time zone.
    timezone: str
    # A day holding less than this share of the usual day is short.
    short_fraction: float = 0.5
    # The usual day is the median of the days that hold rows; with fewer such
    # days than this there is no usual day to compare with, and nothing is done.
    min_days_with_rows: int = 7
    # No new catch-up day is started after this many seconds, so the whole
    # request stays inside the trigger Lambda's wait and the next job's slot.
    budget_seconds: float = 150.0


def short_days(
    hour_counts: Iterable[Tuple[datetime, int]],
    rule: CatchUpRule,
    first_day: date,
    last_day: date,
) -> List[date]:
    """Days from ``first_day`` to ``last_day`` (both included) that are short, oldest first.

    ``hour_counts`` is (hour, number of rows) for the source. Hours are grouped
    into the source's own days; a naive hour is read as UTC.
    """
    if last_day < first_day:
        return []
    zone = ZoneInfo(rule.timezone)
    per_day: Dict[date, int] = {}
    for hour, count in hour_counts:
        if hour.tzinfo is None:
            hour = hour.replace(tzinfo=timezone.utc)
        day = hour.astimezone(zone).date()
        per_day[day] = per_day.get(day, 0) + int(count)

    window = [first_day + timedelta(days=i) for i in range((last_day - first_day).days + 1)]
    with_rows = [per_day[day] for day in window if per_day.get(day, 0) > 0]
    if len(with_rows) < rule.min_days_with_rows:
        return []
    floor = rule.short_fraction * median(with_rows)
    return [day for day in window if per_day.get(day, 0) < floor]


def day_bounds_utc(first_day: date, last_day: date, tz_name: str) -> Tuple[datetime, datetime]:
    """UTC instants that enclose the source's days ``first_day`` to ``last_day``."""
    zone = ZoneInfo(tz_name)
    start = datetime.combine(first_day, datetime.min.time(), tzinfo=zone)
    end = datetime.combine(last_day + timedelta(days=1), datetime.min.time(), tzinfo=zone)
    return start.astimezone(timezone.utc), end.astimezone(timezone.utc)


def import_days(short: Iterable[date], tz_name: str) -> List[date]:
    """UTC calendar days that overlap the source's days ``short``, oldest first, each once.

    One import call fetches one UTC day, and a source's own day can lie across
    two of them. In British Summer Time the first hour of Elexon's day is the
    last hour of the UTC day before: that hour arrives with the call for the
    day before, and when that call ran before Elexon had published the late
    day, re-importing the late day alone leaves the hour missing (seen on
    2 and 11 September 2026).
    """
    days = set()
    for day in short:
        start, end = day_bounds_utc(day, day, tz_name)
        current = start.date()
        last = (end - timedelta(microseconds=1)).date()
        while current <= last:
            days.add(current)
            current += timedelta(days=1)
    return sorted(days)


async def hourly_row_counts(
    db: AsyncSession, source: str, start: datetime, end: datetime
) -> List[Tuple[datetime, int]]:
    """(hour, rows) of the unified generation table for one source, ``start`` <= hour < ``end``."""
    stmt = (
        select(GenerationData.hour, func.count())
        .where(
            GenerationData.source == source,
            GenerationData.hour >= start,
            GenerationData.hour < end,
        )
        .group_by(GenerationData.hour)
    )
    result = await db.execute(stmt)
    return [(row[0], row[1]) for row in result]
