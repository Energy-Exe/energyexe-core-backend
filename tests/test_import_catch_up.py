"""The nightly Elexon run goes back for days the source published late.

2026-12-18: Elexon had nothing for 8 December at day + 10, the job failed nine
times and moved on. The production table showed the same had happened to five
September days, which Elexon filled later and nobody imported. A job that
declares a CatchUpRule now asks again for such days after its own day is in.
"""

from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.dialects import postgresql

from app.api.v1.endpoints import import_jobs as endpoint
from app.models.import_job_execution import ImportJobStatus
from app.services.import_catch_up import (
    CATCH_UP_TRIGGER,
    CatchUpRule,
    day_bounds_utc,
    hourly_row_counts,
    import_days,
    short_days,
)
from app.services.import_job_service import ImportJobService
from tests.test_import_job_execute_nonblocking import flat_params, make_job

UK = CatchUpRule(lookback_days=60, timezone="Europe/London")
ROWS_PER_HOUR = 237  # one row per unit and hour, as on production in December 2026


def hours(first: date, last: date, skip=(), thin=None):
    """(hour, rows) for every UTC hour of the days first..last.

    Days in ``skip`` have no rows; ``thin`` maps a day to the number of hours it keeps.
    """
    out = []
    day = first
    while day <= last:
        if day not in skip:
            keep = (thin or {}).get(day, 24)
            for h in range(keep):
                out.append(
                    (datetime(day.year, day.month, day.day, h, tzinfo=timezone.utc), ROWS_PER_HOUR)
                )
        day += timedelta(days=1)
    return out


# --- which days are short -------------------------------------------------------------


def test_an_empty_day_and_a_nearly_empty_day_are_short_oldest_first():
    first, last = date(2026, 11, 20), date(2026, 12, 9)
    counts = hours(first, last, skip={date(2026, 12, 8)}, thin={date(2026, 11, 25): 2})

    assert short_days(counts, UK, first, last) == [date(2026, 11, 25), date(2026, 12, 8)]


def test_a_full_window_has_no_short_day():
    first, last = date(2026, 11, 20), date(2026, 12, 9)

    assert short_days(hours(first, last), UK, first, last) == []


def test_a_day_just_under_the_usual_day_is_not_short():
    """One hour missing (a clock change, a late unit) is not a missing day."""
    first, last = date(2026, 11, 20), date(2026, 12, 9)
    counts = hours(first, last, thin={date(2026, 12, 1): 23})

    assert short_days(counts, UK, first, last) == []


def test_days_are_the_source_s_own_days_not_utc_days():
    """Rows missing for one day of a UTC+8 source touch two UTC days; only one day is short."""
    rule = CatchUpRule(lookback_days=30, timezone="Asia/Taipei", short_fraction=0.9)
    first, last = date(2026, 11, 20), date(2026, 12, 9)
    missing_from = datetime(2026, 11, 30, 16, tzinfo=timezone.utc)  # 1 December 00:00 in Taipei
    counts = [
        (hour, n)
        for hour, n in hours(first - timedelta(days=1), last + timedelta(days=1))
        if not (missing_from <= hour < missing_from + timedelta(hours=24))
    ]

    assert short_days(counts, rule, first, last) == [date(2026, 12, 1)]


def test_a_naive_hour_is_read_as_utc():
    first, last = date(2026, 11, 20), date(2026, 12, 9)
    counts = [
        (hour.replace(tzinfo=None), n) for hour, n in hours(first, last, skip={date(2026, 12, 8)})
    ]

    assert short_days(counts, UK, first, last) == [date(2026, 12, 8)]


def test_without_a_usual_day_nothing_is_called_short():
    """An empty table (a fresh or test database) must not start sixty imports."""
    first, last = date(2026, 11, 20), date(2026, 12, 9)

    assert short_days([], UK, first, last) == []
    assert short_days(hours(first, first + timedelta(days=5)), UK, first, last) == []


def test_day_bounds_follow_the_source_s_clock():
    # British summer time: the UK day starts at 23:00 UTC the evening before.
    start, end = day_bounds_utc(date(2026, 9, 15), date(2026, 9, 18), "Europe/London")
    assert start == datetime(2026, 9, 14, 23, tzinfo=timezone.utc)
    assert end == datetime(2026, 9, 18, 23, tzinfo=timezone.utc)
    # Winter: the UK day is the UTC day.
    start, end = day_bounds_utc(date(2026, 12, 8), date(2026, 12, 8), "Europe/London")
    assert (start, end) == (
        datetime(2026, 12, 8, tzinfo=timezone.utc),
        datetime(2026, 12, 9, tzinfo=timezone.utc),
    )


def test_in_winter_a_short_uk_day_is_one_import_day():
    assert import_days([date(2026, 12, 8)], "Europe/London") == [date(2026, 12, 8)]


def test_in_summer_a_short_uk_day_also_needs_the_day_before():
    """2 and 11 September 2026 stayed one hour short after a backfill of the day alone.

    Midnight to 01:00 UK time is 23:00 UTC of the day before, and an import
    call fetches one UTC day.
    """
    assert import_days([date(2026, 9, 11)], "Europe/London") == [
        date(2026, 9, 10),
        date(2026, 9, 11),
    ]


def test_import_days_are_listed_once_oldest_first():
    late = [date(2026, 9, 18), date(2026, 9, 15), date(2026, 9, 16), date(2026, 9, 17)]
    assert import_days(late, "Europe/London") == [date(2026, 9, d) for d in (14, 15, 16, 17, 18)]


def test_import_days_follow_any_source_clock():
    assert import_days([date(2026, 12, 1)], "Asia/Taipei") == [
        date(2026, 11, 30),
        date(2026, 12, 1),
    ]
    assert import_days([], "Europe/London") == []


async def test_hourly_row_counts_reads_one_source_inside_the_window():
    db = MagicMock()
    hour = datetime(2026, 12, 7, 5, tzinfo=timezone.utc)
    db.execute = AsyncMock(return_value=[(hour, 237)])
    start, end = datetime(2026, 10, 9, tzinfo=timezone.utc), datetime(
        2026, 12, 8, tzinfo=timezone.utc
    )

    assert await hourly_row_counts(db, "ELEXON", start, end) == [(hour, 237)]

    compiled = db.execute.await_args.args[0].compile(dialect=postgresql.dialect())
    sql, values = str(compiled), flat_params(compiled)
    assert "FROM generation_data" in sql and "GROUP BY generation_data.hour" in sql
    assert "generation_data.hour >=" in sql and "generation_data.hour <" in sql
    assert "ELEXON" in values and start in values and end in values


# --- the scheduled trigger --------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_locks():
    endpoint._trigger_locks.clear()
    yield
    endpoint._trigger_locks.clear()


@pytest.fixture
def stubs(monkeypatch):
    """Returns (the job requests created, in order; the stubbed row-count reader)."""
    ids = iter(range(100, 200))
    created = []

    async def _create(self, request, user_id=None, job_type=None):
        created.append(request)
        return make_job(id=next(ids), source=request.source, job_metadata=request.job_metadata)

    async def _execute(self, job_id):
        return make_job(id=job_id, status=ImportJobStatus.SUCCESS, records_imported=5)

    counts = AsyncMock(return_value=[])
    monkeypatch.setattr(ImportJobService, "find_inflight_scheduled", AsyncMock(return_value=None))
    monkeypatch.setattr(
        ImportJobService, "find_recent_success_scheduled", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(ImportJobService, "create_job", _create)
    monkeypatch.setattr(ImportJobService, "execute_job", _execute)
    monkeypatch.setattr(endpoint, "hourly_row_counts", counts)
    return created, counts


async def _trigger(job_name, **kwargs):
    kwargs.setdefault("start", None)
    kwargs.setdefault("end", None)
    return await endpoint.trigger_scheduled_job(job_name, db=MagicMock(), **kwargs)


WINTER_NIGHT = datetime(2026, 12, 19, 22, 20, tzinfo=timezone.utc)  # imports 9 December
SUMMER_NIGHT = datetime(2026, 9, 22, 22, 20, tzinfo=timezone.utc)  # imports 12 September


def _set_clock(monkeypatch, now: datetime) -> None:
    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz is not None else now.replace(tzinfo=None)

    monkeypatch.setattr(endpoint, "datetime", _Clock)


@pytest.fixture(autouse=True)
def _winter_night(monkeypatch):
    """The trigger tests run on a fixed night: which days go back depends on the UK clock."""
    _set_clock(monkeypatch, WINTER_NIGHT)


def _tonight() -> date:
    return (WINTER_NIGHT - timedelta(days=10)).date()


async def test_the_nightly_run_goes_back_for_a_day_the_source_left_empty(stubs):
    created, counts = stubs
    tonight = _tonight()
    late = tonight - timedelta(days=1)  # 8 December on the night of 19 December
    counts.return_value = hours(
        tonight - timedelta(days=60), tonight - timedelta(days=1), skip={late}
    )

    response = await _trigger("elexon-daily")

    # The answer is tonight's own row: that is what the Lambda and the alarms read.
    assert response.id == 100 and response.status == "success"
    assert [r.import_start_date.date() for r in created] == [tonight, late]
    assert created[0].job_metadata == {"job_config": "elexon-daily", "trigger": "external"}
    assert created[1].job_metadata == {"job_config": "elexon-daily", "trigger": CATCH_UP_TRIGGER}
    assert created[1].source == "ELEXON"
    # One whole day, the same shape the nightly run and a manual backfill use.
    assert created[1].import_end_date - created[1].import_start_date == timedelta(
        hours=23, minutes=59, seconds=59
    )
    # The window read is the sixty days before tonight's day, in the source's clock.
    _, source, start, end = counts.await_args.args
    assert source == "ELEXON"
    assert (start, end) == day_bounds_utc(
        tonight - timedelta(days=60), tonight - timedelta(days=1), "Europe/London"
    )


async def test_nothing_short_means_one_job_only(stubs):
    created, counts = stubs
    tonight = _tonight()
    counts.return_value = hours(tonight - timedelta(days=60), tonight - timedelta(days=1))

    await _trigger("elexon-daily")

    assert len(created) == 1


async def test_a_failed_run_does_not_go_back(stubs, monkeypatch):
    """A failed run is retried up to nine times; the catch-up must not repeat on each."""
    created, counts = stubs

    async def _failed(self, job_id):
        return make_job(id=job_id, status=ImportJobStatus.FAILED)

    monkeypatch.setattr(ImportJobService, "execute_job", _failed)

    response = await _trigger("elexon-daily")

    assert response.status == "failed"
    counts.assert_not_awaited()
    assert len(created) == 1


async def test_a_backfill_does_only_what_it_was_asked(stubs):
    created, counts = stubs

    await _trigger("elexon-daily", start=date(2026, 9, 15), end=date(2026, 9, 15))

    counts.assert_not_awaited()
    assert len(created) == 1


async def test_a_job_without_a_rule_does_not_go_back(stubs):
    created, counts = stubs

    await _trigger("entsoe-daily")

    counts.assert_not_awaited()
    assert len(created) == 1


async def test_an_error_while_going_back_leaves_tonight_s_answer(stubs):
    created, counts = stubs
    counts.side_effect = RuntimeError("database went away")

    response = await _trigger("elexon-daily")

    assert response.id == 100 and response.status == "success"
    assert len(created) == 1


async def test_a_day_the_source_still_lacks_does_not_stop_the_next_one(stubs, monkeypatch):
    created, counts = stubs
    tonight = _tonight()
    still_empty, arrived = tonight - timedelta(days=20), tonight - timedelta(days=3)
    counts.return_value = hours(
        tonight - timedelta(days=60), tonight - timedelta(days=1), skip={still_empty, arrived}
    )
    by_id = {}

    async def _execute(self, job_id):
        status = ImportJobStatus.FAILED if len(by_id) == 1 else ImportJobStatus.SUCCESS
        by_id[job_id] = status
        return make_job(id=job_id, status=status)

    monkeypatch.setattr(ImportJobService, "execute_job", _execute)

    response = await _trigger("elexon-daily")

    assert response.status == "success"
    assert [r.import_start_date.date() for r in created] == [tonight, still_empty, arrived]
    assert list(by_id.values()) == [
        ImportJobStatus.SUCCESS,
        ImportJobStatus.FAILED,
        ImportJobStatus.SUCCESS,
    ]


async def test_in_summer_the_nightly_run_also_asks_for_the_day_before_a_late_day(
    stubs, monkeypatch
):
    created, counts = stubs
    _set_clock(monkeypatch, SUMMER_NIGHT)
    tonight = date(2026, 9, 12)
    # Elexon's day 11 September, in UTC: 10 September 23:00 to 11 September 23:00.
    gone_from, gone_to = day_bounds_utc(date(2026, 9, 11), date(2026, 9, 11), "Europe/London")
    counts.return_value = [
        (hour, n)
        for hour, n in hours(tonight - timedelta(days=61), tonight - timedelta(days=1))
        if not gone_from <= hour < gone_to
    ]

    await _trigger("elexon-daily")

    assert [r.import_start_date.date() for r in created] == [
        tonight,
        date(2026, 9, 10),
        date(2026, 9, 11),
    ]


async def test_tonight_s_own_day_is_not_imported_a_second_time(stubs):
    """West of UTC a source day runs into the next UTC day, which can be tonight's."""
    created, counts = stubs
    rule = CatchUpRule(lookback_days=30, timezone="America/New_York")
    tonight = date(2026, 12, 9)
    gone_from, gone_to = day_bounds_utc(date(2026, 12, 8), date(2026, 12, 8), rule.timezone)
    counts.return_value = [
        (hour, n)
        for hour, n in hours(tonight - timedelta(days=31), tonight)
        if not gone_from <= hour < gone_to
    ]

    await endpoint._catch_up_short_days(
        ImportJobService(MagicMock()), MagicMock(), "some-daily", "SOME", rule, tonight
    )

    assert [r.import_start_date.date() for r in created] == [date(2026, 12, 8)]


async def test_no_new_day_starts_once_the_time_is_spent(stubs):
    created, counts = stubs
    tonight = date(2026, 12, 9)
    counts.return_value = hours(
        tonight - timedelta(days=60),
        tonight - timedelta(days=1),
        skip={date(2026, 12, 8), date(2026, 12, 1)},
    )
    service = ImportJobService(MagicMock())

    spent = CatchUpRule(lookback_days=60, timezone="Europe/London", budget_seconds=0)
    assert (
        await endpoint._catch_up_short_days(
            service, MagicMock(), "elexon-daily", "ELEXON", spent, tonight
        )
        == []
    )
    assert created == []

    job_ids = await endpoint._catch_up_short_days(
        service, MagicMock(), "elexon-daily", "ELEXON", UK, tonight
    )
    assert len(job_ids) == 2
    assert [r.import_start_date.date() for r in created] == [date(2026, 12, 1), date(2026, 12, 8)]


def test_the_rule_fits_the_trigger_lambda_s_wait():
    """Tonight's day (about 30 s) + the budget + one last day must end inside 270 s."""
    assert UK.budget_seconds + 2 * 45 <= 270


# --- the admin summary -------------------------------------------------------------------


async def test_the_latest_run_shown_for_a_job_is_never_a_catch_up_row():
    """While the source still lacks a day its catch-up row fails every night.

    It must not hide tonight's own result in the admin summary.
    """
    db = MagicMock()
    names = MagicMock()
    names.__iter__ = lambda self: iter([("elexon-scheduled",)])
    latest = MagicMock()
    latest.scalar_one_or_none.return_value = None
    db.execute = AsyncMock(side_effect=[names, latest])

    assert await ImportJobService(db).get_latest_status_per_job() == []

    compiled = db.execute.await_args_list[1].args[0].compile(dialect=postgresql.dialect())
    sql, values = str(compiled), flat_params(compiled)
    assert "coalesce(" in sql and "->>" in sql and "!=" in sql, sql
    assert "trigger" in values and CATCH_UP_TRIGGER in values
