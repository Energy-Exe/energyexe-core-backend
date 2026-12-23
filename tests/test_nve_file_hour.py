"""NVE's hourly files are on Norwegian winter time (UTC+1, no summer time), not UTC.

Until December 2026 both import paths read the file hour as UTC, so every NVE hour was stored one hour
late for about 60 Norwegian wind farms.
"""
from datetime import datetime, timezone

import pandas as pd
import pytest

from app.services.file_import_service import FileImportService
from app.utils.nve_time import nve_file_stamp_to_utc


def test_a_file_row_at_midnight_is_23_utc_the_day_before():
    assert nve_file_stamp_to_utc("2025-01-01 00:00:00") == pd.Timestamp(
        "2024-12-31 23:00", tz="UTC"
    )
    assert nve_file_stamp_to_utc(datetime(2025, 7, 1, 12, 0)) == pd.Timestamp(
        "2025-07-01 11:00", tz="UTC"
    )


def test_summer_and_winter_get_the_same_one_hour():
    """The file does not follow summer time, so July is one hour off, not two."""
    winter = nve_file_stamp_to_utc("2025-01-15 10:00:00")
    summer = nve_file_stamp_to_utc("2025-07-15 10:00:00")
    assert (winter.hour, summer.hour) == (9, 9)


def test_a_spring_forward_day_keeps_24_distinct_hours():
    """30 March 2025: 02:00 does not exist in Oslo local time, but it is a row of the file."""
    day = pd.date_range("2025-03-30 00:00", periods=24, freq="h")
    utc = [nve_file_stamp_to_utc(t) for t in day]
    assert len(set(utc)) == 24
    assert utc[0] == pd.Timestamp("2025-03-29 23:00", tz="UTC")
    assert utc[2] == pd.Timestamp("2025-03-30 01:00", tz="UTC")
    assert utc[-1] == pd.Timestamp("2025-03-30 22:00", tz="UTC")


def test_a_stamp_that_carries_its_own_offset_is_only_converted():
    assert nve_file_stamp_to_utc("2025-01-01T00:00:00+00:00") == pd.Timestamp(
        "2025-01-01 00:00", tz="UTC"
    )
    assert nve_file_stamp_to_utc("2025-01-01T00:00:00+02:00") == pd.Timestamp(
        "2024-12-31 22:00", tz="UTC"
    )


@pytest.mark.asyncio
async def test_the_file_import_stores_the_hour_in_utc():
    """The upload path end to end on a two-row sheet: 00:00 and 01:00 in the file are 23:00 and 00:00 UTC."""
    df = pd.DataFrame(
        [
            ["Tid", "Farm A"],  # row 0: unit codes sit in this row
            ["", ""],  # row 1: second header row
            [pd.Timestamp("2025-01-01 00:00"), 1.5],
            [pd.Timestamp("2025-01-01 01:00"), 2.5],
        ]
    )
    df.iloc[0, 1] = 20
    unit = type(
        "Unit",
        (),
        {
            "id": 12426,
            "name": "Bessakerfjellet",
            "windfarm_id": 7172,
            "start_date": None,
            "end_date": None,
        },
    )()
    service = FileImportService.__new__(FileImportService)
    records = await service._process_nve_data(
        df,
        {"20": [unit]},
        start_date=datetime(2024, 12, 31, tzinfo=timezone.utc),
        end_date=datetime(2025, 1, 2, tzinfo=timezone.utc),
    )
    starts = sorted(pd.Timestamp(r["period_start"]) for r in records)
    assert starts == [
        pd.Timestamp("2024-12-31 23:00", tz="UTC"),
        pd.Timestamp("2025-01-01 00:00", tz="UTC"),
    ]
