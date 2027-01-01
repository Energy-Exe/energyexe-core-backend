"""Predictive Signals (EPR-241): the signals read and the per-person seen record.

The signals themselves come from Postgres-only ``scada.*`` SQL the SQLite suite cannot run, so the shaping and the
seen logic are tested as pure functions, the seen table through the ORM on the test database, and the two routes
on a minimal app with the SQL reads replaced.
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.api.v1.endpoints import scada_opportunities as endpoint_module
from app.core.deps import get_current_active_user, get_db
from app.models.scada_signal_seen import VISIT_MARKER, ScadaSignalSeen
from app.services.scada_signal_service import (
    ScadaSignalService,
    shape_signals,
    signal_code,
    turbine_order,
    with_seen,
)

FARM, ASSET = "bjorkhojden", "BJK"
GEARBOX = "DIAG_01|T07|diag_thermal_by_component:gbx_brg_hs_gen"
ALARM = "DIAG_33|T01|diag33_alarm_recurrence:113033"


def _row(key, status="RISING", **extra):
    turbine, check = key.split("|", 2)[1:]
    return {
        "record_key": key,
        "trigger": key.split("|")[0],
        "name": "A check",
        "cls": "ALERT",
        "status": status,
        "resolved": None,
        "issue": "What is seen.",
        "scope_id": f"{turbine}|{check}",
        "turbine": turbine,
        "component": None,
        "component_text": None,
        "register_id": 7,
        "range_lo": None,
        "range_hi": None,
        "lifecycle_status": None,
        **extra,
    }


# ---------- pure shaping ----------


def test_the_check_is_what_follows_the_turbine_in_the_scope_id():
    assert signal_code("T07|diag_thermal_by_component:gbx_brg_hs_gen") == (
        "diag_thermal_by_component:gbx_brg_hs_gen"
    )
    assert signal_code("T06|det_aux_gb_grease") == "det_aux_gb_grease"
    assert signal_code("T06") is None
    assert signal_code(None) is None


def test_turbines_sort_by_their_number_not_their_text():
    ids = ["T10", "T2", "WTG-11", "T01", "MET", "WTG-9"]
    assert sorted(ids, key=turbine_order) == ["MET", "T01", "T2", "T10", "WTG-9", "WTG-11"]


def test_a_record_matching_two_register_rows_is_listed_once():
    rows = [_row(GEARBOX, register_id=3), _row(GEARBOX, register_id=9), _row(ALARM)]
    out = shape_signals(rows)
    assert [r["record_key"] for r in out] == [GEARBOX, ALARM]
    assert out[0]["register_id"] == 3
    assert out[0]["code"] == "diag_thermal_by_component:gbx_brg_hs_gen"
    assert out[0]["resolved"] is False and "scope_id" not in out[0]


def test_a_first_visit_lists_nothing_as_new():
    items, first = with_seen(shape_signals([_row(GEARBOX), _row(ALARM, "HIGH_ACTIVE")]), {})
    assert first is True
    assert [(i["seen"], i["seen_status"]) for i in items] == [
        (True, "RISING"),
        (True, "HIGH_ACTIVE"),
    ]


def test_later_visits_tell_new_from_seen_and_carry_the_status_seen():
    seen = {VISIT_MARKER: None, GEARBOX: "DRIFTING_UP"}
    items, first = with_seen(shape_signals([_row(GEARBOX), _row(ALARM)]), seen)
    assert first is False
    by = {i["record_key"]: i for i in items}
    assert (by[GEARBOX]["seen"], by[GEARBOX]["seen_status"]) == (True, "DRIFTING_UP")
    assert (by[ALARM]["seen"], by[ALARM]["seen_status"]) == (False, None)


def test_a_visit_to_a_farm_with_no_signals_still_counts_as_a_visit():
    # only the marker was written then; a signal that appears later is new
    items, first = with_seen(shape_signals([_row(ALARM)]), {VISIT_MARKER: None})
    assert first is False and items[0]["seen"] is False


# ---------- the seen table ----------


@pytest.fixture
async def seen_session(test_engine, test_session):
    async with test_engine.begin() as connection:
        await connection.run_sync(ScadaSignalSeen.__table__.create, checkfirst=True)
    yield test_session
    async with test_engine.begin() as connection:
        await connection.run_sync(ScadaSignalSeen.__table__.drop, checkfirst=True)


async def test_marking_writes_the_status_and_the_visit_marker(seen_session):
    service = ScadaSignalService(seen_session)
    assert await service.seen(1, FARM, ASSET) == {}
    assert await service.mark_seen(1, FARM, ASSET, {GEARBOX: "RISING", ALARM: None}) == 2
    assert await service.seen(1, FARM, ASSET) == {
        VISIT_MARKER: None,
        GEARBOX: "RISING",
        ALARM: None,
    }


async def test_marking_again_updates_the_status_without_a_second_row(seen_session):
    service = ScadaSignalService(seen_session)
    await service.mark_seen(1, FARM, ASSET, {GEARBOX: "RISING"})
    await service.mark_seen(1, FARM, ASSET, {GEARBOX: "HIGH_VS_FLEET"})
    rows = (await seen_session.execute(select(ScadaSignalSeen))).scalars().all()
    assert sorted((r.record_key, r.status) for r in rows) == [
        (VISIT_MARKER, None),
        (GEARBOX, "HIGH_VS_FLEET"),
    ]


async def test_the_record_is_per_person_and_per_asset(seen_session):
    service = ScadaSignalService(seen_session)
    await service.mark_seen(1, FARM, ASSET, {GEARBOX: "RISING"})
    assert await service.seen(2, FARM, ASSET) == {}
    assert await service.seen(1, FARM, "OTHER") == {}
    assert await service.seen(1, "raggovidda", ASSET) == {}


async def test_a_visit_with_nothing_to_mark_writes_only_the_marker(seen_session):
    service = ScadaSignalService(seen_session)
    assert await service.mark_seen(1, FARM, ASSET, {}) == 0
    assert await service.seen(1, FARM, ASSET) == {VISIT_MARKER: None}


# ---------- the routes ----------


class _FakeUser:
    id = 42
    role = "client"
    is_active = True
    is_superuser = True
    is_internal = False
    first_name = "Ada"
    last_name = "Lovelace"
    username = "admin"
    email = "admin@energyexe.com"


@pytest.fixture
def routes(monkeypatch):
    """A minimal app with the Postgres reads replaced; ``state`` holds what the fake database has."""
    state = {"seen": {}, "marked": [], "records": [_row(GEARBOX), _row(ALARM, "HIGH_ACTIVE")]}

    async def _present(_db):
        return True

    async def _scoped(_db, _user, farm, asset):
        return None, asset or ASSET

    async def _records(self, farm, asset):
        return shape_signals(state["records"])

    async def _run(self, farm, asset):
        return {
            "currency": "SEK",
            "run_id": "run-1",
            "window_start_year": 2022,
            "window_end_year": 2024,
        }

    async def _turbines(self, farm, asset):
        return ["T01", "T04", "T07"]

    async def _statuses(self, farm, asset):
        return {r["record_key"]: r["status"] for r in state["records"]}

    async def _seen(self, user_id, farm, asset):
        return dict(state["seen"])

    async def _mark(self, user_id, farm, asset, statuses):
        state["marked"].append((user_id, farm, asset, dict(statuses)))
        state["seen"] = {VISIT_MARKER: None, **state["seen"], **statuses}
        return len(statuses)

    monkeypatch.setattr(endpoint_module, "scada_records_present", _present)
    monkeypatch.setattr(endpoint_module, "_scoped", _scoped)
    monkeypatch.setattr(ScadaSignalService, "records", _records)
    monkeypatch.setattr(ScadaSignalService, "run", _run)
    monkeypatch.setattr(ScadaSignalService, "turbines", _turbines)
    monkeypatch.setattr(ScadaSignalService, "statuses", _statuses)
    monkeypatch.setattr(ScadaSignalService, "seen", _seen)
    monkeypatch.setattr(ScadaSignalService, "mark_seen", _mark)

    app = FastAPI()
    app.include_router(endpoint_module.router, prefix="/scada/opportunities")

    async def _db():
        yield None

    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_current_active_user] = lambda: _FakeUser()
    with TestClient(app) as c:
        yield c, state
    app.dependency_overrides.clear()


def test_the_signals_route_is_not_taken_for_a_register_id(routes):
    client, _ = routes
    resp = client.get("/scada/opportunities/signals", params={"farm": FARM})
    assert resp.status_code == 200
    body = resp.json()
    assert body["first_visit"] is True and body["currency"] == "SEK"
    assert body["asset_code"] == ASSET and body["window_end_year"] == 2024
    assert [i["record_key"] for i in body["items"]] == [GEARBOX, ALARM]
    assert body["items"][0]["turbine"] == "T07"
    assert body["turbines"] == ["T01", "T04", "T07"]
    assert all(i["seen"] for i in body["items"])


def test_recording_everything_then_reading_shows_nothing_new(routes):
    client, state = routes
    resp = client.put(
        "/scada/opportunities/signals/seen", params={"farm": FARM}, json={"all": True}
    )
    assert resp.status_code == 200 and resp.json() == {"marked": 2}
    assert state["marked"] == [(42, FARM, ASSET, {GEARBOX: "RISING", ALARM: "HIGH_ACTIVE"})]

    state["records"].append(_row("DET02|T04|det02_err_com", "HIGH_ACTIVE"))
    state["records"][0]["status"] = "HIGH_VS_FLEET"
    body = client.get("/scada/opportunities/signals", params={"farm": FARM}).json()
    assert body["first_visit"] is False
    by = {i["record_key"]: i for i in body["items"]}
    assert by["DET02|T04|det02_err_com"]["seen"] is False
    # the status it had when seen travels with it; whether that reads as a change is the page's business
    assert (by[GEARBOX]["status"], by[GEARBOX]["seen_status"]) == ("HIGH_VS_FLEET", "RISING")
    assert (by[ALARM]["seen"], by[ALARM]["seen_status"]) == (True, "HIGH_ACTIVE")


def test_the_status_recorded_is_todays_and_unknown_keys_are_ignored(routes):
    client, state = routes
    resp = client.put(
        "/scada/opportunities/signals/seen",
        params={"farm": FARM},
        json={"record_keys": [ALARM, "NOT|A|signal"]},
    )
    assert resp.json() == {"marked": 1}
    assert state["marked"] == [(42, FARM, ASSET, {ALARM: "HIGH_ACTIVE"})]
