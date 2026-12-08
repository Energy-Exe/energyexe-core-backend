"""What the Elexon client sends, and how a rejected request is reported.

In November 2026 Elexon renamed the date filters of the generation endpoint
(B1610 stream): ``from``/``to`` started returning HTTP 400. The client turned
that 400 into an empty table and the nightly job reported "0 records imported"
for 26 nights without saying why. These tests pin the request we send and make
sure the reason travels from the client to the job's error text.

No network: ``httpx.AsyncClient`` is replaced by a fake.
"""

import importlib.util
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from app.services import elexon_client
from app.services.elexon_client import ElexonClient, error_texts

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = REPO_ROOT / "scripts" / "seeds"

START = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
END = datetime(2026, 11, 27, 23, 59, 59, tzinfo=timezone.utc)

REJECTION = (
    '{"title":"One or more validation errors occurred.","status":400,'
    '"errors":{"":["Either the Settlement Date fields or the Publish Date fields must be set."]}}'
)


class _Response:
    def __init__(self, status_code=200, payload=None, text=""):
        self.status_code = status_code
        self._payload = payload if payload is not None else []
        self.text = text

    def json(self):
        return self._payload


def _fake_httpx(monkeypatch, response):
    """Replace httpx.AsyncClient; returns the list of (url, params) it was called with."""
    calls = []

    class _FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def get(self, url, headers=None, params=None):
            calls.append((url, params))
            return response

    monkeypatch.setattr(elexon_client.httpx, "AsyncClient", _FakeAsyncClient)
    return calls


def _param_names(params):
    if isinstance(params, dict):
        return list(params)
    return [name for name, _value in params or []]


def _load_script(relative_path, name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / relative_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --- the request -------------------------------------------------------------


@pytest.mark.parametrize("bm_units", [["T_MOWEO-1", "T_HOWAO-1"], None])
async def test_generation_request_uses_the_settlement_date_filters(monkeypatch, bm_units):
    calls = _fake_httpx(monkeypatch, _Response(200, []))

    await ElexonClient(api_key="x").fetch_physical_data(start=START, end=END, bm_units=bm_units)

    ((url, params),) = calls
    assert url.endswith("/datasets/B1610/stream")
    names = _param_names(params)
    assert "settlementDateFrom" in names and "settlementDateTo" in names
    # The old names are what Elexon rejects.
    assert "from" not in names and "to" not in names
    values = (
        dict(params) if isinstance(params, dict) else {k: v for k, v in params if k != "bmUnit"}
    )
    assert values["settlementDateFrom"] == "2026-11-27T00:00Z"
    assert values["settlementDateTo"] == "2026-11-27T23:59Z"
    if bm_units:
        assert [v for k, v in params if k == "bmUnit"] == bm_units


async def test_price_request_keeps_from_and_to(monkeypatch):
    """The market index (MID) endpoint was not renamed: it still requires from/to."""
    calls = _fake_httpx(monkeypatch, _Response(200, []))

    await ElexonClient(api_key="x").fetch_market_index_prices(start=START, end=END)

    ((url, params),) = calls
    assert url.endswith("/datasets/MID/stream")
    assert set(_param_names(params)) == {"from", "to"}


# --- a rejected request is not "no data" ---------------------------------------


async def test_rejected_generation_request_carries_the_reason(monkeypatch):
    _fake_httpx(monkeypatch, _Response(400, text=REJECTION))

    df, metadata = await ElexonClient(api_key="x").fetch_physical_data(
        start=START, end=END, bm_units=["T_MOWEO-1"]
    )

    assert df.empty
    assert metadata["success"] is False
    (reason,) = error_texts(metadata)
    assert "400" in reason and "Settlement Date fields" in reason


async def test_rejected_price_request_carries_the_reason(monkeypatch):
    _fake_httpx(monkeypatch, _Response(400, text=REJECTION))

    df, metadata = await ElexonClient(api_key="x").fetch_market_index_prices(start=START, end=END)

    assert df.empty
    (reason,) = error_texts(metadata)
    assert "400" in reason


async def test_rejected_curtailment_request_carries_the_reason(monkeypatch):
    _fake_httpx(monkeypatch, _Response(400, text=REJECTION))

    df, metadata = await ElexonClient(api_key="x").fetch_acceptance_volumes(
        settlement_date=date(2026, 11, 27), bid_offer="bid", bm_units=["T_MOWEO-1"]
    )

    assert df.empty
    (reason,) = error_texts(metadata)
    assert "400" in reason


async def test_a_day_with_no_curtailment_is_not_an_error(monkeypatch):
    """HTTP 200 with an empty list is Elexon's genuine "nothing that day"."""
    _fake_httpx(monkeypatch, _Response(200, {"metadata": {"datasets": ["BOAV"]}, "data": []}))

    df, metadata = await ElexonClient(api_key="x").fetch_acceptance_volumes(
        settlement_date=date(2026, 11, 27), bid_offer="bid", bm_units=["T_MOWEO-1"]
    )

    assert df.empty
    assert error_texts(metadata) == []


def test_error_texts_reads_every_shape_the_client_writes():
    assert error_texts(None) == []
    assert error_texts({"errors": []}) == []
    assert error_texts({"errors": [{"error": "Elexon API error: 400 - x"}]}) == [
        "Elexon API error: 400 - x"
    ]
    assert error_texts({"errors": [{"general": "timed out"}, "plain text"]}) == [
        "timed out",
        "plain text",
    ]


# --- the scripts' stderr text (what the job row and the Lambda log show) -------


def test_generation_script_says_why_nothing_was_imported():
    script = _load_script("raw_generation_data/elexon/import_from_api.py", "elexon_import_from_api")
    reason = "Elexon API error: 400 - Either the Settlement Date fields ..."

    message = script.zero_records_message(
        [{"errors": [reason]}, {"errors": [reason]}, {"errors": []}]
    )

    assert "0 records imported" in message
    assert message.count(reason) == 1  # the same rejection on every chunk is listed once
    assert script.zero_records_message([{"errors": []}]).strip().endswith("failing job")


def test_price_script_says_why_nothing_was_imported():
    script = _load_script("power_prices/elexon/import_elexon_prices.py", "elexon_import_prices")

    message = script.zero_records_message([{"errors": ["Elexon MID API error: 400 - x"]}])

    assert "0 price records imported" in message
    assert "Elexon MID API error: 400 - x" in message


def test_curtailment_script_lists_the_failed_fetches():
    script = _load_script(
        "raw_generation_data/elexon/import_acceptance_volumes.py", "elexon_import_boav"
    )
    failures = [f"2026-11-{day:02d} bid: Elexon BOAV API error: 400 - x" for day in range(1, 8)]

    message = script.errors_message(failures)

    assert "7 BOAV fetch(es) failed" in message
    assert failures[0] in message and failures[4] in message
    assert failures[5] not in message and "(+2 more)" in message
