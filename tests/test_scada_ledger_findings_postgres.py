"""The cause-findings route against an ISOLATED PostgreSQL (never the shared staging DB): the SQL, the read rule,
and that a fault in the findings tables leaves the figures route's answer exactly as it was.

Skipped unless ``SCADA_LEDGER_PG_TEST_URL`` names a loopback database whose name ends in ``_test``
(see tests/test_scada_ledger_postgres.py). Goes through the HTTP client, so the response model is in the path.
"""

import datetime as dt
import json

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text

from app.api.v1.endpoints import scada_ledger as endpoint_module
from app.core.config import Settings
from app.core.deps import get_db
from app.core.scada_access import get_ledger_reader
from app.services import scada_ledger_finding_service as finding_module
from app.services.scada_ledger_service import JSON_FIELDS
from tests.test_scada_ledger_findings_endpoints import _User, sample, stored
from tests.test_scada_ledger_postgres import (  # noqa: F401  (db is the fixture)
    LEDGER_DDL,
    URL,
    _exec,
    _set_register_run,
    db,
)

pytestmark = pytest.mark.skipif(
    not URL, reason="SCADA_LEDGER_PG_TEST_URL not set (isolated Postgres only)"
)

# as the pipeline's cause-findings migration creates them
FINDINGS_DDL = """
CREATE TABLE scada.opportunity_ledger_finding (
    farm varchar(64), asset_code varchar(16), kind varchar(16), record_key varchar(128),
    run_id varchar(64) NOT NULL, position integer NOT NULL, cause varchar(96), period varchar(8),
    turbine varchar(16), state varchar(16), value double precision, tier varchar(16),
    wording_status varchar(16) NOT NULL, record_json text NOT NULL,
    pipeline_version varchar(16) NOT NULL, computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (farm, asset_code, kind, record_key));
CREATE TABLE scada.opportunity_ledger_statement (
    farm varchar(64), asset_code varchar(16), run_id varchar(64) NOT NULL, register_run_id varchar(64) NOT NULL,
    format varchar(32) NOT NULL, currency varchar(3) NOT NULL, value_lost_year double precision NOT NULL,
    gains_year double precision NOT NULL, net_year double precision NOT NULL, wording_status varchar(16) NOT NULL,
    periods_json text NOT NULL, statement_json text NOT NULL,
    pipeline_version varchar(16) NOT NULL, computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (farm, asset_code))
"""
FIXTURES = __import__("pathlib").Path(__file__).parent / "fixtures" / "value_ledger"
FARM, ASSET = "raggovidda", "RG2"
PARAMS = {"farm": FARM, "asset": ASSET}


async def _ledger(session, run_id=None):
    """The ledger tables with the rg2-d sample's run row and one cause row (enough for the read rule)."""
    run = json.loads((FIXTURES / "rg2-d" / "run_row.json").read_text())
    run["run_id"] = run_id or run["run_id"]
    await _exec(await session.connection(), LEDGER_DDL)
    row = {k: json.dumps(v) if k in JSON_FIELDS else v for k, v in run.items()}
    for k in ("window_from", "window_to"):
        row[k] = dt.date.fromisoformat(run[k])
    cols = ", ".join(row)
    await session.execute(
        text(
            f"INSERT INTO scada.opportunity_ledger_run ({cols}, pipeline_version) "
            f"VALUES ({', '.join(':' + k for k in row)}, 't')"
        ),
        row,
    )
    await session.execute(
        text(
            "INSERT INTO scada.opportunity_ledger_cause VALUES (:f, :a, :r, 2025, 'T01', "
            "'2:MKT_03:curtailed', 1.0, NULL, NULL, true, 't')"
        ),
        {"f": FARM, "a": ASSET, "r": run["run_id"]},
    )
    await _set_register_run(session, run["register_run_id"])
    return run


async def _findings(session, doc, *, create=True):
    if create:
        await _exec(await session.connection(), FINDINGS_DDL)
    statement, rows = stored(doc)
    st = doc["statement"]
    await session.execute(
        text("DELETE FROM scada.opportunity_ledger_finding WHERE farm = :f AND asset_code = :a"),
        {"f": FARM, "a": ASSET},
    )
    await session.execute(
        text("DELETE FROM scada.opportunity_ledger_statement WHERE farm = :f AND asset_code = :a"),
        {"f": FARM, "a": ASSET},
    )
    await session.execute(
        text(
            "INSERT INTO scada.opportunity_ledger_statement (farm, asset_code, run_id, register_run_id, format, "
            "currency, value_lost_year, gains_year, net_year, wording_status, periods_json, statement_json, "
            "pipeline_version) VALUES (:farm, :asset, :run_id, :register_run_id, :format, :currency, :lost, "
            ":gains, :net, :wording_status, :periods_json, :statement_json, 't')"
        ),
        {
            **statement,
            "farm": FARM,
            "asset": ASSET,
            "lost": st["value_lost_year"],
            "gains": st["gains_year"],
            "net": st["net_year"],
        },
    )
    for r in rows:
        rec = json.loads(r["record_json"])
        await session.execute(
            text(
                "INSERT INTO scada.opportunity_ledger_finding (farm, asset_code, kind, record_key, run_id, "
                "position, cause, period, turbine, state, value, tier, wording_status, record_json, "
                "pipeline_version) VALUES (:farm, :asset, :kind, :key, :run_id, :position, :cause, :period, "
                ":turbine, :state, :value, :tier, :ws, :record_json, 't')"
            ),
            {
                "farm": FARM,
                "asset": ASSET,
                "kind": r["kind"],
                "key": rec["key"],
                "run_id": r["run_id"],
                "position": r["position"],
                "cause": rec.get("cause"),
                "period": rec.get("period"),
                "turbine": rec.get("turbine"),
                "state": rec.get("state"),
                "value": rec.get("value"),
                "tier": rec.get("tier") or (rec.get("confidence") or {}).get("tier"),
                "ws": rec["wording_status"],
                "record_json": r["record_json"],
            },
        )
    await session.commit()


@pytest.fixture
async def client(db, monkeypatch):  # noqa: F811
    monkeypatch.setattr(finding_module, "_tables_seen", False)
    on = Settings(SCADA_LEDGER_ENABLED=True)
    monkeypatch.setattr(endpoint_module, "get_settings", lambda: on)
    app = FastAPI()
    app.include_router(endpoint_module.router, prefix="/scada/ledger")
    user = {"staff": True}

    async def _db():
        yield db

    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_ledger_reader] = lambda: _User(user["staff"])
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as c:
        c.user = user
        yield c


def _doc():
    doc = sample("rg2-d")
    doc.update(farm=FARM, asset_code=ASSET)
    return doc


async def _get(client, path="findings"):
    r = await client.get(f"/scada/ledger/{path}", params=PARAMS)
    assert r.status_code == 200, r.text
    return r.json()


NONE = {"status": "none", "ledger_run_id": None, "document": None}


async def test_the_published_document_is_returned_record_for_record(db, client):  # noqa: F811
    await _ledger(db)
    doc = _doc()
    await _findings(db, doc)
    body = await _get(client)
    assert body["status"] == "ok" and body["ledger_run_id"] == "sample-rg2-d"
    assert body["document"] == doc


async def test_no_tables_then_no_rows_then_another_run_all_answer_none(db, client):  # noqa: F811
    await _ledger(db)
    assert await _get(client) == NONE  # the findings tables do not exist yet
    await _exec(await db.connection(), FINDINGS_DDL)
    await db.commit()
    assert await _get(client) == NONE  # they exist, and hold nothing for the asset
    await _findings(db, _doc(), create=False)
    assert (await _get(client))["status"] == "ok"  # lit up without a restart
    await db.execute(text("UPDATE scada.opportunity_ledger_run SET run_id = 'rg2-d-republished'"))
    await db.execute(text("UPDATE scada.opportunity_ledger_cause SET run_id = 'rg2-d-republished'"))
    await db.commit()
    assert (
        await _get(client) == NONE
    )  # the ledger was republished; the old text is not shown beside it
    assert (await _get(client, ""))["status"] == "ok"  # and the figures are still served


async def test_a_stale_ledger_serves_no_findings(db, client):  # noqa: F811
    await _ledger(db)
    await _findings(db, _doc())
    await _set_register_run(db, "a-newer-register-run")
    assert await _get(client) == NONE


async def test_a_non_staff_reader_gets_no_draft(db, client):  # noqa: F811
    await _ledger(db)
    await _findings(db, _doc())
    client.user["staff"] = False
    assert await _get(client) == NONE
    await db.execute(
        text("UPDATE scada.opportunity_ledger_statement SET wording_status = 'APPROVED'")
    )
    await db.commit()
    assert (await _get(client))["status"] == "ok"


async def test_a_fault_in_the_findings_never_reaches_the_figures(db, client):  # noqa: F811
    await _ledger(db)
    await _findings(db, _doc())
    figures = await _get(client, "")
    assert figures["status"] == "ok" and (await _get(client))["status"] == "ok"
    await db.execute(
        text(
            "UPDATE scada.opportunity_ledger_finding SET record_json = '{not json' "
            "WHERE record_key = (SELECT MIN(record_key) FROM scada.opportunity_ledger_finding)"
        )
    )
    await db.commit()
    assert await _get(client) == NONE
    assert await _get(client, "") == figures
    await db.execute(text("DROP TABLE scada.opportunity_ledger_finding"))  # under a running backend
    await db.commit()
    assert await _get(client) == NONE
    assert await _get(client, "") == figures
    await db.execute(text("DROP TABLE scada.opportunity_ledger_statement"))
    await db.commit()
    assert await _get(client) == NONE
    assert await _get(client, "") == figures


async def test_tables_dropped_after_they_were_seen_fail_one_read_quietly(db, client):  # noqa: F811
    """The presence check has already said yes, so the read itself fails in the database. The answer is still
    ``none``, the session is usable straight after, and the next read finds the tables absent."""
    await _ledger(db)
    await _findings(db, _doc())
    figures = await _get(client, "")
    assert (await _get(client))["status"] == "ok" and finding_module._tables_seen is True
    await db.execute(text("DROP TABLE scada.opportunity_ledger_statement"))
    await db.commit()
    assert await _get(client) == NONE and finding_module._tables_seen is False
    assert await _get(client, "") == figures  # same session, no aborted transaction left behind
    assert await _get(client) == NONE
