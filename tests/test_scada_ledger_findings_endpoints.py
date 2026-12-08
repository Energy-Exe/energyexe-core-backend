"""/scada/ledger/findings: the read rule, the draft guard, and that nothing about it can fail (the service runs
for real over a scripted session; the SQL itself is covered by test_scada_ledger_findings_postgres.py).

Fixtures: the cause-findings samples and JSON Schemas, copied unchanged from energyexe-scada-pipeline
``docs/reference/cause-findings-format/`` (tests/fixtures/cause_findings/README.md).
"""

import copy
import json
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from app.api.v1.endpoints import scada_ledger as endpoint_module
from app.core.config import Settings
from app.core.deps import get_db
from app.core.scada_access import get_ledger_reader
from app.services import scada_ledger_finding_service as service_module
from app.services.scada_ledger_service import ScadaLedgerService

PREFIX = "/scada/ledger"
FIXTURES = Path(__file__).parent / "fixtures" / "cause_findings"
PARAMS = {"farm": "raggovidda", "asset": "RG2"}
KIND = {"causes": "cause", "actions": "action", "turbines": "turbine"}


def sample(build: str = "rg2-d") -> dict:
    return json.loads((FIXTURES / build / "document.json").read_text())


def stored(doc: dict, *, wording_status: str | None = None) -> tuple[dict, list[dict]]:
    """A document as the pipeline's publisher stores it: one statement row, one row per record in order."""
    records = [r for name in ("causes", "actions", "turbines") for r in doc["records"][name]]
    draft = any(r["wording_status"] != "APPROVED" for r in records + [doc["statement"]])
    statement = {
        "run_id": doc["ledger_run_id"],
        "register_run_id": doc["register_run_id"],
        "format": doc["format"],
        "currency": doc["currency"],
        "wording_status": wording_status or ("DRAFT" if draft else "APPROVED"),
        "periods_json": json.dumps(doc["periods"]),
        "statement_json": json.dumps(doc["statement"]),
    }
    rows = [
        {
            "kind": r["kind"],
            "run_id": doc["ledger_run_id"],
            "position": i,
            "record_json": json.dumps(r),
        }
        for i, r in enumerate(records)
    ]
    return statement, rows


class _Row:
    def __init__(self, mapping):
        self._mapping = mapping


class _Result(list):
    def scalar(self):
        return self[0]


class _Session:
    """Answers the service's three statements from what a database would hold."""

    def __init__(self, statement=None, rows=(), tables=2, fail_on=None):
        self.statement, self.rows, self.tables, self.fail_on = (
            statement,
            list(rows),
            tables,
            fail_on,
        )
        self.seen = []

    async def rollback(self):
        self.seen.append("ROLLBACK")

    async def execute(self, sql, params=None):
        sql = str(sql)
        self.seen.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("relation does not exist")
        if "information_schema" in sql:
            return _Result([self.tables])
        if "opportunity_ledger_statement" in sql:
            return _Result([_Row(self.statement)] if self.statement else [])
        if "opportunity_ledger_finding" in sql:
            hits = [r for r in self.rows if r["run_id"] == params["run_id"]]
            return _Result(_Row(r) for r in sorted(hits, key=lambda r: r["position"]))
        raise AssertionError(f"unexpected statement: {sql}")


class _User:
    id = 42
    is_active = True

    def __init__(self, staff=True):
        self.is_superuser = self.is_internal = staff


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setattr(service_module, "_tables_seen", False)
    s = Settings(SCADA_LEDGER_ENABLED=True)
    monkeypatch.setattr(endpoint_module, "get_settings", lambda: s)

    async def _present(_db):
        return True

    monkeypatch.setattr(service_module, "scada_ledger_present", _present)


def serve(monkeypatch, session, *, current="sample-rg2-d", staff=True):
    """The route's JSON for a session, with the ledger's current run id as given (None: no current ledger)."""

    async def _current(self, farm, asset):
        return {"run_id": current} if current else None

    monkeypatch.setattr(ScadaLedgerService, "current", _current)
    app = FastAPI()
    app.include_router(endpoint_module.router, prefix=PREFIX)

    async def _db():
        yield session

    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_ledger_reader] = lambda: _User(staff)
    with TestClient(app) as c:
        r = c.get(f"{PREFIX}/findings", params=PARAMS)
    assert r.status_code == 200, r.text
    return r.json()


NONE = {"status": "none", "ledger_run_id": None, "document": None}


def _validator() -> Draft202012Validator:
    schemas = {
        name: json.loads((FIXTURES / f"{name}.schema.json").read_text())
        for name in ("record", "statement", "document")
    }
    registry = Registry().with_resources(
        (s["$id"], Resource.from_contents(s)) for s in schemas.values()
    )
    return Draft202012Validator(schemas["document"], registry=registry)


@pytest.mark.parametrize("build", ["rg2-d", "hot-d"])
def test_the_document_comes_back_as_it_was_written_and_follows_the_schemas(monkeypatch, build):
    doc = sample(build)
    doc.update(farm=PARAMS["farm"], asset_code=PARAMS["asset"])  # the route's own farm and asset
    body = serve(monkeypatch, _Session(*stored(doc)), current=doc["ledger_run_id"])
    assert body["status"] == "ok" and body["ledger_run_id"] == doc["ledger_run_id"]
    assert body["document"] == doc  # every field of every record, through the response model
    assert not list(_validator().iter_errors(body["document"]))
    assert {k: len(v) for k, v in body["document"]["records"].items()} == {
        k: len(v) for k, v in doc["records"].items()
    }


def test_nothing_is_served_for_another_ledger_run(monkeypatch):
    statement, rows = stored(sample())
    assert serve(monkeypatch, _Session(statement, rows), current="rg2-d-a-newer-run") == NONE
    assert serve(monkeypatch, _Session(statement, rows), current=None) == NONE  # no current ledger


def test_nothing_is_served_without_a_statement_or_without_rows_for_the_run(monkeypatch):
    statement, rows = stored(sample())
    assert serve(monkeypatch, _Session(None, rows)) == NONE
    assert serve(monkeypatch, _Session(statement, [])) == NONE
    older = [{**r, "run_id": "an-older-run"} for r in rows]
    assert serve(monkeypatch, _Session(statement, older)) == NONE


def test_draft_wording_is_served_to_internal_staff_only(monkeypatch):
    statement, rows = stored(sample())
    assert statement["wording_status"] == "DRAFT"  # every sample text is a draft today
    assert serve(monkeypatch, _Session(statement, rows), staff=True)["status"] == "ok"
    assert serve(monkeypatch, _Session(statement, rows), staff=False) == NONE
    approved = copy.deepcopy(sample())
    for r in [x for rs in approved["records"].values() for x in rs] + [approved["statement"]]:
        r["wording_status"] = "APPROVED"
    statement, rows = stored(approved)
    assert statement["wording_status"] == "APPROVED"
    assert serve(monkeypatch, _Session(statement, rows), staff=False)["status"] == "ok"


def test_absent_tables_another_format_and_any_fault_all_answer_none(monkeypatch):
    statement, rows = stored(sample())
    assert serve(monkeypatch, _Session(statement, rows, tables=0)) == NONE
    assert serve(monkeypatch, _Session({**statement, "format": "cause-findings/9"}, rows)) == NONE
    for broken in (
        "opportunity_ledger_statement",
        "opportunity_ledger_finding",
        "information_schema",
    ):
        assert serve(monkeypatch, _Session(statement, rows, fail_on=broken)) == NONE
    corrupt = [dict(rows[0], record_json="{not json"), *rows[1:]]
    assert serve(monkeypatch, _Session(statement, corrupt)) == NONE

    async def _boom(self, farm, asset):
        raise RuntimeError("the ledger tables are gone")

    monkeypatch.setattr(ScadaLedgerService, "current", _boom)
    app = FastAPI()
    app.include_router(endpoint_module.router, prefix=PREFIX)

    async def _db():
        yield _Session(statement, rows)

    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_ledger_reader] = lambda: _User()
    with TestClient(app) as c:
        assert c.get(f"{PREFIX}/findings", params=PARAMS).json() == NONE


def test_tables_seen_once_are_remembered_and_a_fault_forgets_them(monkeypatch):
    statement, rows = stored(sample())
    session = _Session(statement, rows)
    serve(monkeypatch, session)
    serve(monkeypatch, session)
    assert sum("information_schema" in s for s in session.seen) == 1
    broken = _Session(statement, rows, fail_on="opportunity_ledger_statement")
    assert serve(monkeypatch, broken) == NONE and service_module._tables_seen is False
    assert broken.seen[-1] == "ROLLBACK"  # the session is handed back clean
    again = _Session(statement, rows)
    assert serve(monkeypatch, again)["status"] == "ok"
    assert sum("information_schema" in s for s in again.seen) == 1


def test_the_off_switch_the_login_and_bad_queries(monkeypatch):
    app = FastAPI()
    app.include_router(endpoint_module.router, prefix=PREFIX)
    with TestClient(app) as c:
        assert c.get(f"{PREFIX}/findings", params=PARAMS).status_code in (401, 403)
    app.dependency_overrides[get_ledger_reader] = lambda: _User()

    async def _db():
        yield _Session()

    app.dependency_overrides[get_db] = _db
    with TestClient(app) as c:
        assert c.get(f"{PREFIX}/findings", params={"farm": "raggovidda"}).status_code == 422
        assert (
            c.get(f"{PREFIX}/findings", params={"farm": "Bad", "asset": "RG2"}).status_code == 422
        )
        off = Settings(SCADA_LEDGER_ENABLED=False)
        monkeypatch.setattr(endpoint_module, "get_settings", lambda: off)
        assert c.get(f"{PREFIX}/findings", params=PARAMS).status_code == 503


def test_the_figures_route_does_not_touch_the_findings_service(monkeypatch):
    """The ledger route's own code path never calls into the findings service (a fault there cannot reach it)."""
    import inspect

    src = inspect.getsource(endpoint_module.get_ledger) + inspect.getsource(
        endpoint_module.list_ledger_assets
    )
    assert "Finding" not in src
    import app.services.scada_ledger_service as ledger_service

    assert "finding_service" not in inspect.getsource(ledger_service).replace(
        "scada_finding_service", ""
    )
