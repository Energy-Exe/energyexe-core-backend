"""The value-ledger document builder: each pipeline sample's two tables give its document (within 1e-6), the
sums hold (format rules R2-R5) and the document fits the response model."""

import csv
import json
from pathlib import Path

import pytest

from app.schemas.scada_ledger import LedgerDocument
from app.services.scada_ledger_service import build_document, status_keys

SAMPLES = Path(__file__).resolve().parent / "fixtures" / "value_ledger"
BUILDS = ("hot-b", "rg2-b", "hot-c", "hot-d", "rg2-d")


def sample(build: str):
    """(cause rows, run row, document) of one sample, the rows typed as the database returns them."""
    d = SAMPLES / build
    with (d / "cause_rows.csv").open(newline="") as f:
        rows = [
            {
                **r,
                "year": int(r["year"]),
                "value": float(r["value"]),
                "claimed_mwh": float(r["claimed_mwh"]) if r["claimed_mwh"] else None,
                "claims": int(r["claims"]) if r["claims"] else None,
                "summed": r["summed"] == "true",
            }
            for r in csv.DictReader(f)
        ]
    return (
        rows,
        json.loads((d / "run_row.json").read_text()),
        json.loads((d / "document.json").read_text()),
    )


def close(a, b) -> bool:
    """Equal, numbers within 1e-6."""
    if isinstance(a, dict):
        return isinstance(b, dict) and a.keys() == b.keys() and all(close(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return isinstance(b, list) and len(a) == len(b) and all(map(close, a, b))
    if isinstance(a, float) or isinstance(b, float):
        return a is not None and b is not None and abs(a - b) <= 1e-6
    return a == b


@pytest.mark.parametrize("build", BUILDS)
def test_the_builder_gives_the_sample_document(build):
    rows, run, doc = sample(build)
    assert close(build_document(rows, run), doc)


@pytest.mark.parametrize("build", BUILDS)
def test_the_document_adds_up(build):
    rows, run, _ = sample(build)
    doc = build_document(rows, run)
    years, head = run["years"], run["headline_year"]
    summed = {c["code"]: c["summed"] for c in run["catalog"]["causes"]}
    assert sum(r["value"] for r in rows if r["summed"]) / years == pytest.approx(
        head, abs=1.0
    )  # R2
    assert sum(r["value_year"] for r in doc["by_cause"] if summed[r["cause"]]) == pytest.approx(
        head, abs=1.0
    )  # R3
    assert sum(r["value"] for r in doc["by_year"]) == pytest.approx(
        sum(r["value"] for r in rows), abs=0.01
    )  # R4
    turbines = sum(r["value"] for r in rows if r["turbine"] != "FLEET")
    assert sum(r["value_year"] for r in doc["by_turbine"]) * years == pytest.approx(
        turbines, abs=0.01
    )  # R5
    assert "catalog" not in doc["run"] and doc["causes"] == run["catalog"]["causes"]


def with_kept_defaults(doc):
    """The document as the response model returns it: kept energy null where the rows carry none."""
    keys = {"by_cause": "kept_mwh_year", "by_year": "kept_mwh", "by_turbine": "kept_mwh_year"}
    return {**doc, **{p: [{**r, k: r.get(k)} for r in doc[p]] for p, k in keys.items()}}


@pytest.mark.parametrize("build", BUILDS)
def test_the_document_fits_the_response_model(build):
    _, _, doc = sample(build)
    assert close(LedgerDocument.model_validate(doc).model_dump(), with_kept_defaults(doc))


def test_status_keys_are_the_catalogs():
    _, run, _ = sample("rg2-b")
    keys = status_keys(run["catalog"])
    assert (
        "MKT_02",
        "FLEET",
        "RECOVERABLE",
    ) in keys  # a company-wide line keeps the register's key
    assert all(scope == "FLEET" or scope.startswith("VL:") for _, scope, _ in keys)


def test_the_default_build_d_shows_degradation_but_does_not_add_it():
    """D, the default from rollout Stage 6: degradation is listed (summed false) and the headline leaves it out."""
    for build, headline in (("hot-d", 866371.19), ("rg2-d", 1059084.95)):
        rows, run, doc = sample(build)
        assert round(run["headline_year"], 2) == headline
        deg = [r for r in rows if r["cause"].endswith(":degradation")]
        assert deg and not any(r["summed"] for r in deg)


def test_kept_energy_is_given_when_the_rows_carry_it():
    rows, run, doc = sample("rg2-b")
    assert not any(k.startswith("kept") for r in build_document(rows, run)["by_cause"] for k in r)
    with_kept = [{**r, "kept_mwh": None if r["turbine"] == "FLEET" else 2.0} for r in rows]
    got = build_document(with_kept, run)
    LedgerDocument.model_validate(got)
    n = sum(1 for r in rows if r["turbine"] != "FLEET")
    assert sum(r["kept_mwh_year"] or 0 for r in got["by_cause"]) * run["years"] == pytest.approx(
        2.0 * n
    )
    assert sum(r["kept_mwh"] or 0 for r in got["by_year"]) == pytest.approx(2.0 * n)
    assert sum(r["kept_mwh_year"] for r in got["by_turbine"]) * run["years"] == pytest.approx(
        2.0 * n
    )
    fleet = {r["cause"] for r in rows if r["turbine"] == "FLEET"}
    assert fleet and all(r["kept_mwh_year"] is None for r in got["by_cause"] if r["cause"] in fleet)
    # the value side is untouched
    assert close(
        [{k: v for k, v in r.items() if k != "kept_mwh_year"} for r in got["by_cause"]],
        doc["by_cause"],
    )
