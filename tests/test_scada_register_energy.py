"""Energy behind the register's lines (the Money / Energy view of Value in Play). Pure helpers: the SQLite test
suite cannot run scada.* SQL, so the per-line and per-year finding sums are given as the rows the SQL returns."""

from app.services.scada_opportunity_service import attach_line_energy, fill_year_energy


def _stat(trigger, cls, n, n_energy, mwh, per_year=True):
    return {
        "trigger": trigger,
        "cls": cls,
        "n": n,
        "n_energy": n_energy,
        "mwh": mwh,
        "per_year": per_year,
    }


def _line(trigger, cls="REALIZED", scope="FLEET"):
    return {"trigger": trigger, "cls": cls, "scope": scope}


def test_a_fleet_line_gets_its_findings_energy_per_year():
    items = [_line("OPS_22")]
    attach_line_energy(items, [_stat("OPS_22", "REALIZED", 80, 80, 4562.0)], 4)
    assert items[0]["energy_mwh_year"] == 4562.0 / 4


def test_one_finding_without_energy_leaves_the_line_without_energy():
    # A withheld finding (reserved window) carries no energy: the sum would read low, so none is given.
    items = [_line("MKT_03", "CURTAILMENT")]
    attach_line_energy(items, [_stat("MKT_03", "CURTAILMENT", 231, 189, 41864.0)], 10)
    assert items[0]["energy_mwh_year"] is None


def test_turbine_rows_lines_without_findings_and_other_classes_get_none():
    items = [
        _line("DIAG_33", "ALERT", scope="T01"),
        _line("OPS_01"),
        _line("OPS_22", "CONTEXT"),
    ]
    stats = [_stat("DIAG_33", "ALERT", 3, 3, 9.0), _stat("OPS_22", "REALIZED", 80, 80, 1.0)]
    attach_line_energy(items, stats, 4)
    assert [i["energy_mwh_year"] for i in items] == [None, None, None]


def test_no_record_years_means_no_energy():
    items = [_line("OPS_22")]
    attach_line_energy(items, [_stat("OPS_22", "REALIZED", 80, 80, 4562.0)], None)
    assert items[0]["energy_mwh_year"] is None


def _row(trigger, year, energy=None, cls="REALIZED"):
    return {"trigger": trigger, "cls": cls, "year": year, "energy_mwh": energy}


def test_by_year_rows_are_filled_from_turbine_year_findings():
    rows = [_row("OPS_22", 2021), _row("OPS_22", 2022), _row("OPS_28", 2021)]
    stats = [
        _stat("OPS_22", "REALIZED", 80, 80, 2557.0),
        _stat("OPS_28", "REALIZED", 80, 80, 4704.0),
    ]
    years = [
        {"trigger": "OPS_22", "cls": "REALIZED", "year": 2021, "mwh": 905.0},
        {"trigger": "OPS_22", "cls": "REALIZED", "year": 2022, "mwh": 1652.0},
        {"trigger": "OPS_28", "cls": "REALIZED", "year": 2021, "mwh": 0.0},
    ]
    fill_year_energy(rows, stats, years)
    assert [r["energy_mwh"] for r in rows] == [905.0, 1652.0, 0.0]


def test_by_year_keeps_pipeline_energy_and_skips_lines_not_split_by_year():
    rows = [_row("OPS_01", 2020, energy=120.0), _row("OPS_12", 2020), _row("OPS_22", 2023)]
    stats = [
        _stat("OPS_01", "REALIZED", 5, 5, 999.0),
        _stat(
            "OPS_12", "REALIZED", 15, 15, 3190.0, per_year=False
        ),  # one finding per turbine, whole record
        _stat("OPS_22", "REALIZED", 80, 80, 10.0),
    ]
    years = [
        {"trigger": "OPS_01", "cls": "REALIZED", "year": 2020, "mwh": 5.0},
        {"trigger": "OPS_12", "cls": "REALIZED", "year": 2020, "mwh": 3190.0},
    ]
    fill_year_energy(rows, stats, years)
    # the pipeline's own figure stands; a whole-record line is never split; a year with no finding stays None
    assert [r["energy_mwh"] for r in rows] == [120.0, None, None]
