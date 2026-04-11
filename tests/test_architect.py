"""Tests for the medallion architect."""
from __future__ import annotations

from pathlib import Path

from pipelines.architect.architect import generate_medallion
from pipelines.architect.types import map_source_type_to_spark
from pipelines.discovery.discovery import discover_source


def test_oracle_number_mapping():
    assert map_source_type_to_spark("NUMBER(9,0)") == ("INT", None)
    assert map_source_type_to_spark("NUMBER(18,0)") == ("LONG", None)
    assert map_source_type_to_spark("NUMBER(38,0)")[0] == "DECIMAL(38,0)"
    assert map_source_type_to_spark("NUMBER(10,2)")[0] == "DECIMAL(10,2)"


def test_date_becomes_timestamp():
    t, warn = map_source_type_to_spark("DATE")
    assert t == "TIMESTAMP"
    assert warn is not None and "DATE" in warn


def test_clob_warns():
    t, warn = map_source_type_to_spark("CLOB")
    assert t == "STRING"
    assert "CLOB" in warn


def test_generate_medallion_from_sample(sample_sqlite, tmp_path):
    out = tmp_path / "manifests"
    discover_source(
        source_type="sqlite",
        connection_name="mtest",
        connection_kwargs={"database": str(sample_sqlite)},
        output_dir=out,
    )
    plan = generate_medallion(
        manifest_path=out / "mtest.json",
        output_dir=tmp_path / "arch",
        notebooks_dir=tmp_path / "nb",
    )
    assert len(plan.bronze) == 4
    assert len(plan.silver) == 4
    assert len(plan.gold) == 4
    assert len(plan.platinum) == 4
    # DDL must mention Delta + system cols
    assert "USING DELTA" in plan.bronze[0].ddl
    assert "_row_hash" in plan.bronze[0].ddl
    # Notebook files exist
    for lt in plan.silver:
        assert Path(lt.notebook_path).exists()
