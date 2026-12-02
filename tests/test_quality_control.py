"""Tests functions for creating quality control records."""

import json

import pyarrow.parquet as pq
import pytest
from aind_data_schema.base import GenericModel
from aind_data_schema.core.quality_control import Stage, Status
from aind_data_schema_models.modalities import Modality
from pydantic import Field

from analysis_pipeline_utils.quality_control import (
    QC_PARQUET_SCHEMA,
    output_parameters_to_quality_control,
    quality_control_to_table,
    write_quality_control_parquet,
)


class MockOutputParameters(GenericModel):
    """Output parameters model for quality control tests"""

    unit_count: int = Field(..., description="Number of units")
    firing_rates: list[float] = Field(...)


def make_record(name, modalities):
    """Make a minimal metadata record for the given modalities"""
    return {
        "name": name,
        "data_description": {
            "modalities": [modality.model_dump(mode="json") for modality in modalities]
        },
    }


def test_output_parameters_to_quality_control():
    """Each output parameter becomes a passing analysis metric."""
    output_parameters = MockOutputParameters(
        unit_count=3, firing_rates=[1.5, 2.0], extra_metric="extra"
    )

    qc = output_parameters_to_quality_control(
        output_parameters,
        [make_record("asset_1", [Modality.ECEPHYS, Modality.BEHAVIOR])],
    )

    assert [metric.name for metric in qc.metrics] == [
        "unit_count",
        "firing_rates",
        "extra_metric",
    ]
    assert [metric.value for metric in qc.metrics] == [3, [1.5, 2.0], "extra"]
    assert [metric.description for metric in qc.metrics] == [
        "Number of units",
        None,
        None,
    ]
    for metric in qc.metrics:
        assert metric.modality == Modality.ECEPHYS
        assert metric.stage == Stage.ANALYSIS
        assert metric.status.status == Status.PASS
        assert metric.status.evaluator == "Automated"
        assert metric.evaluated_assets is None
    assert qc.default_grouping == []
    assert qc.evaluate_status() == Status.PASS


def test_output_parameters_to_quality_control_multi_asset():
    """Multiple assets still make analysis metrics with the given status,
    and tags set the grouping."""
    output_parameters = MockOutputParameters(unit_count=3, firing_rates=[])

    qc = output_parameters_to_quality_control(
        output_parameters,
        [make_record("asset_1", [Modality.POPHYS]), make_record("asset_2", [])],
        evaluator="Test evaluator",
        status=Status.PENDING,
        tags={"analysis": "test_analysis"},
    )

    for metric in qc.metrics:
        assert metric.status.status == Status.PENDING
        assert metric.modality == Modality.POPHYS
        assert metric.stage == Stage.ANALYSIS
        assert metric.evaluated_assets is None
        assert metric.tags == {"analysis": "test_analysis"}
        assert metric.status.evaluator == "Test evaluator"
    assert qc.default_grouping == ["analysis"]
    assert qc.evaluate_status() == Status.PENDING


def make_quality_control():
    """Make a quality control record with two metrics"""
    return output_parameters_to_quality_control(
        MockOutputParameters(unit_count=3, firing_rates=[1.5, 2.0]),
        [make_record("asset_1", [Modality.ECEPHYS])],
        tags={"analysis": "test_analysis"},
    )


def test_quality_control_to_table():
    """Each metric becomes a flat row tagged with the analysis id."""
    qc = make_quality_control()

    table = quality_control_to_table(qc, "analysis_1")

    assert table.schema == QC_PARQUET_SCHEMA
    rows = table.to_pylist()
    assert [row["analysis_id"] for row in rows] == ["analysis_1"] * 2
    assert [row["name"] for row in rows] == ["unit_count", "firing_rates"]
    assert [json.loads(row["value"]) for row in rows] == [3, [1.5, 2.0]]
    assert [row["description"] for row in rows] == ["Number of units", None]
    for row, metric in zip(rows, qc.metrics):
        assert row["modality"] == "ecephys"
        assert row["stage"] == "Analysis"
        assert row["status"] == "Pass"
        assert row["evaluator"] == "Automated"
        assert row["status_timestamp"] == metric.status.timestamp
        assert json.loads(row["tags"]) == {"analysis": "test_analysis"}
        assert row["evaluated_assets"] is None


def test_write_quality_control_parquet(tmp_path):
    """The parquet is named by analysis id under the bdc version
    and round trips the table."""
    qc = make_quality_control()
    (tmp_path / "bdc-v0.42").mkdir()

    path = write_quality_control_parquet(qc, "analysis_1", "v0.42", root=str(tmp_path))

    assert path == f"{tmp_path}/bdc-v0.42/analysis_1.parquet"
    assert pq.read_table(path).equals(quality_control_to_table(qc, "analysis_1"))


def test_write_quality_control_parquet_exists(tmp_path):
    """An existing file is only replaced when overwrite is set."""
    qc = make_quality_control()
    (tmp_path / "bdc-v0.42").mkdir()
    write_quality_control_parquet(qc, "analysis_1", "v0.42", root=str(tmp_path))

    with pytest.raises(FileExistsError):
        write_quality_control_parquet(qc, "analysis_1", "v0.42", root=str(tmp_path))

    write_quality_control_parquet(
        qc, "analysis_1", "v0.42", root=str(tmp_path), overwrite=True
    )
