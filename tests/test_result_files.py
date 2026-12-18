"""
Tests functions for interacting
with results from analysis
"""

import hashlib
from unittest.mock import MagicMock, patch

import aind_data_schema.core.processing as ps
import pytest
from aind_data_schema.core.metadata import Metadata
from aind_data_schema.core.processing import Processing
from aind_data_schema.core.quality_control import (
    QCMetric,
    QCStatus,
    QualityControl,
    Stage,
    Status,
)
from aind_data_schema_models.modalities import Modality

from analysis_pipeline_utils.result_files import (
    copy_results_to_s3,
    create_results_metadata,
    processing_prefix,
)


@pytest.fixture
def mock_process():
    """Create a mock DataProcess object for testing."""
    process = ps.DataProcess(
        experimenters=["Test User"],
        # aind-data-schema requires name or notes for an Analysis process
        name="Test analysis",
        process_type=ps.ProcessName.ANALYSIS,
        stage=ps.ProcessStage.ANALYSIS,
        start_date_time="2023-10-01T00:00:00Z",
        end_date_time="2023-10-01T01:00:00Z",
        code=ps.Code(
            url="https://github.com/test/repo",
            parameters={"param1": "value1"},
            name="test-repo",
            version="test-version",
            run_script="code/run",
        ),
    )
    return process


@pytest.fixture
def mock_metadata(mock_process):
    """
    Mock metadata
    """
    return Metadata(
        name="test",
        location="s3://mock-bucket/mock-path",
        processing=Processing.create_with_sequential_process_graph(
            data_processes=[mock_process]
        ),
    )


def test_copy_results_to_s3_success(mock_metadata):
    """Tests copying results with success"""
    with patch("fsspec.filesystem") as mock_filesystem:
        mock_fs = MagicMock()
        mock_fs.exists.return_value = False
        mock_filesystem.return_value = mock_fs

        copy_results_to_s3(metadata=mock_metadata, results_path="/results")

        mock_filesystem.assert_called_once_with("s3")
        mock_fs.exists.assert_called_once_with(mock_metadata.location)
        mock_fs.put.assert_called_once_with(
            "/results", mock_metadata.location, recursive=True
        )


def test_copy_results_to_s3_already_exists(mock_metadata):
    """Tests copying results with failure"""
    with patch("fsspec.filesystem") as mock_filesystem:
        mock_fs = MagicMock()
        mock_fs.exists.return_value = True
        mock_filesystem.return_value = mock_fs

        with pytest.raises(
            Exception,
            match="S3 path s3://mock-bucket/mock-path already exists.",
        ):
            copy_results_to_s3(metadata=mock_metadata, results_path="/results")


def test_create_results_metadata(mock_process):
    """Test that create_results_metadata returns a valid Metadata object."""
    s3_bucket = "test-bucket"

    processing = ps.Processing.create_with_sequential_process_graph([mock_process])
    result, docdb_id = create_results_metadata(processing, s3_bucket)

    # Check that the result is a Metadata object
    assert isinstance(result, Metadata)

    # Check that the processing field contains our process
    assert len(result.processing.data_processes) == 1
    assert result.processing.data_processes[0] == mock_process

    # Check that the name matches the expected prefix
    expected_prefix = processing_prefix(mock_process.code)
    assert result.name == expected_prefix
    assert docdb_id == expected_prefix

    # Check that the location is correctly constructed
    assert result.location == f"s3://{s3_bucket}/{expected_prefix}"

    # No quality control unless one is given
    assert result.quality_control is None


def test_create_results_metadata_with_quality_control(mock_process):
    """Quality control is added to the metadata without changing its id."""
    processing = ps.Processing.create_with_sequential_process_graph([mock_process])
    quality_control = QualityControl(
        metrics=[
            QCMetric(
                name="unit_count",
                modality=Modality.ECEPHYS,
                stage=Stage.ANALYSIS,
                value=3,
                status_history=[
                    QCStatus(
                        evaluator="Automated",
                        status=Status.PASS,
                        timestamp="2023-10-01T01:00:00Z",
                    )
                ],
            )
        ],
        default_grouping=[],
    )

    result, docdb_id = create_results_metadata(
        processing, "test-bucket", quality_control=quality_control
    )

    assert result.quality_control == quality_control
    assert docdb_id == processing_prefix(mock_process.code)


def test_processing_prefix_consistency(mock_process):
    """Test that _processing_prefix returns
    consistent results for the same input."""
    prefix1 = processing_prefix(mock_process.code)
    prefix2 = processing_prefix(mock_process.code)

    assert prefix1 == prefix2
    assert len(prefix1) == 64  # SHA-256 hash length in hex


def test_processing_prefix_uniqueness():
    """Test that _processing_prefix returns
    different results for different inputs."""
    process1 = ps.DataProcess.model_construct()
    process1.code = ps.Code(
        url="https://github.com/test/repo", name="process1", version="1.0"
    )

    process2 = ps.DataProcess.model_construct()
    process2.code = ps.Code(
        url="https://github.com/test/repo", name="process2", version="1.0"
    )

    prefix1 = processing_prefix(process1.code)
    prefix2 = processing_prefix(process2.code)

    assert prefix1 != prefix2


def test_processing_prefix_implementation(mock_process):
    """Test the actual implementation of _processing_prefix."""
    process_str_json = mock_process.code.model_dump_json().encode("utf-8")
    expected_hash = hashlib.sha256(process_str_json).hexdigest()

    assert processing_prefix(mock_process.code) == expected_hash
