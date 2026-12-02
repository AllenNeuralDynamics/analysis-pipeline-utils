"""Utility functions for creating quality control records from analysis outputs"""

import json
from datetime import datetime
from typing import Dict, List, Optional

import fsspec
import pyarrow as pa
import pyarrow.parquet as pq
from aind_data_schema.base import GenericModel
from aind_data_schema.core.quality_control import (
    QCMetric,
    QCStatus,
    QualityControl,
    Stage,
    Status,
)

from analysis_pipeline_utils.metadata import get_modality_from_records

QC_PARQUET_ROOT = "s3://allen-data-views/data-asset-cache"

# One row per metric. Metric values, tags and evaluated assets vary in type
# and shape between metrics, so they are stored as JSON strings to keep the
# table flat and the schema the same across every analysis's file.
QC_PARQUET_SCHEMA = pa.schema(
    [
        ("analysis_id", pa.string()),
        ("name", pa.string()),
        ("modality", pa.string()),
        ("stage", pa.string()),
        ("value", pa.string()),
        ("description", pa.string()),
        ("reference", pa.string()),
        ("tags", pa.string()),
        ("evaluated_assets", pa.string()),
        ("status", pa.string()),
        ("evaluator", pa.string()),
        ("status_timestamp", pa.timestamp("us", tz="UTC")),
    ]
)


def output_parameters_to_quality_control(
    output_parameters: GenericModel,
    input_records: List[Dict],
    evaluator: str = "Automated",
    status: Status = Status.PASS,
    tags: Optional[Dict[str, str]] = None,
) -> QualityControl:
    """
    Map analysis output parameters to a QualityControl record,
    with one metric per output parameter.

    All metrics are given the same status.

    Parameters
    ----------
    output_parameters : GenericModel
        Output parameters model returned by the analysis
    input_records : List[Dict]
        Metadata records of the data assets the analysis was run on.
        The metric modality is the first modality listed in the records.
    evaluator : str, optional
        Name recorded as the evaluator of each metric's status,
        by default "Automated"
    status : Status, optional
        Status given to every metric, by default Status.PASS
    tags : Optional[Dict[str, str]], optional
        Tags applied to every metric, by default None

    Returns
    -------
    QualityControl
        Quality control record with a metric per output parameter

    Raises
    ------
    ValueError
        If none of the input records list a modality
    """
    modality = get_modality_from_records(input_records)
    timestamp = datetime.now().astimezone()
    # descriptions are only available for fields declared on the model,
    # extra fields allowed by GenericModel will not have one
    fields = type(output_parameters).model_fields

    metrics = [
        QCMetric(
            name=name,
            modality=modality,
            stage=Stage.ANALYSIS,
            value=value,
            status_history=[
                QCStatus(evaluator=evaluator, status=status, timestamp=timestamp)
            ],
            description=fields[name].description if name in fields else None,
            tags=tags or {},
        )
        for name, value in output_parameters.model_dump(mode="json").items()
    ]
    return QualityControl(
        metrics=metrics,
        default_grouping=list(tags) if tags else [],
    )


def quality_control_to_table(
    quality_control: QualityControl, analysis_id: str
) -> pa.Table:
    """
    Flatten a QualityControl record into a table with one row per metric.

    Each row carries the metric's latest status. Values, tags and evaluated
    assets are stored as JSON strings.

    Parameters
    ----------
    quality_control : QualityControl
        Quality control record to flatten
    analysis_id : str
        ID of the analysis the record belongs to, added as a column so the
        table can be joined to the analysis table

    Returns
    -------
    pa.Table
        Table with the columns in QC_PARQUET_SCHEMA
    """
    rows = []
    for metric in quality_control.metrics:
        metric_json = metric.model_dump(mode="json")
        status = metric_json["status_history"][-1]
        rows.append(
            {
                "analysis_id": analysis_id,
                "name": metric.name,
                "modality": metric.modality.abbreviation,
                "stage": metric_json["stage"],
                "value": json.dumps(metric_json["value"]),
                "description": metric.description,
                "reference": metric.reference,
                "tags": json.dumps(metric_json["tags"]),
                "evaluated_assets": (
                    json.dumps(metric.evaluated_assets)
                    if metric.evaluated_assets is not None
                    else None
                ),
                "status": status["status"],
                "evaluator": status["evaluator"],
                "status_timestamp": metric.status.timestamp,
            }
        )
    return pa.Table.from_pylist(rows, schema=QC_PARQUET_SCHEMA)


def write_quality_control_parquet(
    quality_control: QualityControl,
    analysis_id: str,
    bdc_version: str,
    root: str = QC_PARQUET_ROOT,
    overwrite: bool = False,
) -> str:
    """
    Write a QualityControl record as a flat parquet file at
    <root>/bdc-<bdc_version>/<analysis_id>.parquet, one file per analysis
    so that analyses can be appended to the location independently.

    Parameters
    ----------
    quality_control : QualityControl
        Quality control record to write
    analysis_id : str
        ID of the analysis the record belongs to, used as the file name
    bdc_version : str
        Version of the data cache to write to, e.g. "v0.42"
        for the bdc-v0.42 directory
    root : str, optional
        Directory (S3 or local) holding the data cache versions,
        by default QC_PARQUET_ROOT
    overwrite : bool, optional
        Whether to replace an existing file for the analysis,
        by default False

    Returns
    -------
    str
        Path of the written parquet file

    Raises
    ------
    FileExistsError
        If a file already exists for the analysis and overwrite is False
    """
    path = f"{root.rstrip('/')}/bdc-{bdc_version}/{analysis_id}.parquet"
    fs, fs_path = fsspec.core.url_to_fs(path)
    if not overwrite and fs.exists(fs_path):
        raise FileExistsError(f"Quality control parquet {path} already exists.")

    table = quality_control_to_table(quality_control, analysis_id)
    with fs.open(fs_path, "wb") as f:
        pq.write_table(table, f)
    return path
