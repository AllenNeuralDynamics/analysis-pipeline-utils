"""
Functions that are called
in the analysis wrapper
"""

import logging
import os
from pathlib import Path
from typing import Any, Callable, ClassVar, Optional, Type, TypeVar
from datetime import datetime

from aind_data_schema.base import GenericModel
from analysis_pipeline_utils.metadata import (
    update_analysis_process,
    get_codeocean_process_metadata,
    analysis_pipeline_processing_metadata,
)
from pydantic import Field, create_model
from pydantic_settings import BaseSettings, SettingsConfigDict

from analysis_pipeline_utils.analysis_dispatch_model import AnalysisDispatchModel
from analysis_pipeline_utils.metadata import (
    write_results_and_metadata,
    docdb_record_exists,
    get_metadata_for_records,
)
from analysis_pipeline_utils.quality_control import (
    output_parameters_to_quality_control,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


T = TypeVar("T", bound=GenericModel)


def make_cli_model_class(model_cls: Type[T]) -> Type[BaseSettings]:
    """
    Create a CLI-ready subclass of the given analysis specification model.

    Parameters
    ----------
    model_cls : Type[T]
        The base analysis specification Pydantic model

    Returns
    -------
    Type[BaseSettings]
        A new Pydantic Settings model that can parse CLI args
    """
    optional_model = create_model(
        f"Partial{model_cls.__name__}",
        __base__=GenericModel,
        **{
            name: (Optional[field.annotation], None)
            for name, field in model_cls.model_fields.items()
        },
    )

    class CLIModel(BaseSettings, optional_model):  # type: ignore
        """
        Class for pydantic command line model
        """

        dry_run: int = Field(
            default=1,
            description="Run without posting results if set to 1.",
            exclude=True,  # this prevents it from being merged
        )
        input_directory: Path = Field(
            default=Path("/data"), description="Input directory", exclude=True
        )
        model_config: ClassVar[SettingsConfigDict] = {
            "cli_parse_args": True,
        }

    CLIModel.__name__ = f"{model_cls.__name__}CLI"
    return CLIModel


def run_analysis_jobs(
    analysis_input_model: Type[GenericModel],
    analysis_output_model: Type[GenericModel],
    run_function: Callable[[GenericModel, GenericModel], dict[str, Any]],
    write_quality_control: bool = False,
) -> None:
    """
    Prepare and execute analysis jobs

    Parameters
    ----------
    analysis_input_model : GenericModel
        The analysis input model class used to validate
         parameters for each job.
    write_quality_control : bool, optional
        Whether to build a quality control record from each job's output
        parameters and write it to the analysis metadata record,
        by default False

    Returns
    -------
    """
    cli_cls = make_cli_model_class(analysis_input_model)
    cli_args = cli_cls()
    # parse CLI params for single-capsule app panel run
    cli_params = cli_args.model_dump(exclude_unset=True)
    if cli_params:
        logger.info(f"App panel CLI parameter overrides: {cli_params}")
    input_model_paths = tuple(cli_args.input_directory.glob("job_dict/*"))
    logger.info(f"Found {len(input_model_paths)} input job models to run analysis on.")
    dry_run = bool(cli_args.dry_run)

    base_process = get_codeocean_process_metadata()
    # remove parameters, already accounted for in input model
    base_process.code.parameters = GenericModel()
    processing = analysis_pipeline_processing_metadata(base_process)
    for model_path in input_model_paths:
        with open(model_path, "r") as f:
            analysis_dispatch_inputs = AnalysisDispatchModel.model_validate_json(
                f.read()
            )
        logger.info(f"Running analysis for input model {model_path}")

        process = update_analysis_process(
            base_process, analysis_dispatch_inputs, **cli_params
        )
        processing.data_processes = [process]
        process.start_date_time = datetime.now()
        logger.debug(
            f"""Processing record:
            {process.model_dump_json(indent=2, exclude_unset=True)}
            """
        )

        if docdb_record_exists(process.code):
            logger.info(
                "Analysis with matching code already exists in DocDB, skipping."
            )
            os.mknod(f"/results/skip_{model_path.stem}")
            continue

        # validate parameters
        analysis_params = analysis_input_model(**process.code.parameters.model_dump())
        if (
            process.code.parameters.model_dump_json()
            != analysis_params.model_dump_json()
        ):
            logger.warning("Parameter validation changed parameter values.")

        output_params = run_function(analysis_dispatch_inputs, analysis_params)
        process.end_date_time = datetime.now()
        process.output_parameters = analysis_output_model(**output_params)

        quality_control = None
        if write_quality_control:
            input_records = get_metadata_for_records(analysis_dispatch_inputs)
            quality_control = output_parameters_to_quality_control(
                process.output_parameters, input_records
            )
        write_results_and_metadata(
            processing, dry_run=dry_run, quality_control=quality_control
        )
