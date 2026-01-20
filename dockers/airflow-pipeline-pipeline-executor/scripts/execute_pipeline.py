import argparse
import logging
import os
import shutil
import subprocess
import sys

from typing import Tuple
from dataclasses import dataclass

DC_COMMAND_LINE: str = 'python3.10 /usr/local/lib/python3.10/site-packages/dc/datacliniq.py -pipe {pipeline} -i {input_file} -o {output_file} -w {number_of_workers} -s {sequence} -nbr {nbr}'

logger: logging.Logger = None

@dataclass
class PipelineExecutorAttributes:
    pipeline: str
    sequence_number: str
    nbr: int
    number_of_workers: int = -1
    efs_folder: str = '/shared'
    input_file: str = 'input.ndjson'
    output_file: str = 'output.ndjson'


def _initialize_loggers() -> None:
    global logger
    logger = logging.getLogger('snowflake.connector')
    logger.setLevel(logging.INFO)
    logger.addHandler(logging.StreamHandler(sys.stdout))
    logger.info('Logger initialized.')


def _configure_argparser(executor_argparser: argparse.ArgumentParser) -> None:
    executor_argparser.add_argument("--pipeline", type=str)
    executor_argparser.add_argument("--sequence_number", type=int)
    executor_argparser.add_argument("--nbr", type=int)
    executor_argparser.add_argument("--number_of_workers", type=int, default=-1)
    executor_argparser.add_argument("--efs_folder", type=str, default="/datacliniq_shared")
    executor_argparser.add_argument("--input_file", type=str, default="input.ndjson")
    executor_argparser.add_argument("--output_file", type=str, default="output.ndjson")


def _get_pipeline_executor_attributes_from_args(arguments: argparse.Namespace) -> PipelineExecutorAttributes:
    return PipelineExecutorAttributes(
        pipeline=arguments.pipeline,
        sequence_number=arguments.sequence_number,
        number_of_workers=arguments.number_of_workers,
        efs_folder=arguments.efs_folder,
        input_file=arguments.input_file,
        output_file=arguments.output_file,
        nbr=arguments.nbr
    )


def _get_pipeline_executor_attributes() -> PipelineExecutorAttributes:
    pipeline_executor_argparser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Pipeline executor Argparser", add_help=False
    )
    _configure_argparser(pipeline_executor_argparser)
    pipeline_executor_args = pipeline_executor_argparser.parse_args()

    return _get_pipeline_executor_attributes_from_args(pipeline_executor_args)


def _generate_folder_and_file_paths(efs_folder: str) -> Tuple:
    return f'/{efs_folder}/input.ndjson', f'/{efs_folder}/output.ndjson'


def _copy_files_for_next_sequence(input_file: str, output_file: str, sequence_number: str) -> None:
    os.rename(input_file, f'{input_file}.{sequence_number}')
    shutil.copyfile(output_file, input_file)


def _validate_file_on_EFS(file: str):
    if not os.path.exists(file): raise FileNotFoundError(file)


def _format_datacliniq_command(pipeline: str, sequence: int, input_file: str, output_file: str, number_of_worker: int, nbr: int) -> str:
    return DC_COMMAND_LINE.format(
        pipeline=pipeline,
        sequence=sequence,
        input_file=input_file,
        output_file=output_file,
        number_of_workers=number_of_worker,
        nbr=nbr
    )


if __name__ == "__main__":
    exit_code: int = 0
    try:
        _initialize_loggers()

        pipeline_executor_attributes: PipelineExecutorAttributes = _get_pipeline_executor_attributes()

        input_file, output_file = _generate_folder_and_file_paths(pipeline_executor_attributes.efs_folder)
        _validate_file_on_EFS(input_file)

        dc_command: str = _format_datacliniq_command(
            pipeline_executor_attributes.pipeline,
            pipeline_executor_attributes.sequence_number,
            input_file, output_file, pipeline_executor_attributes.number_of_workers,
            pipeline_executor_attributes.nbr
        )

        process = subprocess.Popen(dc_command, shell=True, stdout=subprocess.PIPE)
        process.wait()

        if process.returncode != 0: raise Exception('The DC process failed miserably')

        _copy_files_for_next_sequence(input_file, output_file, pipeline_executor_attributes.sequence_number)
    except FileNotFoundError:
        logger.exception('File not found')
        exit_code = 1
    except ValueError:
        logger.exception('Value error')
        exit_code = 1
    except Exception:
        logger.exception('An exception has occurred')
        exit_code = 1

    exit(exit_code)
