from pathlib import Path
from typing import List, Optional

import typer
from typing_extensions import Annotated

from mosaicolabs_cli.utils.bridge import (
    PATTERNS_HELP,
    DryRunOpt,
    InputDirArg,
    LogLevel,
    LogLevelOpt,
    MetadataOpt,
    SequenceNamesArg,
    TopicMetadataOpt,
    connection_kwargs,
    parse_json_option,
    require_profile,
    run_extractor,
    run_injector,
)


def inject(
    ctx: typer.Context,
    dataset_path: InputDirArg,
    sequence_name: Annotated[
        str,
        typer.Option(
            "--name",
            "-n",
            help=(
                "Prefix of the sequence names: each episode is ingested as "
                "'<name>_episode_<episode index>'. Defaults to the dataset folder name."
            ),
        ),
    ] = "",
    column_names: Annotated[
        Optional[List[str]],
        typer.Option(
            "--column-names",
            "-c",
            help=(
                "Dataset column pattern to filter (supports glob wildcards like "
                f"'observation.images.*'). {PATTERNS_HELP}"
            ),
        ),
    ] = None,
    episodes: Annotated[
        Optional[List[int]],
        typer.Option(
            "--episodes",
            help="Index of an episode to ingest. Repeatable. Defaults to every episode.",
        ),
    ] = None,
    metadata: MetadataOpt = None,
    topic_metadata: TopicMetadataOpt = None,
    dry_run: DryRunOpt = False,
    min_duration_s: Annotated[
        Optional[float],
        typer.Option(
            "--min-duration-s",
            help=(
                "Flag an episode shorter than this many seconds as 'short_episode'. "
                "Defaults to 1.0; a value of 0 never flags."
            ),
        ),
    ] = None,
    placeholder_task_pattern: Annotated[
        Optional[str],
        typer.Option(
            "--placeholder-task-pattern",
            help=(
                "Regular expression that a task must fully match to be a placeholder, "
                "ignoring case. No task, or an empty one, is always a placeholder. "
                "Defaults to 'task', 'default', 'test', 'none', 'null' or 'todo', each "
                "optionally followed by a number, or a bare number."
            ),
        ),
    ] = None,
    black_camera_max: Annotated[
        Optional[float],
        typer.Option(
            "--black-camera-max",
            help=(
                "Flag a camera as 'black_camera' when the maximum of every channel is "
                "below this value. Channel values are in [0, 1]. Defaults to 0.02."
            ),
        ),
    ] = None,
    blank_camera_std: Annotated[
        Optional[float],
        typer.Option(
            "--blank-camera-std",
            help=(
                "Flag a camera as 'blank_camera' when the standard deviation of every "
                "channel is below this value. Defaults to 0.005."
            ),
        ),
    ] = None,
    log_level: LogLevelOpt = LogLevel.INFO,
) -> None:
    """
    Inject a LeRobotDataset into Mosaico, one sequence per episode.

    `dataset_path` is the root folder of a LeRobotDataset v3.0:

    - meta/: schema, stats, tasks and episode index.

    - data/: Parquet frame partitions.

    - videos/: MP4 files of the video features, pushed frame by frame as images.
    """
    # A dry run never connects, so it can run without a profile
    profile = ctx.obj if dry_run else require_profile(ctx)

    user_metadata = parse_json_option(metadata, "--metadata")
    user_topic_metadata = parse_json_option(topic_metadata, "--topic-metadata")

    from mosaicolabs.bridges.lerobot import (
        LeRobotInjectionConfig,
        LeRobotInjector,
        LeRobotQualityThresholds,
    )

    quality_options = {
        "min_duration_s": min_duration_s,
        "placeholder_task_pattern": placeholder_task_pattern,
        "black_camera_max": black_camera_max,
        "blank_camera_std": blank_camera_std,
    }
    try:
        quality_thresholds = LeRobotQualityThresholds(
            **{
                name: value
                for name, value in quality_options.items()
                if value is not None
            }
        )
    except ValueError as e:
        raise typer.BadParameter(str(e)) from e

    config = LeRobotInjectionConfig(
        file_path=dataset_path,
        sequence_name=sequence_name,
        column_names=column_names or None,
        episodes=episodes or None,
        metadata=user_metadata,
        topic_metadata=user_topic_metadata or None,
        quality_thresholds=quality_thresholds,
        dry_run=dry_run,
        log_level=log_level.value,
        **connection_kwargs(profile),
    )
    run_injector(LeRobotInjector(config))


def extract(
    ctx: typer.Context,
    sequence_names: SequenceNamesArg,
    saving_path: Annotated[
        Path,
        typer.Option(
            "--saving-path",
            "--saving_path",
            help="Directory where to save the LeRobot dataset.",
        ),
    ] = Path("."),
    dataset_name: Annotated[
        str,
        typer.Option(
            "--name",
            "-n",
            help="Name of the dataset folder created under the saving path.",
        ),
    ] = "LeRobotDataset",
    overwrite: Annotated[
        bool,
        typer.Option(
            "--overwrite",
            help=(
                "Replace the dataset folder if it already exists. It must be empty or a "
                "LeRobot dataset, and is replaced only once the new dataset is complete."
            ),
        ),
    ] = False,
    chunks_size: Annotated[
        int,
        typer.Option(
            "--chunks-size",
            min=1,
            help="Maximum number of data files of each chunk-XXX folder.",
        ),
    ] = 1000,
    data_files_size_in_mb: Annotated[
        int,
        typer.Option(
            "--data-files-size-in-mb",
            min=1,
            help="Approximate size, in MB, beyond which a new data file is started.",
        ),
    ] = 100,
    video_files_size_in_mb: Annotated[
        int,
        typer.Option(
            "--video-files-size-in-mb",
            min=1,
            help="Approximate size, in MB, beyond which a new video file is started.",
        ),
    ] = 200,
    log_level: LogLevelOpt = LogLevel.INFO,
) -> None:
    """
    Extract sequences from Mosaico and write them as a LeRobot v3.0 dataset.

    Each sequence becomes one episode, in the order given. The dataset is written
    under <SAVING_PATH>/<NAME>. A sequence that cannot be exported is skipped with a
    warning, and the command then exits with code 1.
    """
    profile = require_profile(ctx)

    from mosaicolabs.bridges.lerobot import (
        ExtractionStatus,
        LeRobotExtractorConfig,
        LeRobotSequencesExtractor,
    )

    config = LeRobotExtractorConfig(
        saving_path=saving_path,
        sequence_names=sequence_names,
        dataset_name=dataset_name,
        overwrite=overwrite,
        chunks_size=chunks_size,
        data_files_size_in_mb=data_files_size_in_mb,
        video_files_size_in_mb=video_files_size_in_mb,
        log_level=log_level.value,
        **connection_kwargs(profile),
    )
    status = run_extractor(LeRobotSequencesExtractor(config))

    # Some sequences were dropped (already logged by the extractor): exit non-zero, so that
    # scripts and CI detect that the dataset holds fewer episodes than requested
    if status is ExtractionStatus.PARTIAL:
        raise typer.Exit(code=1)
