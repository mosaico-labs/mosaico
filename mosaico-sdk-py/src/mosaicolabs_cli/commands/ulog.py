from pathlib import Path

import typer
from typing_extensions import Annotated

from mosaicolabs_cli.utils.bridge import (
    DryRunOpt,
    EndTimestampOpt,
    InputFileArg,
    LogLevel,
    LogLevelOpt,
    MetadataOpt,
    OverwriteOpt,
    SequenceNameArg,
    SequenceNameOpt,
    StartTimestampOpt,
    TopicMetadataOpt,
    TopicsOpt,
    connection_kwargs,
    parse_json_option,
    require_profile,
    run_extractor,
    run_injector,
)


def inject(
    ctx: typer.Context,
    ulog_path: InputFileArg,
    sequence_name: SequenceNameOpt,
    topics: TopicsOpt = None,
    metadata: MetadataOpt = None,
    topic_metadata: TopicMetadataOpt = None,
    dry_run: DryRunOpt = False,
    log_level: LogLevelOpt = LogLevel.INFO,
) -> None:
    """
    Inject a PX4 ULog (.ulg) file into Mosaico, as one sequence.
    """
    # A dry run never connects, so it can run without a profile
    profile = ctx.obj if dry_run else require_profile(ctx)

    user_metadata = parse_json_option(metadata, "--metadata")
    user_topic_metadata = parse_json_option(topic_metadata, "--topic-metadata")

    from mosaicolabs.bridges.ulog import ULogInjectionConfig, ULogInjector

    config = ULogInjectionConfig(
        file_path=ulog_path,
        sequence_name=sequence_name,
        metadata=user_metadata,
        topic_metadata=user_topic_metadata or None,
        dry_run=dry_run,
        topics=topics or None,
        log_level=log_level.value,
        **connection_kwargs(profile),
    )
    run_injector(ULogInjector(config))


def extract(
    ctx: typer.Context,
    sequence_name: SequenceNameArg,
    ulog_path: Annotated[
        Path,
        typer.Option(
            "--ulog-path",
            "--ulog_path",
            help="Directory where to save the ulog file.",
        ),
    ] = Path("."),
    topics: TopicsOpt = None,
    start_timestamp_ns: StartTimestampOpt = None,
    end_timestamp_ns: EndTimestampOpt = None,
    overwrite: OverwriteOpt = False,
    dry_run: DryRunOpt = False,
    log_level: LogLevelOpt = LogLevel.INFO,
) -> None:
    """
    Extract a sequence from Mosaico and encode it as a PX4 ULog (.ulg) file.

    The file is written to <ULOG_PATH>/<SEQUENCE_NAME>/<SEQUENCE_NAME>.ulg.
    """
    profile = require_profile(ctx)

    from mosaicolabs.bridges.ulog import ULogExtractorConfig, ULogSequenceExtractor

    config = ULogExtractorConfig(
        saving_path=ulog_path,
        sequence_name=sequence_name,
        topics=topics or None,
        start_timestamp_ns=start_timestamp_ns,
        end_timestamp_ns=end_timestamp_ns,
        overwrite=overwrite,
        dry_run=dry_run,
        log_level=log_level.value,
        **connection_kwargs(profile),
    )
    run_extractor(ULogSequenceExtractor(config))
