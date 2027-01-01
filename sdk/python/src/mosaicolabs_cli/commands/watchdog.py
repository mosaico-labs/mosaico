"""
`mosaico watchdog`: runs the Watchdog, which injects the MCAP and ROS bag files of a folder.
"""

from typing import Optional

import typer
from typing_extensions import Annotated

from mosaicolabs.logging_config import setup_sdk_logging
from mosaicolabs.watchdog.watchdog import (
    Watchdog,
    WatchdogConfig,
    WatchdogError,
    WatchdogMode,
)
from mosaicolabs_cli.utils.bridge import (
    EXIT_INTERRUPTED,
    InputDirArg,
    LogLevel,
    LogLevelOpt,
    connection_kwargs,
    require_profile,
)
from mosaicolabs_cli.utils.config import error_console

app = typer.Typer(no_args_is_help=True)


@app.command(name="monitor")
def monitor(
    ctx: typer.Context,
    folder: InputDirArg,
    mode: Annotated[
        WatchdogMode,
        typer.Option(
            "--mode",
            help=(
                "'single-pass' scans the folder once and exits, 'daemon' keeps scanning "
                "it until stopped with Ctrl-C."
            ),
        ),
    ] = WatchdogMode.SINGLEPASS,
    polling_interval: Annotated[
        float,
        typer.Option(
            "--polling-interval",
            help="Seconds between the start of two scans. Daemon mode only.",
        ),
    ] = 5.0,
    glob_pattern: Annotated[
        Optional[str],
        typer.Option(
            "--glob-pattern",
            help=(
                "Only inject the files matching this glob pattern, matched against the "
                "path relative to the folder, where '**' matches exactly one folder "
                "(e.g. 'run_*/*.mcap')."
            ),
        ),
    ] = None,
    min_file_age: Annotated[
        float,
        typer.Option(
            "--min-file-age",
            help=(
                "Skip the files modified less than this many seconds ago, since they may "
                "still be written. They are picked up at a later scan."
            ),
        ),
    ] = 30.0,
    on_error: Annotated[
        WatchdogError,
        typer.Option(
            "--on-error",
            help=(
                "What to do when the injection of a file fails: 'quarantine' skips the "
                "file, 'retry' tries it again up to --retry-number times and then "
                "quarantines it, 'raise' stops the watchdog."
            ),
        ),
    ] = WatchdogError.QUARANTINE,
    retry_number: Annotated[
        int,
        typer.Option(
            "--retry-number",
            help="How many times a failed file is tried again, with '--on-error retry'.",
        ),
    ] = 2,
    max_queue_size: Annotated[
        int,
        typer.Option(
            "--max-queue-size",
            help="Maximum number of files waiting to be injected. Daemon mode only.",
        ),
    ] = 100,
    log_level: LogLevelOpt = LogLevel.INFO,
) -> None:
    """
    Watch a folder and inject its MCAP and ROS bag files into Mosaico.

    Every new .mcap, .bag and .db3 file in the folder, subfolders included, is injected as a new sequence.

    The files already injected are listed in .already_loaded.txt and the quarantined ones in .quarantine_file.txt, both inside the folder, so the folder must be writable. A file listed in either is never injected again.
    """
    profile = require_profile(ctx)

    setup_sdk_logging(level=log_level.value, pretty=True)

    config = WatchdogConfig(
        path_to_monitor=folder,
        mode=mode,
        polling_interval_s=polling_interval,
        glob_pattern=glob_pattern,
        min_file_age_s=min_file_age,
        on_error=on_error,
        retry_number=retry_number,
        max_queue_size=max_queue_size,
        log_level=log_level.value,
        **connection_kwargs(profile),
    )

    try:
        Watchdog(config).run()
    except KeyboardInterrupt:
        raise typer.Exit(code=EXIT_INTERRUPTED)
    except Exception as e:
        error_console.print(f"[bold red]Error:[/bold red] Watchdog stopped: {e}")
        raise typer.Exit(code=1)
