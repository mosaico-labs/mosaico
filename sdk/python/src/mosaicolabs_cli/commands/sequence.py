import sys
from typing import List, Optional

import typer
from typing_extensions import Annotated

from mosaicolabs import (
    InvalidArgumentError,
    MosaicoClient,
    QuerySequence,
    SequenceHandler,
    SequenceNotFoundError,
)
from mosaicolabs_cli.utils import fields
from mosaicolabs_cli.utils.config import make_spinner, print_message
from mosaicolabs_cli.utils.handlers import read_handlers
from mosaicolabs_cli.utils.help import MosaicoCommand, MosaicoGroup
from mosaicolabs_cli.utils.mosaico_profile import MosaicoProfile
from mosaicolabs_cli.utils.notifications import (
    NotificationTarget,
    list_notifications,
    purge_notifications,
)
from mosaicolabs_cli.utils.output import (
    Field,
    LongOption,
    NoHeaderOption,
    OutputFormat,
    OutputOption,
    Record,
    fields_help,
    render,
    resolve_output,
)

app = typer.Typer(cls=MosaicoGroup, no_args_is_help=True)


@app.callback()
def _require_profile(ctx: typer.Context):
    if ctx.resilient_parsing:
        return
    profile: MosaicoProfile = ctx.obj
    if not profile or not profile.host:
        print_message(
            "No default profile found. Set a default profile or specify one "
            "using --profile."
        )
        raise typer.Exit(code=1)


_LS_FIELDS = [
    Field("locator", "str", "Sequence name."),
    fields.TIMESTAMP_NS_MIN,
    fields.TIMESTAMP_NS_MAX,
]

_LONG_FIELDS = [
    *_LS_FIELDS,
    fields.SIZE_BYTES,
    fields.CREATED_NS,
    Field("topics", "list", "Names of the topics.", truncate=True),
    fields.USER_METADATA,
]


def _sequence_record(
    handler: SequenceHandler, with_user_metadata: bool
) -> Optional[Record]:
    """Build the record of a sequence.

    Args:
        handler (SequenceHandler): The handler of the sequence.
        with_user_metadata (bool): Whether the record holds the user metadata, which is
            read from the server.

    Returns:
        Optional[Record]: The record, or `None` if the sequence no longer exists when its
            user metadata is read.
    """
    record: Record = {
        "locator": handler.name,
        "size_bytes": handler.total_size_bytes,
        "created_ns": handler.created_timestamp,
        "timestamp_ns_min": handler.timestamp_ns_min,
        "timestamp_ns_max": handler.timestamp_ns_max,
        "topics": handler.topics,
    }
    if with_user_metadata:
        try:
            record["user_metadata"] = fields.read_user_metadata(handler)
        except SequenceNotFoundError:
            return None
    return record


@app.command(
    name="ls",
    cls=MosaicoCommand,
    help="List sequences.",
    epilog=fields_help(
        _LONG_FIELDS,
        note="Without --long, only locator, timestamp_ns_min and timestamp_ns_max.",
    ),
)
def list_sequences(
    ctx: typer.Context,
    locator: Optional[str] = typer.Option(
        None,
        "--locator",
        help="Locator search pattern (supports glob-style * wildcards).",
    ),
    created_after: Optional[int] = typer.Option(
        None,
        "--created-after",
        help="Filter sequences created after this timestamp (epoch ns).",
    ),
    created_before: Optional[int] = typer.Option(
        None,
        "--created-before",
        help="Filter sequences created before this timestamp (epoch ns).",
    ),
    metadata: Optional[List[str]] = typer.Option(
        None,
        "--metadata",
        "-m",
        help="Filter by user metadata KEY=VALUE. Can be repeated for multiple logical AND conditions.",
    ),
    limit: Optional[int] = typer.Option(
        None, "--limit", min=1, help="Maximum number of sequence results to return."
    ),
    long: LongOption = False,
    output: OutputOption = None,
    no_header: NoHeaderOption = False,
) -> None:
    output = resolve_output(output)
    output_fields = _LONG_FIELDS if long and output != OutputFormat.CSV else _LS_FIELDS
    with_user_metadata = fields.USER_METADATA in output_fields
    spinner = make_spinner("Querying sequences")
    if output == OutputFormat.TABLE and sys.stdout.isatty():
        spinner.start()
    profile: MosaicoProfile = ctx.obj

    records: List[Record] = []
    try:
        with MosaicoClient.connect(
            host=profile.host,
            port=profile.port,
            api_key=profile.api_key,
            tls_cert_path=profile.tls_cert_path,
            enable_tls=profile.enable_tls,
        ) as client:
            query = QuerySequence().with_name_match(locator if locator else "*")

            if created_after or created_before:
                query = query.with_created_timestamp(
                    time_start=created_after if created_after else None,
                    time_end=created_before if created_before else None,
                )

            if metadata:
                for md in metadata:
                    if "=" not in md:
                        print_message(
                            f"Invalid metadata filter '{md}'. Expected format KEY=VALUE."
                        )
                        raise typer.Exit(code=1)
                    key, value = md.split("=", 1)
                    query = query.with_user_metadata(key, eq=value)

            results = client.query(query) or []
            for item in results[:limit] if limit else results:
                try:
                    handler = client.sequence_handler(item.sequence.name)
                except SequenceNotFoundError:
                    continue
                record = _sequence_record(handler, with_user_metadata)
                if record is not None:
                    records.append(record)
    finally:
        spinner.stop()

    if not records:
        print_message("no sequences match your search")

    render(
        records,
        output_fields,
        output,
        header=not no_header,
        summary=f"Showing {len(records)} sequence{'' if len(records) == 1 else 's'}",
    )


@app.command(
    name="stat",
    cls=MosaicoCommand,
    help="Show every field of one or more sequences, one record per line.",
    epilog=fields_help(_LONG_FIELDS),
)
def stat_sequence(
    ctx: typer.Context,
    handlers: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Sequence handler(s) as 'name,tsmin,tsmax'. Omit to read them from "
            "stdin, as csv or as tsv with a header row."
        ),
    ] = None,
    output: OutputOption = None,
    no_header: NoHeaderOption = False,
) -> None:
    output = resolve_output(output)
    try:
        requested = read_handlers(handlers)
    except ValueError as e:
        print_message(str(e))
        raise typer.Exit(code=1)

    output_fields = _LS_FIELDS if output == OutputFormat.CSV else _LONG_FIELDS
    with_user_metadata = fields.USER_METADATA in output_fields
    spinner = make_spinner("Fetching sequences")
    if output == OutputFormat.TABLE and sys.stdout.isatty():
        spinner.start()

    profile: MosaicoProfile = ctx.obj
    records: List[Record] = []
    failed = False
    try:
        with MosaicoClient.connect(
            host=profile.host,
            port=profile.port,
            api_key=profile.api_key,
            tls_cert_path=profile.tls_cert_path,
            enable_tls=profile.enable_tls,
        ) as client:
            for item in requested:
                try:
                    handler = client.sequence_handler(item.locator)
                    record = _sequence_record(handler, with_user_metadata)
                except (SequenceNotFoundError, InvalidArgumentError):
                    record = None
                if record is None:
                    print_message(f"Sequence '{item.locator}' not found.")
                    failed = True
                    continue
                records.append(record)
    finally:
        spinner.stop()

    render(
        records,
        output_fields,
        output,
        header=not no_header,
    )
    if failed:
        raise typer.Exit(code=1)


def _parse_sequence_locator(raw: str) -> Optional[str]:
    from mosaicolabs.helpers.helpers import sanitize_sequence_name

    name = sanitize_sequence_name(raw)
    if not name or "/" in name:
        return None
    return name


_SEQUENCE_TARGET = NotificationTarget(
    kind="sequence",
    parse_locator=_parse_sequence_locator,
    list_notifications=lambda client, name: client.list_sequence_notifications(name),
    clear_notifications=lambda client, name: client.clear_sequence_notifications(name),
)

notification_app = typer.Typer(no_args_is_help=True)
app.add_typer(
    notification_app,
    name="notification",
    help="List and purge sequence notifications.",
)


@notification_app.command(name="ls")
def list_sequence_notifications(
    ctx: typer.Context,
    locators: Annotated[
        Optional[List[str]],
        typer.Argument(help="Sequence locator(s). Omit to read from stdin."),
    ] = None,
    output: Optional[OutputFormat] = typer.Option(
        None,
        "--output",
        "-o",
        help="Force output format. Automatically inferred if omitted.",
    ),
) -> None:
    """
    List the notifications of one or more sequences.
    """
    list_notifications(ctx, _SEQUENCE_TARGET, locators, output)


@notification_app.command(name="purge")
def purge_sequence_notifications(
    ctx: typer.Context,
    locators: Annotated[
        Optional[List[str]],
        typer.Argument(help="Sequence locator(s). Omit to read from stdin."),
    ] = None,
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Skip the confirmation prompt. Required when reading from stdin.",
    ),
) -> None:
    """
    Delete all notifications of one or more sequences.
    """
    purge_notifications(ctx, _SEQUENCE_TARGET, locators, force)
