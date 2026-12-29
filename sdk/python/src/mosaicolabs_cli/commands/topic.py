import base64
import json
import sys
from typing import Dict, List, Optional, Tuple

import typer
from typing_extensions import Annotated

from mosaicolabs import (
    InvalidArgumentError,
    MosaicoClient,
    NotFoundError,
    QueryTopic,
    TopicHandler,
)
from mosaicolabs_cli.utils import fields
from mosaicolabs_cli.utils.config import make_spinner, print_message
from mosaicolabs_cli.utils.handlers import Handler, read_handlers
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
    Field("locator", "str", "Topic path, as `<sequence>/<topic>`."),
    fields.TIMESTAMP_NS_MIN,
    fields.TIMESTAMP_NS_MAX,
]

_LONG_FIELDS = [
    *_LS_FIELDS,
    fields.SIZE_BYTES,
    fields.CREATED_NS,
    Field("ontology", "str", "Ontology tag of the messages."),
    fields.USER_METADATA,
]


def _topic_record(
    locator: str, handler: TopicHandler, with_user_metadata: bool
) -> Optional[Record]:
    """Build the record of a topic.

    Args:
        locator (str): The locator of the topic, as `<sequence>/<topic>`.
        handler (TopicHandler): The handler of the topic.
        with_user_metadata (bool): Whether the record holds the user metadata, which is
            read from the server.

    Returns:
        Optional[Record]: The record, or `None` if the topic no longer exists when its
            user metadata is read.
    """
    record: Record = {
        "locator": locator,
        "size_bytes": handler.total_size_bytes,
        "created_ns": handler.created_timestamp,
        "timestamp_ns_min": handler.timestamp_ns_min,
        "timestamp_ns_max": handler.timestamp_ns_max,
        "ontology": handler.ontology_tag,
    }
    if with_user_metadata:
        try:
            record["user_metadata"] = fields.read_user_metadata(handler)
        except NotFoundError:
            return None
    return record


@app.command(
    name="ls",
    cls=MosaicoCommand,
    help="List topics.",
    epilog=fields_help(
        _LONG_FIELDS,
        note="Without --long, only locator, timestamp_ns_min and timestamp_ns_max.",
    ),
)
def list_topics(
    ctx: typer.Context,
    locator: Optional[str] = typer.Option(
        None,
        "--locator",
        help="Locator search pattern (supports glob-style * wildcards).",
    ),
    metadata: Optional[List[str]] = typer.Option(
        None,
        "--metadata",
        "-m",
        help="Filter by user metadata KEY=VALUE. Logical AND will be applied if multiple --metadata options are provided.",
    ),
    limit: Optional[int] = typer.Option(
        None, "--limit", help="Maximum number of topic results to return."
    ),
    long: LongOption = False,
    output: OutputOption = None,
    no_header: NoHeaderOption = False,
):
    output = resolve_output(output)
    output_fields = _LONG_FIELDS if long and output != OutputFormat.CSV else _LS_FIELDS
    with_user_metadata = fields.USER_METADATA in output_fields
    spinner = make_spinner("Querying topics")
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
            query = QueryTopic().with_name_match(locator if locator else "*")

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
                for topic in item.topics:
                    try:
                        handler = client.topic_handler(item.sequence.name, topic.name)
                        record = _topic_record(
                            f"{item.sequence.name}{topic.name}",
                            handler,
                            with_user_metadata,
                        )
                    except NotFoundError:
                        record = None
                    if record is None:
                        print_message(
                            f"Topic '{topic.name}' in sequence '{item.sequence.name}' not found."
                        )
                        continue
                    records.append(record)
    finally:
        spinner.stop()

    if not records:
        print_message("no topics match your search")

    render(
        records,
        output_fields,
        output,
        header=not no_header,
        summary=f"Showing {len(records)} topic{'' if len(records) == 1 else 's'}",
    )


@app.command(
    name="stat",
    cls=MosaicoCommand,
    help="Show every field of one or more topics, one record per line.",
    epilog=fields_help(_LONG_FIELDS),
)
def stat_topic(
    ctx: typer.Context,
    handlers: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Topic handler(s) as 'name,tsmin,tsmax'. Omit to read them from "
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
    spinner = make_spinner("Fetching topics")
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
                handler = _open_topic(client, item.locator)
                record = (
                    _topic_record(item.locator, handler, with_user_metadata)
                    if handler is not None
                    else None
                )
                if record is None:
                    print_message(f"Topic '{item.locator}' not found.")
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


def _open_topic(client: MosaicoClient, locator: str) -> Optional[TopicHandler]:
    """Open the topic of a `sequence/topic` locator.

    Args:
        client (MosaicoClient): The connected client.
        locator (str): The locator, as `sequence/topic`.

    Returns:
        Optional[TopicHandler]: The handler of the topic, or `None` if the locator has no
            `/`, names an invalid sequence or topic, or the topic does not exist.
    """
    if "/" not in locator:
        return None
    sequence_name, topic_name = locator.split("/", 1)
    try:
        return client.topic_handler(sequence_name, topic_name)
    except (NotFoundError, InvalidArgumentError):
        return None


def _merge_ranges(
    handlers: List[Handler],
) -> Dict[str, Tuple[Optional[int], Optional[int]]]:
    """Merge the time ranges of handlers with the same locator.

    A missing bound means the range is open on that side.
    """
    merged: Dict[str, Tuple[Optional[int], Optional[int]]] = {}
    for item in handlers:
        ts_min, ts_max = item.timestamp_ns_min, item.timestamp_ns_max
        if item.locator in merged:
            prev_min, prev_max = merged[item.locator]
            ts_min = (
                None if prev_min is None or ts_min is None else min(prev_min, ts_min)
            )
            ts_max = (
                None if prev_max is None or ts_max is None else max(prev_max, ts_max)
            )
        merged[item.locator] = (ts_min, ts_max)
    return merged


@app.command(name="mcat", cls=MosaicoCommand)
def mcat_topic(
    ctx: typer.Context,
    handlers: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Topic handler(s) as 'name,tsmin,tsmax'. Omit to read them from "
            "stdin, as csv or as tsv with a header row."
        ),
    ] = None,
    fromIndex: Optional[int] = typer.Option(
        None, "--from-index", help="Starting index of messages to output (0-based)."
    ),
    count: Optional[int] = typer.Option(
        None,
        "--count",
        help="Number of messages to output. If omitted, outputs all messages from the starting index.",
    ),
) -> None:
    """
    Output raw topic data to stdout as JSON Lines.

    When multiple handlers share the same topic locator but different time ranges,
    the ranges are merged (min start, max end) into a single stream.
    """

    profile: MosaicoProfile = ctx.obj

    try:
        merged = _merge_ranges(read_handlers(handlers))
    except ValueError as e:
        print_message(str(e))
        raise typer.Exit(code=1)

    with MosaicoClient.connect(
        host=profile.host,
        port=profile.port,
        api_key=profile.api_key,
        tls_cert_path=profile.tls_cert_path,
        enable_tls=profile.enable_tls,
    ) as client:
        # Open every topic first, so that a missing one doesn't leave a partial output
        opened: Dict[str, TopicHandler] = {}
        for name in merged:
            handler = _open_topic(client, name)
            if handler is None:
                print_message(f"Topic '{name}' not found.")
            else:
                opened[name] = handler
        if len(opened) < len(merged):
            raise typer.Exit(code=1)

        for name, handler in opened.items():
            ts_min, ts_max = merged[name]
            topic_name = name.split("/", 1)[1]

            # Handler triplets are closed [min, max] (first and last sample),
            # while the streamer's end bound is exclusive.
            streamer = handler.get_data_streamer(
                ts_min, None if ts_max is None else ts_max + 1
            )

            msg_index = 0
            start = fromIndex or 0
            emitted = 0

            for message in streamer:
                if msg_index < start:
                    msg_index += 1
                    continue

                payload = message.get_data().model_dump()
                # Convert bytes fields to base64 for JSON serialization
                for key, value in payload.items():
                    if isinstance(value, bytes):
                        payload[key] = base64.b64encode(value).decode("ascii")
                payload["_timestamp"] = message.timestamp_ns
                payload["_topic"] = topic_name
                payload["_ontology"] = message.ontology_tag()
                print(json.dumps(payload))
                sys.stdout.flush()

                emitted += 1
                msg_index += 1

                if count is not None and emitted >= count:
                    break


def _parse_topic_locator(raw: str) -> Optional[Tuple[str, str]]:
    """Parse 'SEQUENCE/TOPIC' into (sequence, '/topic'), or None if invalid."""
    from mosaicolabs.helpers.helpers import unpack_topic_full_path

    unpacked = unpack_topic_full_path(raw)
    if unpacked is None:
        return None
    sequence_name, topic_name = unpacked
    if not sequence_name or topic_name == "/":
        return None
    return sequence_name, topic_name


_TOPIC_TARGET = NotificationTarget(
    kind="topic",
    parse_locator=_parse_topic_locator,
    list_notifications=lambda client, locator: client.list_topic_notifications(
        *locator
    ),
    clear_notifications=lambda client, locator: client.clear_topic_notifications(
        *locator
    ),
    format_locator=lambda locator: "".join(locator),
)

notification_app = typer.Typer(no_args_is_help=True)
app.add_typer(
    notification_app,
    name="notification",
    help="List and purge topic notifications.",
)


@notification_app.command(name="ls")
def list_topic_notifications(
    ctx: typer.Context,
    locators: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Topic locator(s) as 'SEQUENCE/TOPIC'. Omit to read from stdin."
        ),
    ] = None,
    output: Optional[OutputFormat] = typer.Option(
        None,
        "--output",
        "-o",
        help="Force output format. Automatically inferred if omitted.",
    ),
) -> None:
    """
    List the notifications of one or more topics.
    """
    list_notifications(ctx, _TOPIC_TARGET, locators, output)


@notification_app.command(name="purge")
def purge_topic_notifications(
    ctx: typer.Context,
    locators: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Topic locator(s) as 'SEQUENCE/TOPIC'. Omit to read from stdin."
        ),
    ] = None,
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Skip the confirmation prompt. Required when reading from stdin.",
    ),
) -> None:
    """
    Delete all notifications of one or more topics.
    """
    purge_notifications(ctx, _TOPIC_TARGET, locators, force)
