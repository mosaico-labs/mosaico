import base64
import json
import sys
from typing import TYPE_CHECKING, List, Optional

import typer
from typing_extensions import Annotated

from mosaicolabs_cli.utils import fields
from mosaicolabs_cli.utils.config import (
    _flatten_metadata,
    console,
    error_console,
)
from mosaicolabs_cli.utils.mosaico_profile import MosaicoProfile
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

if TYPE_CHECKING:
    from mosaicolabs import TopicHandler

app = typer.Typer(no_args_is_help=True)


@app.callback()
def _require_profile(ctx: typer.Context):
    if ctx.resilient_parsing:
        return
    profile: MosaicoProfile = ctx.obj
    if not profile or not profile.host:
        error_console.print(
            "[bold red]Error:[/bold red] No default profile found. "
            "Set a default profile or specify one using --profile."
        )
        raise typer.Exit(code=1)


_LS_FIELDS = [
    Field("locator", "str", "Topic path, as `<sequence>/<topic>`."),
    fields.TIMESTAMP_NS_MIN,
    fields.TIMESTAMP_NS_MAX,
]

_LONG_FIELDS = [
    _LS_FIELDS[0],
    fields.SIZE_BYTES,
    fields.CREATED_NS,
    fields.TIMESTAMP_NS_MIN,
    fields.TIMESTAMP_NS_MAX,
    Field("ontology", "str", "Ontology tag of the messages."),
    fields.USER_METADATA,
]


def _topic_record(locator: str, handler: "TopicHandler") -> Record:
    return {
        "locator": locator,
        "size_bytes": handler.total_size_bytes,
        "created_ns": handler.created_timestamp,
        "timestamp_ns_min": handler.timestamp_ns_min,
        "timestamp_ns_max": handler.timestamp_ns_max,
        "ontology": handler.ontology_tag,
        "user_metadata": handler.user_metadata,
    }


@app.command(
    name="ls",
    help="List topics.\n\n"
    + fields_help(_LONG_FIELDS)
    + "\n\nWithout --long, only locator, timestamp_ns_min and timestamp_ns_max.",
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
    spinner = error_console.status("[bold cyan]Querying topics...")
    if output == OutputFormat.TABLE and sys.stdout.isatty():
        spinner.start()
    from mosaicolabs import MosaicoClient, QueryTopic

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
                        error_console.print(
                            f"Invalid metadata filter '{md}'. Expected format KEY=VALUE."
                        )
                        raise typer.Exit(code=1)
                    key, value = md.split("=", 1)
                    query = query.with_user_metadata(key, eq=value)

            results = client.query(query) or []
            for item in results[:limit] if limit else results:
                for topic in item.topics:
                    handler = client.topic_handler(item.sequence.name, topic.name)
                    if handler:
                        records.append(
                            _topic_record(f"{item.sequence.name}{topic.name}", handler)
                        )
                    else:
                        error_console.print(
                            f"[bold red]Error:[/bold red] Topic '{topic.name}' in sequence '{item.sequence.name}' not found."
                        )
    finally:
        spinner.stop()

    if not records:
        error_console.print("No topics found matching the criteria.")

    render(
        records,
        _LONG_FIELDS if long and output != OutputFormat.CSV else _LS_FIELDS,
        output,
        header=not no_header,
        title="Mosaico Topic ls Results",
    )


@app.command(name="stat")
def stat_topic(
    ctx: typer.Context,
    handlers: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Topic handler(s) as 'name,tsmin,tsmax'. Omit to read from stdin."
        ),
    ] = None,
) -> None:
    """
    Show detailed information about one or more topics.

    Each handler is a comma-separated string: name,timestamp_ns_min,timestamp_ns_max
    """
    spinner = console.status("[bold cyan]Fetching topics...")
    if sys.stdout.isatty():
        spinner.start()
    from mosaicolabs import MosaicoClient

    profile: MosaicoProfile = ctx.obj

    try:
        # Resolve topic handlers: args > stdin
        if not handlers:
            if sys.stdin.isatty():
                error_console.print(
                    "[bold red]Error:[/bold red] No topic handlers provided. Pass as arguments or pipe via stdin."
                )
                raise typer.Exit(code=1)
            handlers = [line.strip() for line in sys.stdin if line.strip()]

        if not handlers:
            error_console.print(
                "[bold red]Error:[/bold red] No topic handlers received."
            )
            raise typer.Exit(code=1)

        with MosaicoClient.connect(
            host=profile.host,
            port=profile.port,
            api_key=profile.api_key,
            tls_cert_path=profile.tls_cert_path,
            enable_tls=profile.enable_tls,
        ) as client:
            output_blocks = []
            for raw in handlers:
                parts = raw.split(",")
                if len(parts) != 3:
                    error_console.print(
                        f"[bold red]Error:[/bold red] Invalid handler format '{raw}'. Expected 'name,tsmin,tsmax'."
                    )
                    continue

                name = parts[0].strip()

                sequence_name = None
                topic_name = None
                if "/" in name:
                    sequence_name, topic_name = name.split("/", 1)

                handler = client.topic_handler(sequence_name, topic_name)

                if not handler:
                    error_console.print(
                        f"[bold red]Error:[/bold red] Topic '{name}' not found."
                    )
                    continue

                block = []
                block.append(f"[bold cyan]Topic:[/bold cyan] {name}")
                block.append(f"  Created:    {handler.created_timestamp}")
                block.append(f"  Size:       {handler.total_size_bytes} bytes")
                block.append(f"  Ontology:   {handler.ontology_tag}")
                block.append(
                    f"  Time range: {handler.timestamp_ns_min} - {handler.timestamp_ns_max}"
                )
                metadata_str = ", ".join(_flatten_metadata(handler.user_metadata))
                if metadata_str:
                    block.append(f"  Metadata:   {metadata_str}")
                output_blocks.append(block)
    finally:
        spinner.stop()

    for block in output_blocks:
        for line in block:
            console.print(line)
        console.print()


@app.command(name="mcat")
def mcat_topic(
    ctx: typer.Context,
    handlers: Annotated[
        Optional[List[str]],
        typer.Argument(
            help="Topic handler(s) as 'name,tsmin,tsmax'. Omit to read from stdin."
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
    from mosaicolabs import MosaicoClient

    profile: MosaicoProfile = ctx.obj

    # Resolve topic handlers: args > stdin
    if not handlers:
        if sys.stdin.isatty():
            error_console.print(
                "[bold red]Error:[/bold red] No topic handlers provided. Pass as arguments or pipe via stdin."
            )
            raise typer.Exit(code=1)
        handlers = [line.strip() for line in sys.stdin if line.strip()]

    if not handlers:
        error_console.print("[bold red]Error:[/bold red] No topic handlers received.")
        raise typer.Exit(code=1)

    # Parse and merge handlers by locator (min ts_start, max ts_end)
    merged: dict[str, list[int]] = {}
    for raw in handlers:
        parts = raw.split(",")
        if len(parts) != 3:
            error_console.print(
                f"[bold red]Error:[/bold red] Invalid handler format '{raw}'. Expected 'name,tsmin,tsmax'."
            )
            continue
        name, ts_min_str, ts_max_str = (
            parts[0].strip(),
            parts[1].strip(),
            parts[2].strip(),
        )
        ts_min, ts_max = int(ts_min_str), int(ts_max_str)
        if name in merged:
            merged[name][0] = min(merged[name][0], ts_min)
            merged[name][1] = max(merged[name][1], ts_max)
        else:
            merged[name] = [ts_min, ts_max]

    with MosaicoClient.connect(
        host=profile.host,
        port=profile.port,
        api_key=profile.api_key,
        tls_cert_path=profile.tls_cert_path,
        enable_tls=profile.enable_tls,
    ) as client:
        for name, (ts_min, ts_max) in merged.items():
            sequence_name = None
            topic_name = None
            if "/" in name:
                sequence_name, topic_name = name.split("/", 1)

            handler = client.topic_handler(sequence_name, topic_name)
            if not handler:
                error_console.print(
                    f"[bold red]Error:[/bold red] Topic '{name}' not found."
                )
                continue

            # Handler triplets are closed [min, max] (first and last sample),
            # while the streamer's end bound is exclusive.
            streamer = handler.get_data_streamer(ts_min, ts_max + 1)

            msg_index = 0
            start = fromIndex or 0
            emitted = 0

            for message in streamer:
                if msg_index < start:
                    msg_index += 1
                    continue

                payload = message.data.model_dump()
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
