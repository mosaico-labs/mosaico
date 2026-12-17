"""
Ontology queries over topics that share an ontology tag but were written with
different schemas.

Bridges such as MCAP and ROS ingest custom message types, so two topics can
report the same tag with schemas that differ in shape. A query on that tag must
keep returning the topics it matches, whatever the schemas of the other topics
under the same tag look like.
"""

from typing import Any, Dict, Iterator, List

import pyarrow as pa
import pytest

from mosaicolabs.comm.mosaico_client import MosaicoClient
from mosaicolabs.enum.session_level_error_policy import SessionLevelErrorPolicy
from mosaicolabs.models.core.helpers import resolve_ontology_class
from mosaicolabs.models.core.message import Message
from mosaicolabs.query.builders import QueryOntologyCatalog
from mosaicolabs.query.queryable_fields import QueryableNumeric

TOPIC_NAME = "/sensors/temperature"

CELSIUS_STRUCT = pa.struct([pa.field("celsius", pa.float32())])

BASE_SCHEMA = pa.struct([pa.field("temperature", CELSIUS_STRUCT, nullable=False)])
BASE_PAYLOAD: Dict[str, Any] = {"temperature": {"celsius": 21.5}}


@pytest.fixture
def sequences_to_delete(mosaico_client: MosaicoClient) -> Iterator[List[str]]:
    """Collects the sequences created by a test and deletes them afterwards, even on failure."""
    names: List[str] = []
    yield names
    for name in names:
        try:
            mosaico_client.sequence_delete(name)
        except Exception:
            pass


def _upload(
    client: MosaicoClient,
    sequences: List[str],
    sequence_name: str,
    tag: str,
    schema: pa.StructType,
    payload: Dict[str, Any],
) -> None:
    ontology_class = resolve_ontology_class(ontology_tag=tag, schema=schema)
    sequences.append(sequence_name)
    with client.sequence_create(
        sequence_name, {}, on_error=SessionLevelErrorPolicy.Delete
    ) as seqw:
        tw = seqw.topic_create(TOPIC_NAME, {}, ontology_class)
        assert tw is not None
        tw.push(Message(timestamp_ns=1, data=ontology_class(raw_data=payload)))


def _matching_sequences(client: MosaicoClient, field: str) -> List[str]:
    query_resp = client.query(
        QueryOntologyCatalog().with_expression(QueryableNumeric(field).lt(22.0))
    )
    assert query_resp is not None
    return sorted(item.sequence.name for item in query_resp)


@pytest.mark.parametrize(
    "variant, variant_schema, variant_payload, variant_matches",
    [
        (
            "celsius_string",
            pa.struct(
                [
                    pa.field(
                        "temperature",
                        pa.struct([pa.field("celsius", pa.string())]),
                        nullable=False,
                    )
                ]
            ),
            {"temperature": {"celsius": "21.5"}},
            False,
        ),
        (
            "celsius_int",
            pa.struct(
                [
                    pa.field(
                        "temperature",
                        pa.struct([pa.field("celsius", pa.int32())]),
                        nullable=False,
                    )
                ]
            ),
            {"temperature": {"celsius": 21}},
            True,
        ),
        (
            "celsius_struct",
            pa.struct(
                [
                    pa.field(
                        "temperature",
                        pa.struct(
                            [
                                pa.field(
                                    "celsius",
                                    pa.struct([pa.field("value", pa.float32())]),
                                )
                            ]
                        ),
                        nullable=False,
                    )
                ]
            ),
            {"temperature": {"celsius": {"value": 21.5}}},
            False,
        ),
        (
            "temperature_string",
            pa.struct([pa.field("temperature", pa.string(), nullable=False)]),
            {"temperature": "21.5 C"},
            False,
        ),
        (
            "temperature_other_struct",
            pa.struct(
                [
                    pa.field(
                        "temperature",
                        pa.struct([pa.field("kelvin", pa.float32())]),
                        nullable=False,
                    )
                ]
            ),
            {"temperature": {"kelvin": 295.0}},
            False,
        ),
    ],
    ids=[
        "celsius_string",
        "celsius_int",
        "celsius_struct",
        "temperature_string",
        "temperature_other_struct",
    ],
)
def test_query_field_with_different_shape_under_same_tag(
    mosaico_client: MosaicoClient,
    sequences_to_delete: List[str],
    variant: str,
    variant_schema: pa.StructType,
    variant_payload: Dict[str, Any],
    variant_matches: bool,
):
    """A field that changes type or structure in another topic does not break the query."""
    tag = f"schema_variant_{variant}"
    base_seq, variant_seq = f"{tag}_base", f"{tag}_variant"
    field = f"{tag}.temperature.celsius"

    _upload(
        mosaico_client, sequences_to_delete, base_seq, tag, BASE_SCHEMA, BASE_PAYLOAD
    )
    assert _matching_sequences(mosaico_client, field) == [base_seq]

    _upload(
        mosaico_client,
        sequences_to_delete,
        variant_seq,
        tag,
        variant_schema,
        variant_payload,
    )
    expected = sorted([base_seq, variant_seq]) if variant_matches else [base_seq]
    assert _matching_sequences(mosaico_client, field) == expected


@pytest.mark.xfail(
    strict=True,
    raises=pa.ArrowInvalid,
    reason="A list specifier fails the whole query when the field is not a list "
    "in another topic with the same tag.",
)
def test_query_list_specifier_with_non_list_variant_under_same_tag(
    mosaico_client: MosaicoClient,
    sequences_to_delete: List[str],
):
    """`[?]` keeps matching the topics where the field is a list when another topic stores a struct."""
    tag = "schema_variant_list_specifier"
    list_seq, struct_seq = f"{tag}_list", f"{tag}_struct"
    field = f"{tag}.temperature[?].celsius"

    list_schema = pa.struct(
        [pa.field("temperature", pa.list_(CELSIUS_STRUCT), nullable=False)]
    )
    _upload(
        mosaico_client,
        sequences_to_delete,
        list_seq,
        tag,
        list_schema,
        {"temperature": [{"celsius": 21.5}]},
    )
    assert _matching_sequences(mosaico_client, field) == [list_seq]

    _upload(
        mosaico_client, sequences_to_delete, struct_seq, tag, BASE_SCHEMA, BASE_PAYLOAD
    )
    assert _matching_sequences(mosaico_client, field) == [list_seq]


def test_query_list_specifier_on_field_never_a_list(
    mosaico_client: MosaicoClient,
    sequences_to_delete: List[str],
):
    """`[?]` on a field that is not a list in any topic under the tag is rejected."""
    tag = "schema_variant_never_list"

    _upload(
        mosaico_client,
        sequences_to_delete,
        f"{tag}_base",
        tag,
        BASE_SCHEMA,
        BASE_PAYLOAD,
    )
    with pytest.raises(pa.ArrowInvalid, match="expected list type"):
        _matching_sequences(mosaico_client, f"{tag}.temperature[?].celsius")
