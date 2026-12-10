import os
import shutil
import subprocess
from pathlib import Path

import pyarrow as pa
import pytest

import mosaicolabs as m
from mosaicolabs import Message
from mosaicolabs.models.core.helpers import resolve_ontology_class

ROOT = Path(__file__).resolve().parents[4]
TAGS = [
    "CameraInfo",
    "FrameTransform",
    "RobotJoint",
    "MotionState",
    "BatteryState",
    "String",
]
ROWS = 300


def stand_ins(port: int, *args: str) -> str:
    if not os.environ.get("MOSAICO_TEST_STAND_INS"):
        pytest.skip("set MOSAICO_TEST_STAND_INS=1 to build and run the Rust stand-ins")
    cargo = shutil.which("cargo")
    if cargo is None:
        pytest.skip("cargo not found")
    done = subprocess.run(
        [
            cargo,
            "run",
            "-q",
            "-p",
            "mosaico-ontology",
            "--example",
            "stand_ins",
            "--",
            *args,
        ],
        cwd=ROOT,
        env={**os.environ, "MOSAICO_PORT": str(port)},
        capture_output=True,
        text=True,
        timeout=1200,
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_stand_in_schemas(port: int) -> None:
    schemas = dict(line.split() for line in stand_ins(port, "schemas").splitlines())
    assert sorted(schemas) == sorted(TAGS)
    for tag, hexed in schemas.items():
        rust = pa.ipc.open_stream(bytes.fromhex(hexed)).schema
        python = Message._get_schema(resolve_ontology_class(ontology_tag=tag))
        assert rust.equals(python, check_metadata=False), (
            f"{tag}\nrust:\n{rust}\npython:\n{python}"
        )
        shown = [
            schema.to_string(show_field_metadata=False, show_schema_metadata=False)
            for schema in (rust, python)
        ]
        assert shown[0] == shown[1], tag


def test_python_reads_stand_ins(client: m.MosaicoClient, name: str, port: int) -> None:
    stand_ins(port, "write", name)
    for tag in TAGS:
        ontology = resolve_ontology_class(ontology_tag=tag)
        handler = client.topic_handler(name, f"/{tag}", ontology_type=ontology)
        stored = handler.to_arrow()
        messages = list(handler.get_data_streamer())
        assert len(messages) == stored.num_rows == ROWS, tag
        objects = [msg.get_data() for msg in messages]
        assert all(type(obj) is ontology for obj in objects), tag
        encoded = [
            Message(timestamp_ns=msg.timestamp_ns, data=obj)._encode()
            for msg, obj in zip(messages, objects)
        ]
        again = pa.RecordBatch.from_pylist(
            encoded, schema=Message._get_schema(ontology)
        )
        assert again.to_pylist() == stored.to_pylist(), tag
