"""Hatchling build hook for compiling shared mosaicod .proto schemas."""

import re
import shutil
import tempfile
from pathlib import Path
from typing import Any, Dict

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

_IMPORT_RE = re.compile(r"^from mosaico\.v1 import", re.MULTILINE)
_IMPORT_REPLACEMENT = "from mosaicolabs.proto.v1 import"


class ProtobufBuildHook(BuildHookInterface):
    """Compile repo-root .proto schemas into mosaicolabs.proto.v1 bindings."""

    PLUGIN_NAME = "custom"

    def initialize(self, version: str, build_data: Dict[str, Any]) -> None:
        """Compile .proto schemas or verify pre-compiled stubs when building wheels.

        Args:
            version (str): Hatchling build version identifier (e.g. ``standard`` or ``editable``).
            build_data (Dict[str, Any]): Mutable Hatchling build configuration mapping.

        Raises:
            FileNotFoundError: If building from an unpacked sdist without pre-compiled stubs.
            RuntimeError: If no schemas exist or ``grpc_tools.protoc`` fails.
        """
        sdk_root = Path(self.root)
        proto_root = (sdk_root / ".." / "proto").resolve()
        proto_dir = proto_root / "mosaico" / "v1"
        out_dir = sdk_root / "src" / "mosaicolabs" / "proto" / "v1"

        if proto_dir.exists():
            self._compile_protos(proto_root, proto_dir, out_dir)
        else:
            self._verify_precompiled_stubs(proto_dir, out_dir)

    def _compile_protos(self, proto_root: Path, proto_dir: Path, out_dir: Path) -> None:
        import grpc_tools
        from grpc_tools import protoc

        proto_files = sorted(proto_dir.glob("*.proto"))
        if not proto_files:
            raise RuntimeError(f"No .proto files found in {proto_dir}")

        out_dir.mkdir(parents=True, exist_ok=True)
        builtin_proto_root = Path(grpc_tools.__file__).resolve().parent / "_proto"

        with tempfile.TemporaryDirectory() as tmp_dir:
            scratch = Path(tmp_dir)
            args = [
                "protoc",
                f"-I{proto_root}",
                f"-I{builtin_proto_root}",
                f"--python_out={scratch}",
                f"--pyi_out={scratch}",
                *[str(path) for path in proto_files],
            ]
            exit_code = protoc.main(args)
            if exit_code != 0:
                raise RuntimeError(
                    f"grpc_tools.protoc failed with exit code {exit_code}"
                )

            generated_dir = scratch / "mosaico" / "v1"
            generated_files = sorted(
                [*generated_dir.glob("*_pb2.py"), *generated_dir.glob("*_pb2.pyi")]
            )
            if not generated_files:
                raise RuntimeError(
                    f"grpc_tools.protoc produced no files in {generated_dir}"
                )

            # Clear previously generated stubs so deleted .proto files do not leave stale modules.
            for old_file in [*out_dir.glob("*_pb2.py"), *out_dir.glob("*_pb2.pyi")]:
                old_file.unlink()

            for generated_file in generated_files:
                content = generated_file.read_text(encoding="utf-8")
                rewritten = _IMPORT_RE.sub(_IMPORT_REPLACEMENT, content)
                target = out_dir / generated_file.name
                target.write_text(rewritten, encoding="utf-8")
                shutil.copystat(generated_file, target)

    def _verify_precompiled_stubs(self, proto_dir: Path, out_dir: Path) -> None:
        # Unpacked sdists have no sibling ../proto directory; stage 1 already bundled *_pb2 artifacts.
        existing = list(out_dir.glob("*_pb2.py"))
        if not existing:
            raise FileNotFoundError(
                f"Proto directory '{proto_dir}' does not exist and no pre-compiled "
                f"stubs were found in '{out_dir}'."
            )
