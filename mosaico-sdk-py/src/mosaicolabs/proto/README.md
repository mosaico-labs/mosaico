# mosaicod wire-protocol bindings

`v1/*_pb2.py` and `v1/*_pb2.pyi` are generated from the schema shared with the
`mosaicod` server at the repo root (`proto/mosaico/v1/*.proto` — the same
files `mosaicod-proto`'s Rust `build.rs` consumes). They define the `do_action`
request/response messages and the Arrow Flight `cmd`/`app_metadata` payloads
this SDK speaks on the wire.

## Automatic Build-Time Compilation

These bindings are **not** committed to Git. Instead, [hatch_build.py](../../../hatch_build.py)
automatically compiles them using `grpcio-tools` (which bundles a hermetic
`protoc` binary) whenever the SDK is installed or built:

- `uv sync` / `pip install -e .` (editable installs; `[tool.uv] cache-keys` watches `../proto/**/*.proto`)
- `uv build` (packs generated bindings as Hatchling `artifacts` into both sdist and wheel)

End users installing pre-built wheels never need `protoc` or `grpcio-tools`.
