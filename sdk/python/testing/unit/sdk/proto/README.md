# mosaicod wire-protocol bindings for the offline tests

`*_pb2.py`/`*_pb2.pyi` are generated from the schema shared with the `mosaicod`
server at the repo root (`proto/mosaico/v1/*.proto`, the same files
`mosaicod-proto`'s Rust build.rs consumes).

The SDK does not use them: the Rust core encodes and decodes the wire messages.
Only the fake Flight server of the offline tests (`../fake_flight.py`) and the tests
that inspect what it receives use them, to decode the requests of the SDK and to
build the replies of the server.

They're committed so that the tests run without `protoc`.

## Regenerating

With `protoc` installed (e.g. `apt install protobuf-compiler`), from `sdk/python/`:

```sh
./scripts/compile_protos.sh
```

Run this after any change to `proto/mosaico/v1/*.proto` at the repo root, and
commit the resulting diff in this folder.
