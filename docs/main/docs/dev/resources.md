---
title: Resources
position: 3
description: "Useful links about Mosaico: getting started, the SDKs, deployment, the Mosaico repositories, contributing, the community, and the Apache Arrow libraries Mosaico builds on."
---

This page collects useful links about Mosaico and the projects around it, grouped by topic.

## Getting started

- [Mosaico website](https://mosaico.dev)
- [Documentation](https://docs.mosaico.dev)
- [Getting Started](../getting_started.md): install a local instance with the script served at [get.mosaico.dev](https://get.mosaico.dev)
- [Agent-ready documentation](https://docs.mosaico.dev/llms-full.txt): the main documentation in one file, for AI tools

## SDKs

- [Python SDK](../clients/python.md), its [API reference](https://docs.mosaico.dev/python-sdk/) and the [`mosaicolabs` package on PyPI](https://pypi.org/project/mosaicolabs/)
- [Rust SDK](../clients/rust.md) and [C++ SDK](../clients/cpp.md), both in design
- [CLI](../cli/commands.md)

## Deployment

- [Installing the daemon](../daemon/install.md)
- [Daemon configuration](../daemon/config.md)
- [`mosaicod` container image](https://github.com/mosaico-labs/mosaico/pkgs/container/mosaicod)

## Repositories

- [mosaico](https://github.com/mosaico-labs/mosaico): the `mosaicod` daemon, the Python SDK and this documentation
- [get.mosaico.dev](https://github.com/mosaico-labs/get.mosaico.dev): the installation script
- [mosaico-alchemy](https://github.com/mosaico-labs/mosaico-alchemy): ingestion pipelines for public robotics datasets, described in [Alchemies](../alchemies/overview.md)
- [mosaico-sdk](https://github.com/mosaico-labs/mosaico-sdk): the design draft of the SDK for Python and Rust
- [refx](https://github.com/mosaico-labs/refx): a header-only C++ library for coordinate transformations in mobile robotics and navigation, with its [documentation](https://mosaico-labs.github.io/refx-doc)

## Contributing

- [Contribution guidelines](https://github.com/mosaico-labs/mosaico/blob/main/CONTRIBUTING.md)
- [Testing & Development](./testing_and_dev.md)
- [Release Cycle](./release_cycle.md)
- [RFCs](https://github.com/mosaico-labs/rfcs): designs of changes to Mosaico, discussed before they become issues

## Community

- [Discord](https://discord.gg/mwQtFnsckE)
- [GitHub Discussions](https://github.com/mosaico-labs/mosaico/discussions)
- [GitHub Issues](https://github.com/mosaico-labs/mosaico/issues)

## Apache Arrow

Mosaico stores topic data in Parquet files and streams it to clients over Arrow Flight: `mosaicod` uses the Rust implementation of Apache Arrow, and the Python SDK uses PyArrow.

- [Apache Arrow](https://arrow.apache.org/)
- [Apache Arrow Cookbook](https://arrow.apache.org/cookbook/)
- [PyArrow - Python Bindings](https://arrow.apache.org/docs/python/index.html)
- [Arrow Rust Implementation (arrow-rs)](https://github.com/apache/arrow-rs)
- [Apache Arrow C/C++ Libraries](https://arrow.apache.org/docs/cpp/index.html)
- [Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight.html)
- [Parquet Format](https://arrow.apache.org/docs/python/parquet/index.html)
