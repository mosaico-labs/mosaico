"""
ULog Extraction Tool.

CLI and Python API to extract a Mosaico sequence ingested from a PX4 ULog file and write
it back as a `.ulg` file. `SequenceExtractor` drives the pipeline, this module supplies
the ULog half of it:

1. Stream the sequence, optionally filtered by topic or time window (in nanoseconds),
   through `MosaicoToULogLoader`, which returns it in Arrow batches sorted by their
   first timestamp.
2. Convert each batch back to the raw ULog schema with `to_native_batch()`.
3. Write the batches with `ULogFileWriter`.

Typical usage as a script:
    $ mosaicolabs.ulog_sequence_extractor flight_01 --ulog_path ./exports

Typical usage as a library:
    config = ULogExtractorConfig(saving_path=Path("exports"), sequence_name="flight_01")
    ULogSequenceExtractor(config).run()
"""

import argparse
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa

from mosaicolabs import MosaicoClient

from ..base_sequence_extractor import (
    ExtractorConfig,
    SequenceExtractor,
    _add_common_arguments,
    _common_config_kwargs,
)
from ..ui import ProgressManager
from .loader import MosaicoToULogLoader
from .ulog_file import ULogFileWriter


# --- Configuration ---
@dataclass
class ULogExtractorConfig(ExtractorConfig):
    """Configuration for `ULogSequenceExtractor`, see `ExtractorConfig` for the settings."""


# --- Main Extractor Class ---
class ULogSequenceExtractor(SequenceExtractor):
    """
    Orchestrates the extraction of a Mosaico sequence into a `.ulg` file.

    `run` and the dry run come from `SequenceExtractor`. The sequence is handled in Arrow
    batches, as the ingestion writes it: what `run` hands to `_process_message` is a
    batch of rows of a topic, not a single message.

    The file is written to `<saving_path>/<sequence_name>/<sequence_name>.ulg` while the
    sequence is streamed, under a temporary name until it is complete: a failed or
    interrupted extraction leaves no partial file and, with `overwrite`, leaves the
    previous file in place.
    """

    _ms_loader: MosaicoToULogLoader

    def _prepare_output_path(self) -> Path:
        """
        Checks the output directory as `SequenceExtractor` does, but with `overwrite`
        keeps an existing one: `ULogFileWriter` replaces the file in it only once the
        new one is complete.
        """
        path = self.cfg.saving_path / self.cfg.sequence_name
        if self.cfg.overwrite and path.is_dir():
            return path
        return super()._prepare_output_path()

    def _open_mosaicoloader(self, mclient: MosaicoClient) -> MosaicoToULogLoader:
        # Kept for `_open_writer`, which only receives the output path
        self._ms_loader = MosaicoToULogLoader(
            mclient,
            self.cfg.sequence_name,
            self.cfg.topics,
            self.cfg.start_timestamp_ns,
            self.cfg.end_timestamp_ns,
        )
        return self._ms_loader

    def _open_writer(self, path: Path) -> ULogFileWriter:
        """
        Opens the writer with the file-level records of the sequence and the formats of
        its topics, which a `.ulg` file holds before the first row.

        Args:
            path (Path): The output directory, already validated by
                `_prepare_output_path()`.
        """
        loader = self._ms_loader
        topics = [loader.resolve_metadata(topic) for topic in loader.topics]
        return ULogFileWriter(path, loader.sequence_metadata(), topics)

    def _process_message(
        self,
        writer: ULogFileWriter,
        ms_loader: MosaicoToULogLoader,
        t_name: str,
        ms_msg: pa.RecordBatch,
        ui: ProgressManager,
    ):
        """
        Converts a batch of rows of a topic and hands it to the writer.

        A failure never propagates: the topic is added to `ignored_topics` and reported
        in the progress UI, so the rest of the extraction continues.
        """
        if t_name in self.ignored_topics:
            ui.advance_global(ms_msg.num_rows)
            return

        try:
            batch = ms_loader.resolve_adapter(t_name).to_native_batch(ms_msg)
            # Subscribes the topic at its first batch, later ones reuse its id
            msg_id = writer.register_or_get_msg_id(ms_loader.resolve_metadata(t_name))
            writer.write(msg_id, batch)
        except Exception as e:
            return self._handle_encoding_error(
                t_name,
                ui,
                f"Could not write topic '{t_name}' to ulog. Skipping the topic. Reason: {e}",
                "Failed writing to ulog",
                style="yellow",
            )

        ui.advance_all(t_name, ms_msg.num_rows)


# --- CLI Entry Point ---
def ulog_sequence_extractor():
    """Command-line entrypoint: parses the arguments and runs the sequence extractor."""
    parser = argparse.ArgumentParser(
        description="Extracts sequences from Mosaico and encodes them as ulog files"
    )
    _add_common_arguments(
        parser,
        output_flag="--ulog_path",
        output_help="Path where to save the ulog file",
    )
    args = parser.parse_args()
    ULogSequenceExtractor(ULogExtractorConfig(**_common_config_kwargs(args))).run()


if __name__ == "__main__":
    ulog_sequence_extractor()
