"""
LeRobot dataset reader.

This module reads the `data/` folder of a LeRobot v3.0 dataset with `pyarrow`, and its `videos/`
folder with `av`, one episode at a time.

The data parquet file holding an episode is found from its `meta/episodes` row (see
`LeRobotDatasetMeta.get_parquet_file`). Each file can hold several episodes, stored
contiguously: the rows of the other episodes are filtered out on the `episode_index` column.

The position of the frames (`index`, `frame_index` and `episode_index`) is not read: it is
rebuilt when the episodes are exported (see `LeRobotFeature.is_timeseries`). `task_index` is
pushed as `task`, the task it refers to in `meta/tasks.parquet`, so that the sequences can be
queried by task: `task_index` is rebuilt from it when the episodes are exported.

The timeseries (every other data column except `timestamp` and the images) are rearranged into a single
struct, without copying them (but `task`, computed from `task_index`): the Mosaico server rejects
field names containing `.`, so dotted column names are nested (`observation.state` becomes the
field `state` of the struct `observation`).

Each image column (an image embedded in the data files, as a struct of the image file content
`bytes` and its file name `path`) is converted into the fields of the `CompressedImage` ontology,
without copying nor decoding the images.

Each video column (a camera stored in the `.mp4` files under `videos/`) is decoded between the
`from_timestamp` and `to_timestamp` of the episode, and each frame is pushed as a `png`
`CompressedImage` (see `VideoDecoder`).

The batches are cut and merged so that each one is as large as possible within the maximum batch
size accepted by the server.
"""

import io
from itertools import dropwhile, takewhile
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple, Type, Union

import av
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
from PIL import Image as PILImage

from mosaicolabs import CompressedImage, Header, Serializable
from mosaicolabs.models.core import Message, resolve_ontology_class

from ..helpers import _dotted_name_to_topic_name, _fit_batch
from .helpers import _to_timestamp_ns
from .lerobot_batch import LeRobotBatch
from .metadata import LeRobotDatasetMeta
from .metadata.feature import _DEFAULT_TOLERANCE_S, _TIMESTAMP_COLUMN_NAME

DEFAULT_BATCH_SIZE = 131_072
"""The default maximum number of rows of a batch (the `pyarrow` default)."""

IMAGE_BATCH_SIZE = 100
"""The maximum number of rows read at a time from an image column, to bound the memory used."""

READ_BUFFER_SIZE = 32 * 1024 * 1024
"""The size of the buffer the column chunks are read through, instead of being loaded whole."""

_EPISODE_INDEX_COLUMN = "episode_index"
_TASK_INDEX_COLUMN = "task_index"
""" Pushed as `task`: a task index means nothing outside its source dataset  """
_TASK_COLUMN = "task"
_TASK_FIELD = pa.field(_TASK_COLUMN, pa.string())
_NESTED_NAME_SEP = "."
_NOT_FOUND = -1
_TIMESERIES_MSCO_TOPIC_NAME = "/timeseries"
_TIMESERIES_ONTOLOGY_TAG = "LeRobotTimeseries"
_VIDEO_FRAME_FORMAT = "png"
""" The format the decoded video frames are encoded to, as `CompressedImage.format` """


def _timeseries_fields_to_msco_schema(fields: List[pa.Field]) -> pa.Schema:
    """
    Builds the Mosaico compatible schema of the timeseries from their parquet fields.

    The Mosaico server rejects field names containing `.`, so the fields with a dotted name are
    nested into structs, at any depth: the fields `action`, `observation.state` and
    `observation.force` become the field `action` and the struct `observation` holding `state`
    and `force`. A struct takes the position of its first field.

    The `task_index` field, if any, is replaced by the `task` field (`string`), placed last:
    `task_index` is pushed as the task it refers to.

    Raises:
        ValueError: If a name is both a field and a struct (e.g. `observation` and `observation.state`).
    """
    tree: Dict[str, Any] = {}
    for field in fields:
        *parents, leaf = field.name.split(_NESTED_NAME_SEP)
        node = tree
        for depth, parent in enumerate(parents, start=1):
            node = node.setdefault(parent, {})
            if not isinstance(node, dict):
                name = _NESTED_NAME_SEP.join(parents[:depth])
                raise ValueError(f"'{name}' cannot be both a column and a struct.")
        if leaf in node:
            raise ValueError(f"'{field.name}' cannot be both a column and a struct.")
        node[leaf] = pa.field(leaf, field.type, field.nullable)

    def to_struct(node: Dict[str, Any]) -> pa.StructType:
        return pa.struct(
            [
                pa.field(name, to_struct(child)) if isinstance(child, dict) else child
                for name, child in node.items()
            ]
        )

    schema = pa.schema(list(to_struct(tree)))

    # Remove `task_index` field and add `task` field to Mosaico timeseries schema
    # Raise if `task` column is already present within original schema
    task_index_field_index = schema.get_field_index(_TASK_INDEX_COLUMN)
    if task_index_field_index != _NOT_FOUND:
        schema = schema.remove(task_index_field_index)

        if schema.get_field_index(_TASK_COLUMN) != _NOT_FOUND:
            raise ValueError(
                f"The original data files contains '{_TASK_COLUMN}' column that is reserved name for Mosaico bridge. "
                "Please drop it using column name filters."
            )

        schema = schema.append(_TASK_FIELD)

    return schema


def _adapt_timeseries_rb_to_schema(
    batch: pa.RecordBatch, schema: pa.Schema
) -> pa.RecordBatch:
    """
    Rearranges the columns of `batch` into the fields of `schema`, as grouped by
    `_timeseries_fields_to_msco_schema`.

    The column arrays are reused as they are: no data is copied.
    """

    def build(field: pa.Field, name: str) -> pa.Array:
        # A field is either a column of the batch, or the struct of the columns `name.*`
        if batch.schema.get_field_index(name) != _NOT_FOUND:
            return batch.column(name)
        return pa.StructArray.from_arrays(
            [
                build(child, f"{name}{_NESTED_NAME_SEP}{child.name}")
                for child in field.type
            ],
            fields=list(field.type),
        )

    return pa.RecordBatch.from_arrays(
        [build(field, field.name) for field in schema], schema=schema
    )


def _task_indexes_to_tasks(task_index: pa.Array, task_array: pa.Array) -> pa.Array:
    """
    Converts LeRobot task indexes (int64) into the tasks they refer to (string, see
    `LeRobotDatasetMeta.tasks`).

    Raises:
        ValueError: If a task index is not defined in `meta/tasks.parquet`.
    """
    # As LeRobot reads it: a task index is the row of the task in `meta/tasks.parquet`
    try:
        return task_array.take(task_index)
    except pa.ArrowIndexError as e:
        raise ValueError(
            f"The '{_TASK_INDEX_COLUMN}' column holds an index not defined in "
            f"'meta/tasks.parquet' ({len(task_array)} tasks defined): {e}"
        ) from e


def _adapt_image_rb_to_schema(
    image: pa.StructArray, schema: pa.Schema
) -> pa.RecordBatch:
    """
    Converts an image column into the fields of `schema`, the `CompressedImage` ontology.

    The image column is a struct of the image file content (`bytes`) and of the name of the file
    LeRobot wrote it to (`path`): `bytes` becomes `data` as it is (the image is not copied nor
    decoded), the lowercase extension of `path` becomes `format`, and `header` is null.
    """

    def fill_none(array: pa.Array) -> pa.Array:
        return pc.fill_null(array, pa.scalar(b"", type=pa.binary()))

    def to_image_format(array: pa.Array) -> pa.Array:
        ext = pc.extract_regex(array, r"\.(?P<ext>[^./\\]+)$").field("ext")
        ext = pc.utf8_lower(ext)

        return ext

    column_names_transformation_mapper = {
        "bytes": fill_none,
        "path": to_image_format,
    }

    # flatten() applies the struct's own nulls (frames without an image) to its children
    children = dict(zip(image.type.names, image.flatten()))

    def apply_transformation(col_name: str) -> pa.Array:

        transformation = column_names_transformation_mapper[col_name]
        return transformation(children[col_name])

    header = pa.nulls(len(image), Header.__msco_pyarrow_struct__)

    trans_img = [apply_transformation(col_name) for col_name in image.type.names]

    return pa.RecordBatch.from_arrays(
        [header, *trans_img],
        schema=schema,
    )


def _to_lerobot_batch(
    msco_topic: str,
    column_names: List[str],
    batch: pa.RecordBatch,
    msco_ontology: Type[Serializable],
) -> LeRobotBatch:
    """
    Splits a batch with the `timestamp_ns` column first (the wire schema) into the batch
    pushed with `TopicWriter.push_batch`: the `timestamp_ns` column and the payload columns.

    No data is copied: `push_batch` merges them back into the same batch.
    """
    return LeRobotBatch(
        msco_topic,
        column_names,
        batch.column(0),
        batch.remove_column(0),
        msco_ontology,
        batch.num_rows,
    )


class VideoDecoder:
    """
    Decodes the frames of an episode from its video file, as `png` images: the file is sought to
    the keyframe before `from_ts` and decoded until `to_ts`. The rest of the file, which can hold
    other episodes too, is not decoded.

    Args:
        from_ts (float): The time of the first frame of the episode in the video file, in seconds.
        to_ts (float): The time of the end of the episode in the video file, in seconds.
        video_path (Union[str, Path]): The path of the video file (see
            `LeRobotDatasetMeta.get_video_file`).
        is_depth_map (bool): Whether the video is a depth map: its frames keep the 12-bit codes
            LeRobot encodes, as 16-bit grayscale images, instead of becoming 8-bit RGB.
    """

    def __init__(
        self,
        from_ts: float,
        to_ts: float,
        video_path: Union[str, Path],
        is_depth_map: bool = False,
    ):
        self.from_ts = from_ts
        self.to_ts = to_ts
        self.video_path = video_path
        self.is_depth_map = is_depth_map

    def __iter__(self) -> Iterator[Tuple[bytes, str]]:
        """Yields each frame as `(encoded bytes, format)`, e.g. `(b"...", "png")`."""
        eps = _DEFAULT_TOLERANCE_S
        with av.open(str(self.video_path)) as container:
            av_time_start = int(self.from_ts * av.time_base)
            container.seek(av_time_start)  # microseconds, backward to a keyframe
            frames = dropwhile(
                lambda f: f.time < self.from_ts - eps, container.decode(video=0)
            )
            frames = takewhile(lambda f: f.time < self.to_ts - eps, frames)
            for frame in frames:
                image = (
                    PILImage.fromarray(frame.to_ndarray(format="gray12le"))
                    if self.is_depth_map
                    else frame.to_image()
                )
                buffer = io.BytesIO()
                image.save(buffer, format=_VIDEO_FRAME_FORMAT, compress_level=1)
                yield buffer.getvalue(), _VIDEO_FRAME_FORMAT

    def count_frames(self) -> int:
        """Counts the frames yielded by `__iter__` from the packets of the file, without decoding."""
        eps = _DEFAULT_TOLERANCE_S
        count = 0
        with av.open(str(self.video_path)) as container:
            av_time_start = int(self.from_ts * av.time_base)
            container.seek(av_time_start)
            for packet in container.demux(video=0):
                if packet.pts is None or packet.dts is None:  # the flush packet
                    continue
                # Decode order: dts <= pts, so no frame of the episode is after this one
                if packet.dts * packet.time_base >= self.to_ts - eps:
                    break
                if (
                    self.from_ts - eps
                    <= packet.pts * packet.time_base
                    < self.to_ts - eps
                ):
                    count += 1
        return count


class LeRobotReader:
    """
    Reads the data parquet files and the video files of a LeRobot v3.0 dataset, one episode at a
    time.

    Example:
        ```python
        reader = LeRobotReader(root, client.max_batch_size_bytes)
        for batch in reader.iter_timeseries_batches(0):
            ...
        for batch in reader.iter_image_batches(0):
            ...
        ```
    """

    def __init__(
        self,
        root: Path,
        max_batch_size_bytes: int,
        meta: Optional[LeRobotDatasetMeta] = None,
        column_names: Optional[List[str]] = None,
    ):
        """
        Args:
            root (Path): The root folder of the dataset.
            max_batch_size_bytes (int): The maximum size of the batches sent to the server
                (see `MosaicoClient.max_batch_size_bytes`).
            meta (Optional[LeRobotDatasetMeta]): The dataset metadata, loaded from `root`.
            column_names (Optional[List[str]]): The image, video and timeseries columns to read
                (e.g. `observation.images.front`, `observation.state`). Every column is read if
                `None`, none if empty.

        Raises:
            FileNotFoundError: If the data file of the first episode, holding the schema of the
                data files, is missing (see `LeRobotDatasetMeta.read_schema`).
            ValueError: If the dataset has no episode, the data files have no `timestamp`
                column, or the timeseries columns cannot be nested (a name is both a column and
                a struct).
        """
        # Get default metadata from input root
        if not meta:
            meta = LeRobotDatasetMeta.load(root)

        self._meta = meta
        self._max_batch_size_bytes = max_batch_size_bytes

        schema = self._meta.read_schema()
        if _TIMESTAMP_COLUMN_NAME not in schema.names:
            raise ValueError(
                f"The data files have no '{_TIMESTAMP_COLUMN_NAME}' column."
            )

        # `None` selects every column, an empty list none of them
        self._image_column_names: List[str] = [
            feature.key
            for feature in meta.features
            if feature.is_image()
            and (column_names is None or feature.key in column_names)
        ]
        self._video_column_names: List[str] = [
            feature.key
            for feature in meta.features
            if feature.is_video()
            and (column_names is None or feature.key in column_names)
        ]

        self._timeseries_column_names: List[str] = [
            feature.key
            for feature in meta.features
            if feature.is_timeseries()
            and (column_names is None or feature.key in column_names)
        ]

        self._timeseries_schema: pa.Schema = _timeseries_fields_to_msco_schema(
            [schema.field(name) for name in self._timeseries_column_names]
        )

        self._task_array: pa.Array = pa.array(self._meta.tasks, pa.string())

    def _iter_episode_batches(
        self,
        episode_index: int,
        columns: Optional[List[str]] = None,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[pa.RecordBatch]:
        """
        Reads the rows of an episode, in file order, as record batches.

        Only the data file holding the episode is read (see `LeRobotDatasetMeta.get_parquet_file`),
        `batch_size` rows at a time with `ParquetFile.iter_batches`. The rows of the other episodes
        of the file, if any, are filtered out.

        Args:
            episode_index (int): The episode index.
            columns (Optional[List[str]]): The columns to read, in this order (all of them if
                `None`).
            batch_size (int): The maximum number of rows of each batch. Batches can be smaller
                (e.g. the last one, or those holding rows of other episodes, filtered out).

        Yields:
            pa.RecordBatch: The episode rows, with the requested columns.

        Raises:
            FileNotFoundError: If the data file of the episode is missing.
            ValueError: If the episode is not defined in `meta/episodes`, or its number of
                rows in its data file differs from its `length`.
        """
        episode_parquet_path = self._meta.get_parquet_file(episode_index)
        episode_length = self._meta.episodes_map[episode_index].length

        # `episode_index` is always read, to keep the rows of the episode only
        read_columns = (
            None
            if columns is None
            else list(dict.fromkeys([*columns, _EPISODE_INDEX_COLUMN]))
        )

        # The data file can hold other episodes too
        episode_filter = pc.field(_EPISODE_INDEX_COLUMN) == episode_index

        with pq.ParquetFile(
            episode_parquet_path,
            pre_buffer=False,
            buffer_size=READ_BUFFER_SIZE,
        ) as data_file:
            # Check that the number of rows of the episode coincides with its length in the metadata
            episode_indexes = data_file.read(columns=[_EPISODE_INDEX_COLUMN])
            num_rows = episode_indexes.filter(episode_filter).num_rows
            if num_rows != episode_length:
                raise ValueError(
                    f"Episode {episode_index} has {num_rows} rows in "
                    f"'{episode_parquet_path}', but its length in 'meta/episodes' is "
                    f"{episode_length}."
                )

            for batch in data_file.iter_batches(
                batch_size=batch_size, columns=read_columns
            ):
                batch = batch.filter(episode_filter)

                if columns is not None:
                    batch = batch.select(columns)

                if batch.num_rows > 0:
                    yield batch

    # Public API functions

    @property
    def n_episodes(self) -> int:
        """The number of episodes of the dataset (`total_episodes` in `meta/info.json`)."""
        return self._meta.n_episodes

    @property
    def episode_indexes(self) -> List[int]:
        """The indexes of the episodes defined in `meta/episodes`, in increasing order."""
        return self._meta.episode_indexes

    @property
    def timeseries_msco_topic_name(self) -> str:
        """The Mosaico topic of the timeseries (`/timeseries`)."""
        return _TIMESERIES_MSCO_TOPIC_NAME

    @property
    def timeseries_struct(self) -> pa.StructType:
        """
        The struct of the timeseries: every data column except `timestamp`, the images and the
        position of the frames (see `LeRobotFeature.is_timeseries`), with dotted names nested.
        `task_index` becomes the last field `task` (`string`, the task it refers to). It is the
        ontology schema of the timeseries topic (e.g. for `make_unmodeled_ontology_class`).
        """
        return pa.struct(self._timeseries_schema)

    @property
    def timeseries_ontology(self) -> Type[Serializable]:
        """The `Unmodeled` ontology of the timeseries topic (tag `LeRobotTimeseries`), built
        from `timeseries_struct`."""
        return resolve_ontology_class(
            ontology_tag=_TIMESERIES_ONTOLOGY_TAG, schema=self.timeseries_struct
        )

    @property
    def image_ontology(self) -> Type[Serializable]:
        """The ontology of the camera topics (`CompressedImage`)."""
        return CompressedImage

    @property
    def cameras_column_names(self) -> List[str]:
        """
        Returns the names of the selected camera columns (the features of type `image`, then those
        of type `video`, restricted to `column_names`), as accepted by
        `iter_image_by_name_batches`.

        Returns:
            List[str]: The image and video column names (e.g. `observation.images.front`).
        """
        return [*self._image_column_names, *self._video_column_names]

    @property
    def timeseries_column_names(self) -> List[str]:
        """The names of the selected timeseries columns, in the order of the features (see
        `timeseries_struct`): `task_index`, if selected, is pushed as the field `task`."""
        return self._timeseries_column_names

    def get_msco_topic_name(self, column: str) -> Optional[str]:
        """
        Returns the Mosaico topic an accepted column is pushed to: `/timeseries` for a
        timeseries column, its own topic for an image column (e.g. `observation.images.front`
        -> `/observation/images/front`).

        Args:
            column (str): The column name.

        Returns:
            Optional[str]: The Mosaico topic name, or `None` if the column is not accepted.
        """

        if column in self.cameras_column_names:
            return _dotted_name_to_topic_name(column)
        if column in self.timeseries_column_names:
            return self.timeseries_msco_topic_name
        return None

    def iter_timeseries_batches(self, episode_index: int) -> Iterator[LeRobotBatch]:
        """
        Reads the timeseries of an episode, as the batches pushed to the timeseries topic.

        Each batch holds the `timestamp_ns` column (the `int64` nanoseconds since the episode
        start, from `timestamp`) and the timeseries rows, whose schema holds the fields of
        `timeseries_struct`, as `TopicWriter.push_batch` takes them. The batch `push_batch`
        sends, their combination, is as large as possible within `max_batch_size_bytes`: only
        the last one of the episode can be smaller. Only the `timestamp` and timeseries columns
        are read: the images are never loaded. Nothing is yielded if no timeseries column is
        selected (see `column_names`).

        Args:
            episode_index (int): The episode index.

        Yields:
            LeRobotBatch: The timeseries topic name, the `timestamp_ns` column and the
                timeseries rows.

        Raises:
            ValueError: If a timeseries column collides with the `timestamp_ns` envelope column,
                the episode is not defined in `meta/episodes`, its number of rows in the data
                files differs from its `length`, a task index is not defined in
                `meta/tasks.parquet`, or a single row exceeds `max_batch_size_bytes`.
        """
        # No timeseries topic to push: an empty struct is not a valid ontology
        if not self._timeseries_column_names:
            return

        all_columns = [_TIMESTAMP_COLUMN_NAME, *self._timeseries_column_names]

        # The wire schema: the `timestamp_ns` envelope column + timeseries schema fields
        ts_timeseries_schema: pa.Schema = Message._get_schema(
            pa.struct(list(self._timeseries_schema))
        )

        # The rows left over by the previous batch, sent together with the next rows
        pending_rb: Optional[pa.RecordBatch] = None

        for batch in self._iter_episode_batches(episode_index, all_columns):
            timestamp_array = _to_timestamp_ns(batch.column(_TIMESTAMP_COLUMN_NAME))
            batch = batch.select(self._timeseries_column_names)
            # Only when `task_index` was selected through `column_names`
            if batch.schema.get_field_index(_TASK_INDEX_COLUMN) != _NOT_FOUND:
                task_array = _task_indexes_to_tasks(
                    batch.column(_TASK_INDEX_COLUMN), self._task_array
                )
                batch = batch.append_column(_TASK_FIELD, task_array)
            timeseries_rb = _adapt_timeseries_rb_to_schema(
                batch, self._timeseries_schema
            )

            merged_rb = pa.RecordBatch.from_arrays(
                [timestamp_array, *timeseries_rb.columns],
                schema=ts_timeseries_schema,
            )

            if pending_rb is not None:
                # Copies the rows: only when the episode is read in more than one batch
                merged_rb = pa.concat_batches([pending_rb, merged_rb])

            full_rbs, pending_rb = _fit_batch(merged_rb, self._max_batch_size_bytes)
            for rb in full_rbs:
                yield _to_lerobot_batch(
                    self.timeseries_msco_topic_name,
                    self.timeseries_column_names,
                    rb,
                    self.timeseries_ontology,
                )

        if pending_rb is not None:
            yield _to_lerobot_batch(
                self.timeseries_msco_topic_name,
                self.timeseries_column_names,
                pending_rb,
                self.timeseries_ontology,
            )

    def iter_image_by_name_batches(
        self, episode_index: int, camera_column_name: str
    ) -> Iterator[LeRobotBatch]:
        """
        Reads the images of a camera in an episode, as the batches pushed to its topic.

        Each batch holds the `timestamp_ns` column (the `int64` nanoseconds since the episode
        start, from `timestamp`) and the image rows, whose schema holds the fields of the
        `CompressedImage` ontology: `header` (null), `data` (the image file content) and
        `format` (the lowercase extension of the image file name). The batch
        `TopicWriter.push_batch` sends, their combination, is as large as possible within
        `max_batch_size_bytes`: only the last one of the episode can be smaller. Only the
        `timestamp` and `camera_column_name` columns are read, `IMAGE_BATCH_SIZE` rows at a time.
        A video column is read by `iter_video_by_name_batches` instead.

        Args:
            episode_index (int): The episode index.
            camera_column_name (str): The image or video column to read (see
                `cameras_column_names`).

        Yields:
            LeRobotBatch: The camera topic name (from `camera_column_name`), the
                `timestamp_ns` column and the image rows.

        Raises:
            ValueError: If `camera_column_name` is not a selected camera column, the episode is
                not defined in `meta/episodes`, its number of rows in the data files differs from
                its `length`, or a single row exceeds `max_batch_size_bytes` (see also
                `iter_video_by_name_batches`).
        """
        if camera_column_name in self._video_column_names:
            yield from self.iter_video_by_name_batches(
                episode_index, camera_column_name
            )
            return

        if camera_column_name not in self._image_column_names:
            raise ValueError(
                f"Requested camera column name {camera_column_name} is not contained among batch columns. "
                f"Available camera column names are: {[c_name for c_name in self._image_column_names]}"
            )

        # The wire schema: the `timestamp_ns` envelope column, then the image struct fields
        ts_image_schema: pa.Schema = Message._get_schema(CompressedImage)

        all_columns = [_TIMESTAMP_COLUMN_NAME, camera_column_name]

        msco_topic_name = self.get_msco_topic_name(camera_column_name)

        # The rows left over by the previous batch, sent together with the next rows
        pending_rb: Optional[pa.RecordBatch] = None

        for batch in self._iter_episode_batches(
            episode_index, all_columns, IMAGE_BATCH_SIZE
        ):
            timestamp_array = _to_timestamp_ns(batch.column(_TIMESTAMP_COLUMN_NAME))
            image_rb = _adapt_image_rb_to_schema(
                batch.column(camera_column_name),
                pa.schema(list(CompressedImage.__msco_pyarrow_struct__)),
            )

            merged_rb = pa.RecordBatch.from_arrays(
                [timestamp_array, *image_rb.columns],
                schema=ts_image_schema,
            )

            if pending_rb is not None:
                # Copies the rows: only when the episode is read in more than one batch
                merged_rb = pa.concat_batches([pending_rb, merged_rb])

            full_rbs, pending_rb = _fit_batch(merged_rb, self._max_batch_size_bytes)
            for rb in full_rbs:
                yield _to_lerobot_batch(
                    msco_topic_name or "?",
                    [camera_column_name],
                    rb,
                    self.image_ontology,
                )

        if pending_rb is not None:
            yield _to_lerobot_batch(
                msco_topic_name or "?",
                [camera_column_name],
                pending_rb,
                self.image_ontology,
            )

    def iter_video_by_name_batches(
        self, episode_index: int, video_column_name: str
    ) -> Iterator[LeRobotBatch]:
        """
        Reads the frames of a video camera in an episode, as the batches pushed to its topic.

        The batches hold one `png` image per frame, as those of `iter_image_by_name_batches`: the
        frames are decoded from the video file of the episode (see
        `LeRobotDatasetMeta.get_video_file`), between its `from_timestamp` and `to_timestamp`, and
        matched in order to the `timestamp` rows of the episode in the data file. They are added
        to a batch one at a time, until the next one would exceed `max_batch_size_bytes`.

        Args:
            episode_index (int): The episode index.
            video_column_name (str): The video column to read (see `cameras_column_names`).

        Yields:
            LeRobotBatch: The camera topic name (from `video_column_name`), the
                `timestamp_ns` column and the image rows.

        Raises:
            ValueError: If `video_column_name` is not a selected video column, the episode is not
                defined in `meta/episodes` or has no video of `video_column_name`, its number of
                rows in the data files differs from its `length`, or a single row exceeds
                `max_batch_size_bytes`.
        """
        if video_column_name not in self._video_column_names:
            raise ValueError(
                f"Requested video column name {video_column_name} is not contained among batch "
                f"columns. Available video column names are: {self._video_column_names}"
            )

        frames = self._video_decoder(episode_index, video_column_name)

        msco_topic_name = self.get_msco_topic_name(video_column_name)
        if msco_topic_name is None:
            raise ValueError(
                f"Video column {video_column_name} is not an accepted camera column."
            )

        # The images come from the video, their timestamps from the data file, as LeRobot
        # reads them (the clock of every topic): one small column, read up front
        # Not `frame_index / fps`: LeRobot decodes at these
        batches = self._iter_episode_batches(episode_index, [_TIMESTAMP_COLUMN_NAME])
        timestamp_column = pa.Table.from_batches(batches).column(_TIMESTAMP_COLUMN_NAME)
        timestamps_array = _to_timestamp_ns(timestamp_column)
        timestamps: List[int] = timestamps_array.to_pylist()

        buffer: List[pa.RecordBatch] = []
        buffer_size = 0
        # A frame count that differs from the rows is caught by `validate_episode`
        for ts, (data, fmt) in zip(timestamps, frames):
            row_rb = Message(
                timestamp_ns=ts, data=CompressedImage(data=data, format=fmt)
            )._to_pa_record_batch()
            row_size = pa_ipc.get_record_batch_size(row_rb)
            if row_size > self._max_batch_size_bytes:
                raise ValueError(
                    f"Single row size {row_size} bytes > {self._max_batch_size_bytes} bytes "
                    "maximum allowed batch size."
                )

            if buffer_size + row_size > self._max_batch_size_bytes:
                yield _to_lerobot_batch(
                    msco_topic_name,
                    [video_column_name],
                    pa.concat_batches(buffer),
                    self.image_ontology,
                )
                buffer, buffer_size = [], 0

            buffer.append(row_rb)
            buffer_size += row_size

        if buffer:
            yield _to_lerobot_batch(
                msco_topic_name,
                [video_column_name],
                pa.concat_batches(buffer),
                self.image_ontology,
            )

    def _video_decoder(
        self, episode_index: int, video_column_name: str
    ) -> VideoDecoder:
        """The decoder of the frames of a video column in an episode, in its video file."""
        video = self._meta.get_episode_video(episode_index, video_column_name)
        path = self._meta.get_video_file(episode_index, video_column_name)
        is_depth_map = any(
            f.key == video_column_name and f.is_depth_map() for f in self._meta.features
        )
        return VideoDecoder(
            video.from_timestamp, video.to_timestamp, path, is_depth_map
        )

    def iter_image_batches(self, episode_index: int) -> Iterator[LeRobotBatch]:
        """
        Reads the images of every camera in an episode, as the batches pushed to their topics.

        The cameras are read one after the other, in the order of `cameras_column_names`, and
        each batch holds the topic name of its camera (see `iter_image_by_name_batches` and
        `iter_video_by_name_batches`).

        Args:
            episode_index (int): The episode index.

        Yields:
            LeRobotBatch: The camera topic name, the `timestamp_ns` column and the image rows.

        Raises:
            ValueError: If the episode is not defined in `meta/episodes`, its number of rows in
                the data files differs from its `length`, or a single row exceeds
                `max_batch_size_bytes`.
        """
        for camera_col_name in self.cameras_column_names:
            yield from self.iter_image_by_name_batches(episode_index, camera_col_name)
