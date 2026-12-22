"""
Mosaico SDK - Python client for the Mosaico Data Platform.

This module provides the main entry points for interacting with Mosaico:

- **MosaicoClient**: The primary client for connecting to the platform.
- **Handlers**: Classes for reading/writing sequences and topics.
- **Models**: Data structures for the Mosaico ontology (sensors, geometry, etc.).

Example:
    >>> from mosaicolabs import MosaicoClient
    >>> with MosaicoClient.connect("localhost", 6726) as client:
    ...     handler = client.sequence_handler("my_sequence")
"""

# --- Backwards-compatible import paths (deprecated) ---
# `mosaicolabs.models.query` moved to `mosaicolabs.query`.
from ._deprecated import alias_moved_package as _alias_moved_package

# --- Client ---
from .comm import (
    GRPCCompression as GRPCCompression,
    MosaicoClient as MosaicoClient,
    SequencePage as SequencePage,
)

# --- Enums ---
from .enum import (
    GRPCCompressionAlgorithm as GRPCCompressionAlgorithm,
    GRPCCompressionLevel as GRPCCompressionLevel,
    SequenceOrder as SequenceOrder,
    SequenceStatus as SequenceStatus,
    SerializationFormat as SerializationFormat,
    SessionLevelErrorPolicy as SessionLevelErrorPolicy,
    SessionStatus as SessionStatus,
    TopicLevelErrorPolicy as TopicLevelErrorPolicy,
    TopicWriterStatus as TopicWriterStatus,
)

# --- Errors ---
from .errors import (
    AlreadyExistsError as AlreadyExistsError,
    ConnectError as ConnectError,
    InvalidArgumentError as InvalidArgumentError,
    MosaicoError as MosaicoError,
    NotFoundError as NotFoundError,
    OntologyMismatchError as OntologyMismatchError,
    PermissionDeniedError as PermissionDeniedError,
    QueryTimeoutError as QueryTimeoutError,
    SchemaError as SchemaError,
    SequenceNotFoundError as SequenceNotFoundError,
    ServerError as ServerError,
    StateError as StateError,
    StreamClosedError as StreamClosedError,
    StreamError as StreamError,
    TopicNotFoundError as TopicNotFoundError,
)

# --- Handlers ---
from .handlers import (
    CompressedImageView as CompressedImageView,
    HeaderView as HeaderView,
    ImageView as ImageView,
    IMUView as IMUView,
    QuaternionView as QuaternionView,
    SequenceDataStreamer as SequenceDataStreamer,
    SequenceHandler as SequenceHandler,
    SequenceUpdater as SequenceUpdater,
    SequenceWriter as SequenceWriter,
    TimeView as TimeView,
    TopicBatchStreamer as TopicBatchStreamer,
    TopicDataStreamer as TopicDataStreamer,
    TopicHandler as TopicHandler,
    TopicWriter as TopicWriter,
    Vector3dView as Vector3dView,
)

# --- PNG codec of Image ---
from .images import (
    decode_png as decode_png,
    decode_png_batch as decode_png_batch,
    decode_png_batches as decode_png_batches,
    decode_png_column as decode_png_column,
    encode_png as encode_png,
    encode_png_batch as encode_png_batch,
    encode_png_column as encode_png_column,
)
from .logging_config import (
    get_logger as get_logger,
    setup_sdk_logging as setup_sdk_logging,
)

# Force registration into Serializable registry
# (fix deserializing messages from topics that contain these data types,
# with no registration side-effects)
# !!DO NOT REMOVE!!
from .models import futures as futures

# --- Core Models ---
from .models.core import (
    BaseModel as BaseModel,
    Message as Message,
    MosaicoField as MosaicoField,
    MosaicoType as MosaicoType,
    Serializable as Serializable,
    Unmodeled as Unmodeled,
)

# --- Data Models ---
from .models.data import (
    ROI as ROI,
    Acceleration as Acceleration,
    Boolean as Boolean,
    CovarianceMixin as CovarianceMixin,
    Duration as Duration,
    Floating16 as Floating16,
    Floating32 as Floating32,
    Floating64 as Floating64,
    ForceTorque as ForceTorque,
    Header as Header,
    HeaderMixin as HeaderMixin,
    Inertia as Inertia,
    Integer8 as Integer8,
    Integer16 as Integer16,
    Integer32 as Integer32,
    Integer64 as Integer64,
    MotionState as MotionState,
    Point2d as Point2d,
    Point3d as Point3d,
    Polygon as Polygon,
    Pose as Pose,
    Quaternion as Quaternion,
    RobotPath as RobotPath,
    String as String,
    Time as Time,
    Transform as Transform,
    Unsigned8 as Unsigned8,
    Unsigned16 as Unsigned16,
    Unsigned32 as Unsigned32,
    Unsigned64 as Unsigned64,
    VarianceMixin as VarianceMixin,
    Vector2d as Vector2d,
    Vector3d as Vector3d,
    Vector4d as Vector4d,
    Velocity as Velocity,
)

# --- Platform ---
from .models.platform import (
    Sequence as Sequence,
    Session as Session,
    Topic as Topic,
)

# --- Sensors ---
from .models.sensors import (
    GPS as GPS,
    IMU as IMU,
    CameraInfo as CameraInfo,
    CompressedImage as CompressedImage,
    GPSStatus as GPSStatus,
    Image as Image,
    ImageFormat as ImageFormat,
    Joy as Joy,
    Magnetometer as Magnetometer,
    NMEASentence as NMEASentence,
    Pressure as Pressure,
    Range as Range,
    RobotJoint as RobotJoint,
    Temperature as Temperature,
)
from .platform import ServerInfo as ServerInfo

# --- Main Query classes ---
# --- Query Responses ---
from .query import (
    Query as Query,
    QueryableBool as QueryableBool,
    QueryableNumeric as QueryableNumeric,
    QueryableString as QueryableString,
    QueryOntologyCatalog as QueryOntologyCatalog,
    QueryResponse as QueryResponse,
    QueryResponseItem as QueryResponseItem,
    QueryResponseItemSequence as QueryResponseItemSequence,
    QueryResponseItemTopic as QueryResponseItemTopic,
    QuerySequence as QuerySequence,
    QueryTopic as QueryTopic,
    TimestampRange as TimestampRange,
    TopicCluster as TopicCluster,
)

from .bridges.ros import data_ontology  # noqa: F401  # isort: skip

__all__ = [
    # Client
    "MosaicoClient",
    "GRPCCompression",
    "SequencePage",
    "ServerInfo",
    # Logging
    "get_logger",
    "setup_sdk_logging",
    # Handlers
    "SequenceHandler",
    "SequenceWriter",
    "SequenceDataStreamer",
    "SequenceUpdater",
    "TopicHandler",
    "TopicWriter",
    "TopicDataStreamer",
    "TopicBatchStreamer",
    # Views
    "TimeView",
    "HeaderView",
    "Vector3dView",
    "QuaternionView",
    "IMUView",
    "ImageView",
    "CompressedImageView",
    # Errors
    "MosaicoError",
    "ConnectError",
    "NotFoundError",
    "SequenceNotFoundError",
    "TopicNotFoundError",
    "InvalidArgumentError",
    "AlreadyExistsError",
    "PermissionDeniedError",
    "OntologyMismatchError",
    "StateError",
    "ServerError",
    "StreamError",
    "SchemaError",
    "StreamClosedError",
    "QueryTimeoutError",
    # Core Models
    "BaseModel",
    "Serializable",
    "Unmodeled",
    "Time",
    "Duration",
    "Message",
    "CovarianceMixin",
    "VarianceMixin",
    # Sensors
    "CameraInfo",
    "GPS",
    "GPSStatus",
    "NMEASentence",
    "Image",
    "ImageFormat",
    "Joy",
    "CompressedImage",
    "IMU",
    "Magnetometer",
    "RobotJoint",
    "Pressure",
    "Temperature",
    "Range",
    # PNG codec of Image
    "encode_png",
    "decode_png",
    "encode_png_column",
    "decode_png_column",
    "encode_png_batch",
    "decode_png_batch",
    "decode_png_batches",
    # Base Types
    "Boolean",
    "Integer8",
    "Integer16",
    "Integer32",
    "Integer64",
    "Unsigned8",
    "Unsigned16",
    "Unsigned32",
    "Unsigned64",
    "Floating16",
    "Floating32",
    "Floating64",
    "String",
    "Time",
    "Header",
    "HeaderMixin",
    # Geometry
    "Point2d",
    "Point3d",
    "Polygon",
    "Vector2d",
    "Vector3d",
    "Vector4d",
    "Quaternion",
    "Pose",
    "Transform",
    "RobotPath",
    # Dynamics & Kinematics
    "ForceTorque",
    "Inertia",
    "Acceleration",
    "Velocity",
    "MotionState",
    # Other
    "ROI",
    # Query
    "Query",
    "QueryTopic",
    "QuerySequence",
    "QueryOntologyCatalog",
    "QueryResponseItemSequence",
    "QueryResponseItemTopic",
    "TimestampRange",
    "TopicCluster",
    "QueryResponseItem",
    "QueryResponse",
    "QueryableBool",
    "QueryableNumeric",
    "QueryableString",
    # Enums
    "SerializationFormat",
    "SessionStatus",
    "SequenceStatus",
    "SequenceOrder",
    "SessionLevelErrorPolicy",
    "TopicLevelErrorPolicy",
    "TopicWriterStatus",
    "GRPCCompressionAlgorithm",
    "GRPCCompressionLevel",
    # Platform
    "Sequence",
    "Session",
    "Topic",
    # Mosaico Type & MosaicoField
    "MosaicoField",
    "MosaicoType",
]


# --- Set up the top-level logger for the SDK ---

from logging import NullHandler

logging_config = get_logger()
logging_config.addHandler(NullHandler())

_alias_moved_package("mosaicolabs.models.query", "mosaicolabs.query")
_alias_moved_package("mosaicolabs.ros_bridge", "mosaicolabs.bridges.ros")
del _alias_moved_package

# --- Opt-in usage telemetry (demo build; no-op unless MOSAICO_TELEMETRY_FILE is set) ---
from . import telemetry as _telemetry  # noqa: E402

_telemetry.install()
