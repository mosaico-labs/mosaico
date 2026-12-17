from enum import Enum


class FlightAction(Enum):
    """
    Internal enumeration of Arrow Flight action identifiers.

    It lists the names of the actions that the SDK sends to the Mosaico server,
    for reference only: the SDK does not read this enum, so the names it sends
    are not taken from here.

    Important: Internal Use Only
        This class is part of the internal communication protocol. End-users
        should never need to use these identifiers directly, as they are
        abstracted by the public methods in [`MosaicoClient`][mosaicolabs.comm.MosaicoClient],
        [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter], and
        [`TopicWriter`][mosaicolabs.handlers.TopicWriter].
    """

    # --- Arch related ---
    INFO = "info"
    """Get the backend configurations"""

    # --- Sequences related ---
    SEQUENCE_CREATE = "sequence_create"
    """Initiates the registration of a new sequence on the server."""

    SEQUENCE_INFO = "sequence_info"
    """Requests the description of one or more sequences: creation time and sessions."""

    SEQUENCE_METADATA = "sequence_metadata"
    """Requests the user metadata of one or more sequences."""

    SESSION_CREATE = "session_create"
    """Initiates the registration of a new session for an existing sequence on the server."""

    SESSION_FINALIZE = "session_finalize"
    """Marks a session as complete and makes its data immutable."""

    SEQUENCE_NOTIFICATION_CREATE = "sequence_notification_create"
    """Sends notifications or error reports during the sequence creation phase."""

    SEQUENCE_NOTIFICATION_LIST = "sequence_notification_list"
    """Request the list of notifications for a specific sequence"""

    SEQUENCE_NOTIFICATION_PURGE = "sequence_notification_purge"
    """Request the deletion of the list of notifications for a specific sequence"""

    SESSION_ABORT = "session_abort"
    """Requests the abort of an open session: the session and all its topics are permanently removed from the server."""

    SEQUENCE_DELETE = "sequence_delete"
    """Requests the permanent removal of a sequence and all associated topics from the server."""

    # --- Topics related ---
    TOPIC_CREATE = "topic_create"
    """Registers a new topic within an existing sequence context."""

    TOPIC_INFO = "topic_info"
    """Requests the description of one or more topics: ontology, format and data statistics."""

    TOPIC_METADATA = "topic_metadata"
    """Requests the user metadata of one or more topics."""

    TOPIC_NOTIFICATION_CREATE = "topic_notification_create"
    """Reports errors or status updates specific to an individual topic stream."""

    TOPIC_NOTIFICATION_LIST = "topic_notification_list"
    """Request the list of notifications for a specific topic in a sequence"""

    TOPIC_NOTIFICATION_PURGE = "topic_notification_purge"
    """Request the deletion of the list of notifications for a topic in a sequence"""

    TOPIC_DELETE = "topic_delete"
    """Requests the permanent removal of a specific topic from the platform."""

    TOPIC_FILTER_CLUSTERIZE = "topic_filter_clusterize"
    """Requests the clusterize of a specific topic from the platform."""

    TOPIC_FILTER_INTERSECT = "topic_filter_intersect"
    """Requests the cluster intersection between distinct topics from the platform."""

    # --- Queries related ---
    QUERY = "query"
    """Commands a multi-layer search query against the platform."""
