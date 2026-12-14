from enum import Enum


class SessionLevelErrorPolicy(Enum):
    """
    Defines the behavior of the [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter]
    or the [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater]
    when an exception occurs during ingestion.

    This policy determines how the platform handles partially uploaded data if the
    ingestion process is interrupted or fails.
    """

    Report = "report"
    """
    Notify the server of the error but retain partial data.

    This is the default policy of
    [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create],
    [`MosaicoClient.sequence_update()`][mosaicolabs.comm.MosaicoClient.sequence_update]
    and [`SequenceHandler.update()`][mosaicolabs.handlers.SequenceHandler.update].

    The system will attempt to finalize the session and notify the server of the 
    specific failure, allowing existing data chunks to remain accessible for 
    inspection. 

    Note:
        When the connection is established via the authorization middleware 
        (i.e. using an API Key), this policy requires the `write` permission.
    
    Important: Lock Status
        Unlike standard successful finalization, a session finalized via a 
        `Report` policy is **not placed in a locked state**. 
        This means the sequence remains mutable at a system level and can be 
        **deleted in a later moment** once debugging or triage is complete.
    """

    Delete = "delete"
    """
    Abort the sequence and instruct the server to discard all data.

    This is the "all-or-nothing" strategy. If a failure occurs, the
    [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] or the 
    [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater] will send an abort 
    command to ensure the server purges all traces of the failed ingestion, 
    preventing inconsistent or incomplete sequences from appearing in the 
    catalog.
    
    Note:
        When the connection is established via the authorization middleware 
        (i.e. using an API Key), this policy is successfully executed by the 
        server only if the API Key has `delete` permission.
    """

    Abort = "delete"
    """
    Alias of [`Delete`][mosaicolabs.enum.SessionLevelErrorPolicy.Delete]:
    `SessionLevelErrorPolicy.Abort` is `SessionLevelErrorPolicy.Delete`.
    """
