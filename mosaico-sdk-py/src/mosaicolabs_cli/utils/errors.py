"""Messages for the errors that reach the top of the CLI."""


def _first_line(error: BaseException) -> str:
    text = str(error).strip()
    return text.splitlines()[0] if text else type(error).__name__


def error_message(error: BaseException) -> str:
    """Describe an error on one line, with the cause that started it.

    The client wraps network errors in other errors, each adding its own
    message, so the innermost one is the one that names the actual problem.

    Args:
        error (BaseException): The error to describe.

    Returns:
        str: The first line of the error message, followed by the first line
            of its innermost cause, if it has one. For example:
            `Cannot connect to localhost:6726: Connection refused`.
    """
    cause = error
    while cause.__cause__ is not None or cause.__context__ is not None:
        cause = cause.__cause__ or cause.__context__
    message = _first_line(error)
    if cause is error:
        return message
    # Flight errors read "Flight returned <kind> error, with message: <message>".
    reason = _first_line(cause).split("with message: ", 1)[-1]
    return f"{message.rstrip('.')}: {reason}"
