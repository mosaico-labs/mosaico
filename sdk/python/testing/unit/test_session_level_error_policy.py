from mosaicolabs.enum import SessionLevelErrorPolicy


def test_abort_is_an_alias_of_delete():
    """`Abort` behaves exactly like `Delete`"""
    assert SessionLevelErrorPolicy.Abort is SessionLevelErrorPolicy.Delete
    assert list(SessionLevelErrorPolicy) == [
        SessionLevelErrorPolicy.Report,
        SessionLevelErrorPolicy.Delete,
    ]
