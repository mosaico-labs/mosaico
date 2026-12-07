from mosaicolabs.enum import SessionLevelErrorPolicy


def test_delete_is_an_alias_of_abort():
    """`Delete` is kept for existing code and behaves exactly like `Abort`"""
    assert SessionLevelErrorPolicy.Delete is SessionLevelErrorPolicy.Abort
    assert list(SessionLevelErrorPolicy) == [
        SessionLevelErrorPolicy.Report,
        SessionLevelErrorPolicy.Abort,
    ]
