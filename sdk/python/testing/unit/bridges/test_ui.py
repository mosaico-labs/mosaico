from mosaicolabs.bridges.ui import ProgressManager


class _Loader:
    """Two accepted topics of 40 messages each."""

    topics = ["imu", "gps"]
    resolved_topics = ["imu", "gps"]
    rejected_topics = []

    def msg_count(self, topic=None):
        return 40


def _completed(ui: ProgressManager, task_id) -> float:
    return next(t for t in ui.progress.tasks if t.id == task_id).completed


def _manager() -> ProgressManager:
    ui = ProgressManager(_Loader())
    ui.setup()
    return ui


def test_advance_global_by_default_advances_by_one():
    ui = _manager()

    ui.advance_global()

    assert _completed(ui, ui.global_task) == 1


def test_advance_global_by_zero_does_not_advance():
    ui = _manager()

    ui.advance_global(0)

    assert _completed(ui, ui.global_task) == 0


def test_advance_all_by_zero_does_not_advance():
    ui = _manager()

    ui.advance_all("imu", 0)

    assert _completed(ui, ui.tasks["imu"]) == 0
    assert _completed(ui, ui.global_task) == 0
