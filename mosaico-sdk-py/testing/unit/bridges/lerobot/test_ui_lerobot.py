import pytest

from mosaicolabs.bridges.lerobot.ui_lerobot import LeRobotProgressManager

COLUMNS = ["observation.state", "action"]
EPISODE_ROWS = 20
N_EPISODES = 2


class _Loader:
    """Two columns, each with the rows of every episode."""

    topics = COLUMNS
    resolved_topics = COLUMNS
    rejected_topics = []

    def msg_count(self, topic=None):
        return EPISODE_ROWS * N_EPISODES


def _global(ui: LeRobotProgressManager):
    return next(t for t in ui.progress.tasks if t.id == ui.global_task)


@pytest.mark.parametrize("uploaded_rows", [EPISODE_ROWS, EPISODE_ROWS // 2, 0])
def test_global_bar_reaches_its_total_once_every_episode_is_finished(uploaded_rows):
    ui = LeRobotProgressManager(_Loader(), N_EPISODES)
    ui.setup()

    for episode_index in range(N_EPISODES):
        ui.start_episode(episode_index, EPISODE_ROWS)
        if uploaded_rows:
            ui.advance_all_topics(COLUMNS, uploaded_rows)
        ui.finish_episode(succeeded=uploaded_rows == EPISODE_ROWS)

    assert _global(ui).completed == _global(ui).total
