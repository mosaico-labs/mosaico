import threading
import tomllib

import pytest

from mosaicolabs.watchdog.file_source import FileRef
from mosaicolabs.watchdog.file_state_store import (
    STATUS_FILE_NAME,
    FileState,
    FileStateStore,
    StatusFileError,
)


def ref(rel_path: str) -> FileRef:
    return FileRef(rel_path, f"file:///x/{rel_path}", 0, 0)


@pytest.fixture
def status_file(tmp_path):
    return tmp_path / STATUS_FILE_NAME


def read(path):
    with open(path, "rb") as f:
        return tomllib.load(f)


class TestInit:
    def test_missing_folder_raises(self, tmp_path):
        with pytest.raises(ValueError):
            FileStateStore(tmp_path / "missing")

    def test_file_instead_of_folder_raises(self, tmp_path):
        (tmp_path / "f").touch()
        with pytest.raises(ValueError):
            FileStateStore(tmp_path / "f")

    def test_empty_folder(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        assert store.get_state(ref("a.mcap")) is None
        # Nothing is written until a file is marked
        assert not status_file.exists()

    def test_reads_existing_status_file(self, tmp_path, status_file):
        status_file.write_text(
            '["."]\nstatus = "PARTIAL"\n"a.mcap" = "LOADED"\n"c.db3" = "QUARANTINED"\n'
            '["sub/run 1"]\n"b.bag" = "LOADED"\n"élan.mcap" = "LOADED"\n',
            encoding="utf-8",
        )

        store = FileStateStore(tmp_path)
        assert store.get_state(ref("a.mcap")) is FileState.LOADED
        assert store.get_state(ref("c.db3")) is FileState.QUARANTINED
        assert store.get_state(ref("sub/run 1/b.bag")) is FileState.LOADED
        assert store.get_state(ref("sub/run 1/élan.mcap")) is FileState.LOADED
        assert store.get_state(ref("d.mcap")) is None

    def test_in_queue_of_a_previous_run_is_new(self, tmp_path, status_file):
        status_file.write_text('["."]\n"a.mcap" = "IN_QUEUE"\n', encoding="utf-8")
        assert FileStateStore(tmp_path).get_state(ref("a.mcap")) is None

    @pytest.mark.parametrize(
        "content",
        [
            '["."]\n"a.mcap" = "DONE"\n',
            '["."]\n"a.mcap" = "loaded"\n',
            '["."]\n"a.mcap" = 1\n',
            '"a.mcap" = "LOADED"\n',
            '["."\n',
        ],
        ids=["unknown", "lowercase", "not-a-string", "not-a-table", "bad-toml"],
    )
    def test_bad_status_file_raises(self, tmp_path, status_file, content):
        status_file.write_text(content, encoding="utf-8")
        with pytest.raises(StatusFileError):
            FileStateStore(tmp_path)

    def test_invalid_utf8_raises(self, tmp_path, status_file):
        status_file.write_bytes(b"\xff\xfe\xfa")
        with pytest.raises(StatusFileError):
            FileStateStore(tmp_path)

    def test_unreadable_status_file_raises(self, tmp_path, status_file):
        status_file.mkdir()  # exists but cannot be opened as a file
        with pytest.raises(StatusFileError):
            FileStateStore(tmp_path)

    def test_old_state_files_are_not_read(self, tmp_path):
        (tmp_path / ".already_loaded.txt").write_text("a.mcap\n", encoding="utf-8")
        (tmp_path / ".quarantine_file.txt").write_text("b.mcap\n", encoding="utf-8")

        store = FileStateStore(tmp_path)
        assert store.get_state(ref("a.mcap")) is None
        assert store.get_state(ref("b.mcap")) is None


class TestMark:
    def test_mark_loaded(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_loaded(ref("a.mcap"))
        store.mark_loaded(ref("sub/b.bag"))

        assert store.get_state(ref("a.mcap")) is FileState.LOADED
        assert read(status_file) == {
            ".": {"status": "COMPLETED", "a.mcap": "LOADED"},
            "sub": {"status": "COMPLETED", "b.bag": "LOADED"},
        }

    def test_mark_quarantined(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_loaded(ref("a.mcap"))
        store.mark_quarantined(ref("b.mcap"))

        assert store.get_state(ref("b.mcap")) is FileState.QUARANTINED
        assert read(status_file) == {
            ".": {"status": "PARTIAL", "a.mcap": "LOADED", "b.mcap": "QUARANTINED"}
        }

    def test_mark_in_queue_is_written(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_loaded(ref("a.mcap"))
        store.mark_in_queue(ref("b.mcap"))

        assert store.get_state(ref("b.mcap")) is FileState.IN_QUEUE
        assert read(status_file) == {
            ".": {"status": "WAITING", "a.mcap": "LOADED", "b.mcap": "IN_QUEUE"}
        }
        # A new store (i.e. a Watchdog restart) treats it as new
        assert FileStateStore(tmp_path).get_state(ref("b.mcap")) is None

    @pytest.mark.parametrize(
        "mark", ["mark_loaded", "mark_quarantined"], ids=["loaded", "quarantined"]
    )
    def test_mark_replaces_in_queue(self, tmp_path, status_file, mark):
        store = FileStateStore(tmp_path)
        store.mark_in_queue(ref("a.mcap"))
        getattr(store, mark)(ref("a.mcap"))

        state = store.get_state(ref("a.mcap"))
        assert state in (FileState.LOADED, FileState.QUARANTINED)
        assert read(status_file)["."]["a.mcap"] == state.name

    def test_mark_keeps_manual_edits(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_quarantined(ref("a.mcap"))

        # The entry is deleted by hand between two scans: the next mark keeps the edit
        status_file.write_text('["."]\n', encoding="utf-8")
        store.mark_loaded(ref("b.mcap"))

        assert read(status_file) == {".": {"status": "COMPLETED", "b.mcap": "LOADED"}}
        assert store.get_state(ref("a.mcap")) is None

    def test_mark_with_a_bad_status_file_raises_and_writes_nothing(
        self, tmp_path, status_file
    ):
        store = FileStateStore(tmp_path)
        status_file.write_text('["."]\n"a.mcap" = "DONE"\n', encoding="utf-8")

        with pytest.raises(StatusFileError):
            store.mark_loaded(ref("b.mcap"))
        assert status_file.read_text(encoding="utf-8") == '["."]\n"a.mcap" = "DONE"\n'

    def test_special_characters_in_paths(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        paths = ['a "b".mcap', "line\nbreak.mcap", "dir.with.dots/c.mcap", "x/y/z.db3"]
        for p in paths:
            store.mark_loaded(ref(p))

        restarted = FileStateStore(tmp_path)
        for p in paths:
            assert restarted.get_state(ref(p)) is FileState.LOADED

    def test_concurrent_marks(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        n_threads, per_thread = 8, 20

        def worker(t):
            for i in range(per_thread):
                r = ref(f"t{t}/f{i}.mcap")
                store.mark_in_queue(r)
                store.mark_loaded(r)

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(n_threads)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        tables = read(status_file)
        assert len(tables) == n_threads
        for t in range(n_threads):
            table = tables[f"t{t}"]
            assert table.pop("status") == "COMPLETED"
            assert table == {f"f{i}.mcap": "LOADED" for i in range(per_thread)}


class TestRefresh:
    def test_picks_up_manual_edits(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        status_file.write_text(
            '["."]\n"a.mcap" = "LOADED"\n"b.mcap" = "QUARANTINED"\n', encoding="utf-8"
        )

        store.refresh()
        assert store.get_state(ref("a.mcap")) is FileState.LOADED
        assert store.get_state(ref("b.mcap")) is FileState.QUARANTINED

    def test_deleted_entry_makes_file_new(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_quarantined(ref("a.mcap"))

        status_file.write_text('["."]\n', encoding="utf-8")
        store.refresh()
        assert store.get_state(ref("a.mcap")) is None

    def test_deleted_status_file_counts_as_empty(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_loaded(ref("a.mcap"))

        status_file.unlink()
        store.refresh()
        assert store.get_state(ref("a.mcap")) is None

    def test_keeps_in_queue(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_in_queue(ref("a.mcap"))

        # Even if its entry is deleted by hand, so the file is not queued twice
        status_file.write_text("", encoding="utf-8")
        store.refresh()
        assert store.get_state(ref("a.mcap")) is FileState.IN_QUEUE
        assert read(status_file)["."]["a.mcap"] == "IN_QUEUE"

    def test_status_file_wins_over_in_queue(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_in_queue(ref("a.mcap"))
        store.mark_in_queue(ref("b.mcap"))
        status_file.write_text(
            '["."]\n"a.mcap" = "LOADED"\n"b.mcap" = "QUARANTINED"\n', encoding="utf-8"
        )

        store.refresh()
        assert store.get_state(ref("a.mcap")) is FileState.LOADED
        assert store.get_state(ref("b.mcap")) is FileState.QUARANTINED

    def test_overwrites_a_manual_status(self, tmp_path, status_file):
        status_file.write_text(
            '["."]\nstatus = "WAITING"\n"a.mcap" = "LOADED"\n', encoding="utf-8"
        )
        FileStateStore(tmp_path).refresh()
        assert read(status_file) == {".": {"status": "COMPLETED", "a.mcap": "LOADED"}}

    def test_keeps_an_invalid_status(self, tmp_path, status_file):
        status_file.write_text(
            '["."]\nstatus = "INVALID"\n"a.mcap" = "LOADED"\n'
            '["empty"]\nstatus = "INVALID"\n',
            encoding="utf-8",
        )
        FileStateStore(tmp_path).refresh()
        assert read(status_file) == {
            ".": {"status": "INVALID", "a.mcap": "LOADED"},
            "empty": {"status": "INVALID"},
        }

    def test_removes_the_in_queue_entries_of_a_previous_run(
        self, tmp_path, status_file
    ):
        status_file.write_text(
            '["."]\n"a.mcap" = "IN_QUEUE"\n"b.mcap" = "LOADED"\n', encoding="utf-8"
        )
        FileStateStore(tmp_path).refresh()
        assert read(status_file) == {".": {"status": "COMPLETED", "b.mcap": "LOADED"}}

    def test_does_not_rewrite_an_unchanged_file(self, tmp_path, status_file):
        store = FileStateStore(tmp_path)
        store.mark_loaded(ref("a.mcap"))
        mtime = status_file.stat().st_mtime_ns

        store.refresh()
        assert status_file.stat().st_mtime_ns == mtime

    def test_bad_status_file_raises_and_keeps_previous_state(
        self, tmp_path, status_file
    ):
        store = FileStateStore(tmp_path)
        store.mark_loaded(ref("a.mcap"))
        store.mark_in_queue(ref("q.mcap"))

        status_file.write_text('["."]\n"a.mcap" = "LODED"\n', encoding="utf-8")
        with pytest.raises(StatusFileError):
            store.refresh()
        assert store.get_state(ref("a.mcap")) is FileState.LOADED
        assert store.get_state(ref("q.mcap")) is FileState.IN_QUEUE
