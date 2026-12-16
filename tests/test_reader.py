import pytest

from emrscope.parse.reader import EventStream, discover_event_log_files
from tests.helpers.eventlog import EventLogBuilder, TaskSpec


@pytest.mark.parametrize("comp", ["none", "gz", "zstd", "lz4"])
def test_reads_all_compressions(tmp_path, comp):
    p = EventLogBuilder().executor("1", 4, 10).end(100).write(tmp_path, compression=comp)
    evs = list(EventStream(discover_event_log_files(p)))
    assert [e["Event"] for e in evs][-1] == "SparkListenerApplicationEnd"


def test_rolling_order_numeric(tmp_path):
    b = EventLogBuilder()
    for i in range(12):
        b.stage(i, [TaskSpec()])
    d = b.end(999).write(tmp_path, rolling_chunks=12)
    files = discover_event_log_files(d)
    assert [f.name.split("_")[1] for f in files] == [str(i) for i in range(len(files))]
    assert len(files) == 12
    assert list(EventStream(files))[-1]["Event"] == "SparkListenerApplicationEnd"


def test_truncated_last_line_is_skipped(tmp_path):
    p = EventLogBuilder().executor("1", 4, 10).write(tmp_path)
    p.write_bytes(p.read_bytes() + b'{"Event":"SparkListenerTaskEnd","Sta')
    s = EventStream([p])
    evs = list(s)
    assert s.malformed_lines == 1 and len(evs) == 3 and not s.truncated


def test_snappy_rejected(tmp_path):
    f = tmp_path / "app.snappy"
    f.write_bytes(b"x")
    with pytest.raises(ValueError, match="snappy"):
        list(EventStream([f]))


def test_inprogress_flag(tmp_path):
    f = tmp_path / "app.gz.inprogress"
    import gzip
    with gzip.open(f, "wb") as fh:
        fh.write(b'{"Event":"SparkListenerLogStart"}\n')
    s = EventStream([f])
    assert s.in_progress and len(list(s)) == 1


def test_builder_task_shape(tmp_path):
    b = EventLogBuilder().stage(0, [TaskSpec(duration_ms=2000, cpu_ms=-1), TaskSpec(failed=True, reason="ExecutorLostFailure")])
    evs = b.events()
    assert evs[0]["Event"] == "SparkListenerLogStart"
    assert evs[1]["Event"] == "SparkListenerApplicationStart"
    ends = [e for e in evs if e["Event"] == "SparkListenerTaskEnd"]
    assert "Executor CPU Time" not in ends[0]["Task Metrics"]
    assert ends[0]["Task Metrics"]["Executor Run Time"] == 2000
    assert ends[1]["Task Info"]["Failed"] is True
    assert ends[1]["Task End Reason"] == {"Reason": "ExecutorLostFailure"}
    assert [e["Task Info"]["Index"] for e in ends] == [0, 1]
    assert ends[1]["Task Info"]["Task ID"] > ends[0]["Task Info"]["Task ID"]


@pytest.mark.parametrize("comp", ["gz", "zstd", "lz4"])
def test_truncated_compressed_stream_keeps_earlier_events(tmp_path, comp):
    b = EventLogBuilder()
    for i in range(300):
        b.stage(i, [TaskSpec() for _ in range(5)])
    p = b.write(tmp_path, compression=comp)
    p.write_bytes(p.read_bytes()[: int(p.stat().st_size * 0.7)])
    s = EventStream([p])
    evs = list(s)
    assert 0 < len(evs) < len(b.events())
    assert s.malformed_lines <= 1  # at most a cut final line, never a decompress error
    if comp != "zstd":  # zstd stream_reader may end silently on truncation
        assert s.truncated
