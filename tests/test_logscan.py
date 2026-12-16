import gzip
import logging

from emrscope.parse.logscan import PATTERNS, scan_logs

LINE = (
    "ERROR TaskSetManager: Total size of serialized results of 201 tasks (2.1 GiB) "
    "is bigger than spark.driver.maxResultSize (2.0 GiB)"
)


def test_gz_scan(tmp_path):
    p = tmp_path / "stderr.gz"
    with gzip.open(p, "wt") as f:
        f.write("INFO ok\n" + LINE + "\nERROR Job aborted due to stage failure: x\n")
    ms = scan_logs([p])
    assert {m.pattern_id for m in ms} == {"MAX_RESULT_SIZE", "STAGE_FAILURE"}
    assert all(m.count == 1 for m in ms)
    mr = next(m for m in ms if m.pattern_id == "MAX_RESULT_SIZE")
    assert "201 tasks" in mr.first_line
    assert mr.source == str(p)


def test_redacts_and_counts_plain(tmp_path):
    p = tmp_path / "stderr"
    p.write_bytes(
        b"java.lang.OutOfMemoryError key ASIAABCDEFGHIJKLMNOP\n\xff bad java.lang.OutOfMemoryError\n"
    )
    (m,) = scan_logs([p])
    assert m.count == 2
    assert "ASIAABCDEFGHIJKLMNOP" not in m.first_line


def test_gz_magic_without_suffix(tmp_path):
    p = tmp_path / "stderr"
    p.write_bytes(gzip.compress(b"No space left on device\n"))
    assert [m.pattern_id for m in scan_logs([p])] == ["NO_SPACE"]


def test_missing_file_skipped(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        assert scan_logs([tmp_path / "nope"]) == []
    assert caplog.records


def test_patterns_ids():
    assert len(PATTERNS) == 9
