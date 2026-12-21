import gzip
import logging
from datetime import datetime, timezone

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


def test_structured_log_evidence(tmp_path):
    p = tmp_path / "stderr"
    p.write_text('INFO DCA_AUDIT_ENTITY {"record_type":"output","record_count":0}\n'
                 'WARN Broadcasting large task binary with size 9.2 MiB\n'
                 '26/12/16 08:24:19 ERROR private.CustomException: private\n'
                 'Caused by: java.io.IOException: private\n'
                 '    at app.Reader.load(Reader.scala:23)\n'
                 'ERROR password=hidden\n'
                 'Container exited with exit code 137\n')
    stats = {}
    scan_logs([p], stats=stats, ended_at=datetime(2026, 12, 16, 8, 29, 10, tzinfo=timezone.utc))
    trace, = stats["stderr"].pop("stack_excerpts")
    assert "Caused by: java.io.IOException" in trace and "Reader.scala:23" in trace
    assert "hidden" not in trace
    assert stats["stderr"] == {
        "files": 1, "audit_outputs": 1, "output_records": 0, "empty_outputs": 1,
        "max_task_binary_kib": 9421, "errors": 2, "exceptions": 2, "causes": 1,
        "last_exception_chain": ["other", "IOException"], "last_exit_code": 137,
        "gap_before_end_s_assuming_utc": 291}


def test_corrupt_gz_body_is_a_read_error_not_a_crash(tmp_path, caplog):
    import zlib

    good = gzip.compress(b"INFO ok\n" * 2000 + LINE.encode() + b"\n")
    p = tmp_path / "stderr.gz"
    p.write_bytes(good[:20] + bytes(b ^ 0xFF for b in good[20:60]) + good[60:])
    with gzip.open(p, "rt") as fh:  # the corruption really surfaces as zlib.error
        try:
            fh.read()
        except zlib.error:
            pass
        else:
            raise AssertionError("fixture is not corrupt")
    stats = {}
    with caplog.at_level(logging.WARNING):
        assert scan_logs([p], stats=stats) == []
    assert stats["stderr"]["read_errors"] == 1
