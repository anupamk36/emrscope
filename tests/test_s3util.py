import boto3
from moto import mock_aws

from emrscope.collect.s3util import download, executor_patterns, list_keys, parse_s3_uri


@mock_aws
def test_executor_patterns():
    import gzip

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    s3.put_object(Bucket="bkt", Key="run/1/stderr.gz",
                  Body=gzip.compress(b"private FetchFailed\nFetchFailed\n"))
    s3.put_object(Bucket="bkt", Key="other/1/stderr", Body=b"FetchFailed")
    assert executor_patterns(s3, "s3://bkt/run/") == {
        "files": 1, "partial": False, "patterns": {"FETCH_FAILED": 2},
        "available_files": 1, "failure_linked_files": 0, "selection": "stderr_first",
        "streams": {"stderr": {"files": 1}}}


def test_parse_s3_uri_variants():
    assert parse_s3_uri("s3n://b/k/x") == ("b", "k/x")
    assert parse_s3_uri("s3a://b/k") == ("b", "k")
    assert parse_s3_uri("s3://b") == ("b", "")


@mock_aws
def test_list_and_download_skips_same_size(tmp_path):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    s3.put_object(Bucket="bkt", Key="p/a", Body=b"hello")
    assert list_keys(s3, "s3://bkt/p/") == [("p/a", 5)]
    d = tmp_path / "x" / "a"
    assert download(s3, "bkt", "p/a", d) == d
    assert d.read_bytes() == b"hello"
    m = d.stat().st_mtime_ns
    download(s3, "bkt", "p/a", d)
    assert d.stat().st_mtime_ns == m


# ---- final-review fixes: path confinement, GET-only downloads, parallel/resumable ----
import threading
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

import emrscope.collect.s3util as s3util
from emrscope.collect.s3util import Cancelled, S3File, download_all, prune, safe_target
from tests.helpers.fakeaws import FakeS3


@pytest.mark.parametrize("rel", ["../evil", "a/../../evil", "a//b", "/abs", "", ".", "a/./b",
                                 "a\x00b"])
def test_safe_target_rejects_escaping_or_empty_segments(tmp_path, rel):
    assert safe_target(tmp_path / "d", rel) is None


def test_safe_target_rejects_symlink_escape(tmp_path):
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "link").symlink_to(tmp_path)
    assert safe_target(tmp_path / "d", "link/x") is None
    assert safe_target(tmp_path / "d", "a/b") == tmp_path / "d" / "a" / "b"


class NoHeadS3(FakeS3):
    def head_object(self, **kw):  # a HEAD error has no body, so it hides the real code
        raise AssertionError("download must not use HeadObject")


def test_download_uses_get_with_known_size_and_skips_matching_file(tmp_path):
    s3 = NoHeadS3({"p/a": b"hello"})
    d = tmp_path / "a"
    assert download(s3, "bkt", "p/a", d, size=5) == d and d.read_bytes() == b"hello"
    assert download(s3, "bkt", "p/a", d, size=5) == d
    assert s3.gets == ["p/a"]  # the second call made no request at all
    assert not list(tmp_path.glob("*.part"))


def test_download_get_error_keeps_the_real_code(tmp_path):
    err = ClientError({"Error": {"Code": "ExpiredToken", "Message": "expired"},
                       "ResponseMetadata": {"HTTPStatusCode": 400}}, "GetObject")
    s3 = NoHeadS3({"p/a": b"x"}, errors={"p/a": err})
    with pytest.raises(ClientError) as e:
        download(s3, "bkt", "p/a", tmp_path / "a", size=1)
    assert e.value.response["Error"]["Code"] == "ExpiredToken"
    assert not (tmp_path / "a").exists()


class SlowS3(FakeS3):
    """Each GET takes a while; records the peak number of concurrent GETs."""

    def __init__(self, objects, delay=0.05):
        super().__init__(objects)
        self.delay, self.active, self.peak = delay, 0, 0
        self.lock = threading.Lock()

    def get_object(self, Bucket, Key):
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
        time.sleep(self.delay)
        with self.lock:
            self.active -= 1
        return super().get_object(Bucket, Key)


def _files(root, n, size=1024 * 1024):
    objects = {f"k/events_{i}_x": bytes(size) for i in range(1, n + 1)}
    return objects, [S3File(k, size, root / k.split("/")[-1]) for k in objects]


def test_download_all_is_parallel_and_reports_progress(tmp_path):
    objects, files = _files(tmp_path, 8)
    s3 = SlowS3(objects)
    seen = []
    download_all(s3, "bkt", files, progress=seen.append)
    assert s3.peak > 1
    assert len(seen) == 8 and seen[-1] == "Downloading event log 8/8 (8.0 MB)"
    assert all(f.target.stat().st_size == f.size for f in files)


def test_download_all_reraises_worker_error_on_caller(tmp_path):
    objects, files = _files(tmp_path, 4)
    err = ClientError({"Error": {"Code": "ExpiredToken"}}, "GetObject")
    s3 = FakeS3(objects, errors={files[2].key: err})
    from emrscope.auth import AuthError, aws_errors

    with pytest.raises(AuthError):
        with aws_errors("dca"):
            download_all(s3, "bkt", files)


def test_download_all_cancel_between_files(tmp_path):
    objects, files = _files(tmp_path, 6)
    cancel = threading.Event()
    s3 = SlowS3(objects, delay=0.02)

    def progress(msg):
        cancel.set()  # cancel after the first finished file

    with pytest.raises(Cancelled):
        download_all(s3, "bkt", files, progress=progress, cancel=cancel, workers=1)
    assert len(s3.gets) < 6


def test_prune_keeps_listed_files_and_removes_stale(tmp_path):
    keep = tmp_path / "d" / "events_1_x"
    keep.parent.mkdir(parents=True)
    keep.write_bytes(b"1")
    (tmp_path / "d" / "events_9_old").write_bytes(b"old")
    (tmp_path / "d" / "events_2_x.part").write_bytes(b"partial")
    (tmp_path / "d" / "sub").mkdir()
    (tmp_path / "d" / "sub" / "stale").write_bytes(b"s")
    prune(tmp_path / "d", [keep])
    assert sorted(p.name for p in (tmp_path / "d").rglob("*")) == ["events_1_x"]


def test_executor_patterns_bounds_files_and_bytes(tmp_path, monkeypatch):
    assert s3util.EXECUTOR_LOG_MAX_BYTES == 64 * 1024 * 1024
    objects = {f"run/c{i:02d}/stderr": b"FetchFailed\n" for i in range(25)}
    got = executor_patterns(NoHeadS3(objects), "s3://bkt/run/")
    assert got["files"] == s3util.EXECUTOR_LOG_MAX_FILES == 20 and got["partial"] is True
    assert got["patterns"] == {"FETCH_FAILED": 20}
    monkeypatch.setattr(s3util, "EXECUTOR_LOG_MAX_BYTES", 30)
    got = executor_patterns(NoHeadS3(objects), "s3://bkt/run/")
    assert got["files"] == 2 and got["partial"] is True  # 12 bytes each, 30-byte budget


def test_executor_priority_does_not_override_budget_or_cancel(monkeypatch):
    monkeypatch.setattr(s3util, "EXECUTOR_LOG_MAX_BYTES", 2)
    s3 = FakeS3({"run/9/stderr": b"big", "run/1/stderr": b"ok"})
    got = executor_patterns(s3, "s3://bkt/run/", priority_ids={"9"})
    assert s3.gets == ["run/1/stderr"]
    assert got["partial"] and got["selection"] == "stderr_first"
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(Cancelled):
        executor_patterns(s3, "s3://bkt/missing/", cancel)
