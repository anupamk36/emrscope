import boto3
from moto import mock_aws

from emrscope.collect.s3util import download, list_keys, parse_s3_uri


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
