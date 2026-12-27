import pytest

from emrscope.units import fmt_bytes, fmt_duration, parse_memory_mb


@pytest.mark.parametrize("v,mb", [("20g", 20480), ("2048m", 2048), ("2g", 2048), ("512k", 0), ("1t", 1048576), ("4096", 4096)])
def test_parse_memory_mb(v, mb): assert parse_memory_mb(v) == mb


def test_fmt():
    assert fmt_bytes(512) == "512 B"
    assert fmt_bytes(3 * 2**30) == "3.0 GiB"
    assert fmt_duration(3_725_000) == "1h 2m 5s"
    assert fmt_duration(65_000) == "1m 5s"
