from __future__ import annotations

from pathlib import Path


def parse_s3_uri(uri: str) -> tuple[str, str]:
    for scheme in ("s3://", "s3n://", "s3a://"):
        if uri.startswith(scheme):
            bucket, _, key = uri[len(scheme):].partition("/")
            return bucket, key
    raise ValueError(f"Not an S3 URI: {uri!r}")


def list_keys(s3, uri: str) -> list[tuple[str, int]]:
    bucket, prefix = parse_s3_uri(uri)
    out: list[tuple[str, int]] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            out.append((o["Key"], o["Size"]))
    return out


def download(s3, bucket: str, key: str, dest: Path) -> Path:
    dest = Path(dest)
    if dest.exists():
        size = s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
        if dest.stat().st_size == size:
            return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    s3.download_file(bucket, key, str(dest))
    return dest
