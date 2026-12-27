"""Fallback log locations from the configured environments, used when the described AWS resource
has no usable log URI. Always scoped to that resource's account, region and exact run."""
import logging

from botocore.exceptions import ClientError

from emrscope.collect.s3util import parse_s3_uri
from emrscope.config import load_config


def _roots(arn: str, serverless: bool):
    parts = arn.split(":")
    if len(parts) < 6:
        return
    for env in load_config().environments_for(parts[4], parts[3]):
        yield from env.serverless_log_roots if serverless else env.provisioned_log_roots


def _exists(s3, uri: str, *, exact: bool = False) -> bool:
    bucket, key = parse_s3_uri(uri)
    try:
        objects = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1).get("Contents", [])
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code not in {"NoSuchBucket", "AccessDenied", "AccessDeniedException"}:
            raise
        logging.getLogger(__name__).warning("Skipping optional log location %s: %s", bucket, code)
        return False
    return bool(objects) and (not exact or objects[0]["Key"] == key)


def find_archive(s3, arn: str, relative: str, *, serverless: bool) -> str | None:
    return next((root for root in _roots(arn, serverless) if _exists(s3, root + relative)), None)


def find_spark_copy(s3, arn: str, log_uri: str, app: str) -> str | None:
    bucket, _ = parse_s3_uri(log_uri)
    if not any(parse_s3_uri(root)[0] == bucket for root in _roots(arn, False)):
        return None
    for prefix in ("emr/sparklogs", "sparklogs"):
        root = f"s3://{bucket}/{prefix}"
        if (_exists(s3, f"{root}/{app}", exact=True)
                or _exists(s3, f"{root}/eventlog_v2_{app}/events_")):
            return root
    return None
