"""DCA archive fallbacks, scoped to the described AWS resource and exact run."""
import logging

from botocore.exceptions import ClientError

from emrscope.collect.s3util import parse_s3_uri

_ENVS = {
    ("900000000003", "us-west-2"): ("dev-usw2", "dev-usw2-feature"),
    ("900000000004", "us-west-2"): ("dev-usw2-nightly",),
    ("900000000001", "us-west-2"): ("qa-usw2", "qa-usw2-stg"),
    ("900000000001", "eu-central-1"): ("qa-euc1-int",),
    ("900000000002", "us-west-2"): ("prod-usw2",),
    ("900000000002", "eu-central-1"): ("prod-euc1",),
}


def account_regions(account: str) -> list[str]:
    return sorted(region for owner, region in _ENVS if owner == account)


def account_environments(account: str, region: str) -> tuple[str, ...]:
    return _ENVS.get((account, region), ())


def _roots(arn: str, serverless: bool):
    parts = arn.split(":")
    if len(parts) < 6:
        return
    for env in account_environments(parts[4], parts[3]):
        base = f"s3://{env}-app"
        if serverless:
            yield f"{base}-data-s3/emr-serverless/logs/Producer/"
            yield f"{base}-logs-s3/emr-serverless/Producer/"
            yield f"{base}-logs-s3/emr-serverless/"
        else:
            for suffix in ("data", "logs"):
                for name in ("ClassifierBatch", "TestAutomation"):
                    yield f"{base}-{suffix}-s3/emr/logs/{name}/"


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
