"""DCA archive fallbacks, scoped to the described AWS resource and exact run."""
import logging

from botocore.exceptions import ClientError

from emrscope.collect.s3util import parse_s3_uri

_ENVS = {
    ("506107868744", "us-west-2"): ("dsdev-usw2", "dsdev-usw2-ftr"),
    ("572624307609", "us-west-2"): ("dsdev-usw2-nightly",),
    ("923082245323", "us-west-2"): ("dsqa-usw2", "dsqa-usw2-vnv"),
    ("923082245323", "eu-central-1"): ("dsqa-euc1-intdev",),
    ("932045778821", "us-west-2"): ("dsprod-usw2",),
    ("932045778821", "eu-central-1"): ("dsprod-euc1",),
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
        base = f"s3://{env}-astack-dca"
        if serverless:
            yield f"{base}-data-s3/emr-serverless/logs/Producer/"
            yield f"{base}-logs-s3/emr-serverless/Producer/"
            yield f"{base}-logs-s3/emr-serverless/"
        else:
            for suffix in ("data", "logs"):
                for name in ("DataClassifierRwd", "TestAutomation"):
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
